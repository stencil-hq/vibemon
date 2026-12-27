//! Prepared macOS images: what template builds start from.
//!
//! An operator prepares one from an installed macOS disk with `vmon
//! macos-image` as root, because the guest agent must be root-owned on the
//! guest's data volume. Nodes then only clone it and need no privileges.

use std::{
	ffi::CString,
	fs::{self, DirBuilder, File, OpenOptions, Permissions},
	io::{self, Read, Write},
	os::{
		fd::{AsRawFd, FromRawFd, OwnedFd},
		unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt, PermissionsExt, fchown},
	},
	path::{Path, PathBuf},
	process::{Command, Stdio},
	sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::GuestFiles;
use crate::{artifacts::sparse::data_extents, oci::sha256_digest};

/// Where prepared images are kept unless `--macos-images` says otherwise.
pub const DEFAULT_DIR: &str = "/usr/local/share/vmon/macos-images";

/// Disk of a prepared image.
const DISK: &str = "disk.img";
/// Facts about a prepared image; written last, so its presence marks the
/// image complete.
const IMAGE: &str = "image.json";
/// Largest `config.json` of a source that is read.
const CONFIG_LIMIT: u64 = 1 << 20;

/// Prefix of a template's `fromImage` that names a prepared image.
pub const PREFIX: &str = "macos:";
/// Node feature advertising the prepared image that follows it.
pub const FEATURE_PREFIX: &str = "macos-image:";

/// Whether `name` can name an image: one safe path component that is not an
/// image still being prepared.
pub fn is_valid_name(name: &str) -> bool {
	(1..=64).contains(&name.len())
		&& !name.starts_with('.')
		&& !name.ends_with(PARTIAL)
		&& name
			.bytes()
			.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

/// Names of the prepared images in `dir`, sorted.
pub fn list(dir: &Path) -> Vec<String> {
	let mut names: Vec<String> = fs::read_dir(dir)
		.into_iter()
		.flatten()
		.filter_map(Result::ok)
		.filter(|entry| entry.path().join(IMAGE).is_file())
		.filter_map(|entry| entry.file_name().into_string().ok())
		.filter(|name| is_valid_name(name))
		.collect();
	names.sort_unstable();
	names
}

/// Suffix of an image still being prepared.
const PARTIAL: &str = ".partial";

/// Where the guest agent lives in a macOS guest.
pub const AGENT_PATH: &str = "/usr/local/libexec/vmon-agent";
const AGENT_SERVICE_PATH: &str = "/Library/LaunchDaemons/dev.vibemon.agent.plist";
const AGENT_SERVICE: &[u8] = include_bytes!("../../../agent/macos/dev.vibemon.agent.plist");

/// `image.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImageInfo {
	user:         String,
	agent_digest: String,
}

/// A prepared image on this node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Image {
	pub files:        GuestFiles,
	/// Account sandboxes and build steps use by default.
	pub user:         String,
	/// Digest of the guest agent on the disk.
	pub agent_digest: String,
}

impl Image {
	/// Reads the prepared image in `dir`.
	pub fn open(dir: &Path) -> anyhow::Result<Self> {
		let path = dir.join(IMAGE);
		let bytes = fs::read(&path)
			.with_context(|| format!("{} is not a prepared macOS image", dir.display()))?;
		let info: ImageInfo =
			serde_json::from_slice(&bytes).with_context(|| format!("parsing {}", path.display()))?;
		Ok(Self {
			files:        GuestFiles::new(dir, dir.join(DISK)),
			user:         info.user,
			agent_digest: info.agent_digest,
		})
	}
}

/// What to prepare an image from.
#[derive(Clone, Debug)]
pub struct Prepare {
	/// Stopped VM or cached image in Tart's layout: `disk.img`, `nvram.bin`
	/// and `config.json`.
	pub from:  PathBuf,
	/// New directory for the prepared image, under directories only root can
	/// change.
	pub to:    PathBuf,
	/// macOS guest agent binary.
	pub agent: PathBuf,
	/// Existing account of the image that sandboxes run as.
	pub user:  String,
}

/// Prepares an image; `to` appears only once it is complete.
///
/// This runs as root while the source's owner, who is not trusted, may change
/// the source at any moment. So the source is read only through descriptors
/// checked once, and the image is built where only root can reach it.
pub fn prepare(request: &Prepare) -> anyhow::Result<Image> {
	let to = std::path::absolute(&request.to)?;
	let name = to
		.file_name()
		.and_then(|name| name.to_str())
		.filter(|name| is_valid_name(name))
		.with_context(|| {
			format!(
				"{} does not end in a valid image name: at most 64 letters, digits, '.', '-' and '_', \
				 with no '.' in front and no {PARTIAL} at the end",
				to.display()
			)
		})?;
	ensure!(cfg!(target_os = "macos"), "macOS images can only be prepared on a Mac");
	// SAFETY: geteuid has no preconditions.
	let root = unsafe { libc::geteuid() } == 0;
	ensure!(
		root,
		"preparing an image needs root: the guest agent must be root-owned on the guest's disk"
	);
	ensure!(!to.exists(), "{} already exists", to.display());
	let to = image_parent(&to)?.join(name);

	// Links to the directory itself are followed: Tart names cached images by
	// one.
	let from = OpenOptions::new()
		.read(true)
		.custom_flags(libc::O_DIRECTORY)
		.open(&request.from)
		.with_context(|| format!("opening {}", request.from.display()))?;
	let mut config = Vec::new();
	source_file(&from, "config.json")?
		.take(CONFIG_LIMIT + 1)
		.read_to_end(&mut config)?;
	ensure!(config.len() as u64 <= CONFIG_LIMIT, "config.json is too large");
	let config: Value = serde_json::from_slice(&config).context("parsing config.json")?;
	ensure!(config["os"] == "darwin", "{} is not a macOS image", request.from.display());
	let model = config["hardwareModel"]
		.as_str()
		.context("config.json has no hardwareModel")?;
	let disk = source_file(&from, "disk.img")?;
	let nvram = source_file(&from, "nvram.bin")?;
	let agent = fs::read(&request.agent)
		.with_context(|| format!("reading the guest agent {}", request.agent.display()))?;

	catch_interrupts();
	let staging = Staging::create(&to).context("creating the staging directory")?;
	let dir = staging.0.as_path();
	let files = GuestFiles::new(dir, dir.join(DISK));
	clone_disk_from(&disk, &files.disk).context("cloning the disk")?;
	// Always a new file: a copy of the source's metadata would keep its ACL.
	copy_bytes(&nvram, &files.aux).context("copying the boot storage")?;
	fs::write(&files.identity, serde_json::to_vec(&json!({ "hardwareModel": model }))?)?;
	install_agent(&files.disk, &dir.join("data"), &agent, &request.user)?;
	let info = ImageInfo { user: request.user.clone(), agent_digest: sha256_digest(&agent) };
	fs::write(dir.join(IMAGE), serde_json::to_vec_pretty(&info)?)?;
	// The node clones the image as another user.
	for file in [&files.disk, &files.aux, &files.identity, &dir.join(IMAGE)] {
		fs::set_permissions(file, Permissions::from_mode(0o644))?;
	}
	check_interrupted()?;
	staging
		.publish(&to)
		.with_context(|| format!("publishing {}", to.display()))?;
	Image::open(&to)
}

/// The directory of the absolute path `to`, created if needed, with every link
/// resolved, so that what was checked is what gets used.
fn image_parent(to: &Path) -> anyhow::Result<PathBuf> {
	let parent = to.parent().context("--to has no parent")?;
	let existing = parent
		.ancestors()
		.find(|dir| dir.exists())
		.context("--to has no existing parent")?;
	// Checked before creating anything below it.
	let mut dir = fs::canonicalize(existing)?;
	ensure_only_root_writes(&dir)?;
	for name in parent.strip_prefix(existing)? {
		dir.push(name);
		match DirBuilder::new().mode(0o755).create(&dir) {
			// Whatever the umask: the node lists and clones images as another
			// user.
			Ok(()) => fs::set_permissions(&dir, Permissions::from_mode(0o755))?,
			Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {},
			Err(error) => {
				return Err(error).with_context(|| format!("creating {}", dir.display()));
			},
		}
	}
	let parent = fs::canonicalize(dir)?;
	ensure_only_root_writes(&parent)?;
	Ok(parent)
}

/// Refuses the (canonical) directory `dir` unless only root can change it and
/// every directory above it. This runs as root and works by path: whoever could
/// swap a directory on the way for a link would aim root's writes.
fn ensure_only_root_writes(dir: &Path) -> anyhow::Result<()> {
	for dir in dir.ancestors() {
		let meta = fs::metadata(dir)?;
		ensure!(
			meta.uid() == 0 && meta.mode() & 0o022 == 0,
			"{} can be changed by others than root; keep images in {DEFAULT_DIR}",
			dir.display()
		);
	}
	Ok(())
}

/// `openat` that never follows a link in `name`, one path component.
fn open_at(dir: &File, name: &str, flags: libc::c_int) -> io::Result<File> {
	let name = CString::new(name)?;
	// SAFETY: `dir` is open and `name` is a NUL-terminated string that outlives
	// the call; the mode is read only with `O_CREAT`.
	let fd = unsafe {
		libc::openat(
			dir.as_raw_fd(),
			name.as_ptr(),
			flags | libc::O_NOFOLLOW | libc::O_CLOEXEC,
			0o600 as libc::c_uint,
		)
	};
	if fd < 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: `openat` just returned this descriptor and nothing else owns it.
	Ok(File::from(unsafe { OwnedFd::from_raw_fd(fd) }))
}

/// Opens the file `name` of the source directory. It must be a plain file of
/// the directory's owner: root reads it and publishes what it holds, so neither
/// a link nor a hard link may lead to a file that owner cannot read.
fn source_file(dir: &File, name: &str) -> anyhow::Result<File> {
	// Nonblocking: opening a FIFO must not wait for its writer.
	let file = open_at(dir, name, libc::O_RDONLY | libc::O_NONBLOCK)
		.with_context(|| format!("opening {name} of the source, which must not be a link"))?;
	let meta = file.metadata()?;
	ensure!(meta.is_file(), "{name} of the source is not a regular file");
	ensure!(
		meta.uid() == dir.metadata()?.uid(),
		"{name} of the source does not belong to the owner of its directory"
	);
	Ok(file)
}

/// Creates `dst`, root's own, with the content of `src`: a clone on the same
/// APFS volume, a copy otherwise.
fn clone_disk_from(src: &File, dst: &Path) -> anyhow::Result<()> {
	#[cfg(target_os = "macos")]
	{
		use std::os::unix::ffi::OsStrExt;

		/// From `<sys/clonefile.h>`; without it root's clone keeps the source's
		/// owner.
		const CLONE_NOOWNERCOPY: u32 = 0x0002;
		let path = CString::new(dst.as_os_str().as_bytes())?;
		// SAFETY: `src` is open and `path` is a NUL-terminated string that
		// outlives the call.
		let rc = unsafe {
			libc::fclonefileat(src.as_raw_fd(), libc::AT_FDCWD, path.as_ptr(), CLONE_NOOWNERCOPY)
		};
		if rc == 0 {
			// A clone may carry the source's ACL, which mode bits do not revoke.
			run(Command::new("/bin/chmod").arg("-N").arg(dst))?;
			return Ok(());
		}
		let error = io::Error::last_os_error();
		if !matches!(error.raw_os_error(), Some(libc::ENOTSUP | libc::EXDEV)) {
			return Err(error.into());
		}
	}
	copy_bytes(src, dst)
}

/// Copies the bytes of `src`, and nothing else about it, into the new file
/// `dst`; holes stay holes.
fn copy_bytes(src: &File, dst: &Path) -> anyhow::Result<()> {
	let len = src.metadata()?.len();
	let dst = OpenOptions::new()
		.write(true)
		.create_new(true)
		.mode(0o600)
		.open(dst)?;
	let mut buf = vec![0u8; 1 << 20];
	for [start, extent] in data_extents(src, len)? {
		let (mut at, end) = (start, start + extent);
		while at < end {
			check_interrupted()?;
			let want = usize::try_from(end - at).map_or(buf.len(), |left| left.min(buf.len()));
			src.read_exact_at(&mut buf[..want], at)?;
			if buf[..want].iter().any(|byte| *byte != 0) {
				dst.write_all_at(&buf[..want], at)?;
			}
			at += want as u64;
		}
	}
	dst.set_len(len)?;
	dst.sync_all()?;
	Ok(())
}

/// Set by a signal that would have ended the command.
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

extern "C" fn note_interrupt(_: libc::c_int) {
	INTERRUPTED.store(true, Ordering::Relaxed);
}

/// Turns Ctrl-C, hang-up and termination into a failure of [`prepare`], so the
/// disk is still detached and the unfinished image removed.
fn catch_interrupts() {
	for signal in [libc::SIGHUP, libc::SIGINT, libc::SIGTERM] {
		// SAFETY: the handler only stores to an atomic, which is
		// async-signal-safe.
		unsafe { libc::signal(signal, note_interrupt as *const () as libc::sighandler_t) };
	}
}

fn check_interrupted() -> anyhow::Result<()> {
	ensure!(!INTERRUPTED.load(Ordering::Relaxed), "interrupted");
	Ok(())
}

/// The directory an image is built in, beside where it will be. Only root can
/// enter it, so nobody else holds anything of the image open when it is
/// published. Removed unless published.
struct Staging(PathBuf);

impl Staging {
	/// Each run has its own, so neither an interrupted run nor one still going
	/// is in the way.
	fn create(to: &Path) -> io::Result<Self> {
		let mut name = to.as_os_str().to_owned();
		name.push(format!(".{:08x}{PARTIAL}", rand::random::<u32>()));
		let dir = PathBuf::from(name);
		DirBuilder::new().mode(0o700).create(&dir)?;
		Ok(Self(dir))
	}

	/// Moves the finished image to `to`; fails if another run got there first.
	fn publish(self, to: &Path) -> io::Result<()> {
		fs::set_permissions(&self.0, Permissions::from_mode(0o755))?;
		fs::rename(&self.0, to)
	}
}

impl Drop for Staging {
	fn drop(&mut self) {
		if let Err(error) = fs::remove_dir_all(&self.0)
			&& error.kind() != io::ErrorKind::NotFound
		{
			tracing::warn!(path = %self.0.display(), %error, "removing an unfinished image failed");
		}
	}
}

/// Puts the agent and its service on the data volume of the raw `disk`,
/// mounted at `mount` meanwhile.
fn install_agent(disk: &Path, mount: &Path, agent: &[u8], user: &str) -> anyhow::Result<()> {
	let attached = Attached::new(disk)?;
	let volume = attached.data_volume()?;
	fs::create_dir(mount)?;
	run(
		Command::new("/usr/sbin/diskutil")
			.args(["mount", "nobrowse", "-mountOptions", "owners,nosuid,nodev", "-mountPoint"])
			.arg(mount)
			.arg(&volume),
	)?;
	let written = (|| {
		let home = mount.join("Users").join(user);
		ensure!(home.is_dir(), "the image has no account {user:?} (no /Users/{user})");
		for (path, bytes, mode) in
			[(AGENT_PATH, agent, 0o755), (AGENT_SERVICE_PATH, AGENT_SERVICE, 0o644)]
		{
			install_file(mount, path, bytes, mode, (0, 0))
				.with_context(|| format!("installing {path} on the image"))?;
		}
		Ok(())
	})();
	let unmounted = run(Command::new("/usr/sbin/diskutil").arg("unmount").arg(mount));
	written?;
	unmounted?;
	attached.detach()?;
	fs::remove_dir(mount)?;
	Ok(())
}

/// Writes `bytes` as the new file `path` of the volume mounted at `mount`,
/// with this mode and `(uid, gid)`.
///
/// The volume's content is not trusted and this runs as the Mac's root, so no
/// symbolic link is followed: an absolute one leads onto the Mac's own disk.
/// Each directory is opened from the one before it, so none can be swapped for
/// a link between its check and its use.
fn install_file(
	mount: &Path,
	path: &str,
	bytes: &[u8],
	mode: u32,
	(uid, gid): (u32, u32),
) -> anyhow::Result<()> {
	let (dirs, name) = path
		.trim_start_matches('/')
		.rsplit_once('/')
		.context("the path has no directory")?;
	let mut at = OpenOptions::new()
		.read(true)
		.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
		.open(mount)?;
	for dir in dirs.split('/') {
		let c_dir = CString::new(dir)?;
		// SAFETY: `at` is open and `c_dir` is a NUL-terminated string that
		// outlives the call.
		let made = unsafe { libc::mkdirat(at.as_raw_fd(), c_dir.as_ptr(), 0o755) } == 0;
		if !made {
			let error = io::Error::last_os_error();
			if error.kind() != io::ErrorKind::AlreadyExists {
				return Err(error.into());
			}
		}
		at = open_at(&at, dir, libc::O_RDONLY | libc::O_DIRECTORY)
			.with_context(|| format!("{dir} of {path} is not a real directory"))?;
		if made {
			// Whatever the umask.
			at.set_permissions(Permissions::from_mode(0o755))?;
		}
	}
	let c_name = CString::new(name)?;
	// Removes a link itself, never what it points to.
	// SAFETY: `at` is open and `c_name` is a NUL-terminated string that outlives
	// the call.
	if unsafe { libc::unlinkat(at.as_raw_fd(), c_name.as_ptr(), 0) } != 0 {
		let error = io::Error::last_os_error();
		if error.kind() != io::ErrorKind::NotFound {
			return Err(error.into());
		}
	}
	let mut file = open_at(&at, name, libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL)?;
	file.write_all(bytes)?;
	fchown(&file, Some(uid), Some(gid))?;
	file.set_permissions(Permissions::from_mode(mode))?;
	Ok(())
}

/// Runs `command`, returning its output; its error text on failure.
fn run(command: &mut Command) -> anyhow::Result<Vec<u8>> {
	let output = command
		.stdin(Stdio::null())
		.output()
		.with_context(|| format!("running {command:?}"))?;
	if !output.status.success() {
		bail!("{command:?} failed: {}", String::from_utf8_lossy(&output.stderr).trim());
	}
	Ok(output.stdout)
}

/// A property list printed by a system tool, as JSON.
fn property_list(command: &mut Command) -> anyhow::Result<Value> {
	let plist = run(command)?;
	let mut convert = Command::new("/usr/bin/plutil")
		.args(["-convert", "json", "-o", "-", "-"])
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.spawn()?;
	convert
		.stdin
		.take()
		.context("plutil has no stdin")?
		.write_all(&plist)?;
	let output = convert.wait_with_output()?;
	ensure!(output.status.success(), "plutil could not convert the output of {command:?}");
	Ok(serde_json::from_slice(&output.stdout)?)
}

/// A raw disk image attached to this Mac; detached on drop.
struct Attached {
	/// `/dev/diskN` of the whole image.
	disk:    String,
	/// Every device of the image, without `/dev/`.
	devices: Vec<String>,
}

impl Attached {
	fn new(disk: &Path) -> anyhow::Result<Self> {
		let attach = || {
			let list = property_list(
				Command::new("/usr/bin/hdiutil")
					.args(["attach", "-imagekey", "diskimage-class=CRawDiskImage"])
					.args(["-nomount", "-owners", "on", "-plist"])
					.arg(disk),
			)?;
			attached_devices(&list).context("hdiutil attached nothing")
		};
		// A failure, such as Ctrl-C ending one of the tools, may leave the image
		// attached with nobody knowing the device to detach. Attaching it again
		// then only reports its devices.
		let (disk, devices) = attach().or_else(|_| attach())?;
		Ok(Self { disk, devices })
	}

	/// The image's macOS data volume.
	fn data_volume(&self) -> anyhow::Result<String> {
		let list =
			property_list(Command::new("/usr/sbin/diskutil").args(["apfs", "list", "-plist"]))?;
		data_volume(&list, &self.devices)
	}

	/// Detaches, reporting a failure: a disk still in use must not be cloned.
	fn detach(mut self) -> anyhow::Result<()> {
		run(Command::new("/usr/bin/hdiutil").args(["detach", &self.disk]))?;
		// Only now: while it is attached, dropping still forces it off.
		self.disk.clear();
		Ok(())
	}
}

impl Drop for Attached {
	fn drop(&mut self) {
		if !self.disk.is_empty()
			&& let Err(error) =
				run(Command::new("/usr/bin/hdiutil").args(["detach", "-force", &self.disk]))
		{
			tracing::warn!(disk = self.disk, %error, "detaching a macOS image failed");
		}
	}
}

/// The image's whole disk (`/dev/diskN`) and the names of all its devices in
/// `hdiutil attach -plist` output. The APFS containers inside are disks of
/// their own, so the whole one is told by its partition scheme; a disk without
/// one has no data volume, but must be detached all the same.
fn attached_devices(list: &Value) -> Option<(String, Vec<String>)> {
	let entities = list["system-entities"].as_array()?;
	let whole = entities
		.iter()
		.find(|entity| entity["content-hint"] == "GUID_partition_scheme")
		.or_else(|| entities.first())?;
	let devices = entities
		.iter()
		.filter_map(|entity| entity["dev-entry"].as_str())
		.map(|device| device.trim_start_matches("/dev/").to_owned())
		.collect();
	Some((whole["dev-entry"].as_str()?.to_owned(), devices))
}

/// The volume with the APFS role `Data` among `devices` in `diskutil apfs list
/// -plist` output. Other disks of the Mac have one too. With several macOS
/// installations on the image, the agent could end up on one that does not
/// boot.
fn data_volume(list: &Value, devices: &[String]) -> anyhow::Result<String> {
	let mut volumes = list["Containers"]
		.as_array()
		.into_iter()
		.flatten()
		.filter_map(|container| container["Volumes"].as_array())
		.flatten()
		.filter(|volume| {
			volume["Roles"]
				.as_array()
				.is_some_and(|roles| roles.iter().any(|role| role == "Data"))
		})
		.filter_map(|volume| volume["DeviceIdentifier"].as_str())
		.filter(|device| devices.iter().any(|ours| ours == device));
	let volume = volumes
		.next()
		.context("the disk has no macOS data volume")?;
	ensure!(
		volumes.next().is_none(),
		"the disk has several macOS data volumes; use one with a single macOS installation"
	);
	Ok(volume.to_owned())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn image_names_stay_inside_the_images_directory() {
		for name in ["xcode-27", "tahoe_26.6", "X"] {
			assert!(is_valid_name(name), "{name}");
		}
		for name in ["", "..", ".hidden", "a/b", "../x", "a b", "a.partial", &"x".repeat(65)] {
			assert!(!is_valid_name(name), "{name}");
		}
	}

	#[test]
	fn no_image_is_prepared_under_a_name_the_node_never_advertises() {
		for name in ["my xcode", "xcode.partial"] {
			let error = prepare(&Prepare {
				from:  "/missing/source".into(),
				to:    Path::new("/missing/images").join(name),
				agent: "/missing/agent".into(),
				user:  "admin".into(),
			})
			.unwrap_err();
			assert!(error.to_string().contains("valid image name"), "{error}");
		}
	}

	#[test]
	fn a_link_planted_in_the_image_never_redirects_a_write() {
		let dir = tempfile::tempdir().unwrap();
		let (volume, host) = (dir.path().join("volume"), dir.path().join("host"));
		fs::create_dir_all(volume.join("usr/local")).unwrap();
		fs::create_dir_all(&host).unwrap();
		fs::write(host.join("agent"), b"host file").unwrap();
		let meta = fs::metadata(dir.path()).unwrap();
		let owner = (meta.uid(), meta.gid());
		let install = || install_file(&volume, "/usr/local/libexec/agent", b"new", 0o755, owner);

		// A linked directory is refused.
		let libexec = volume.join("usr/local/libexec");
		std::os::unix::fs::symlink(&host, &libexec).unwrap();
		install().unwrap_err();
		assert_eq!(fs::read(host.join("agent")).unwrap(), b"host file");

		// A linked file is replaced, not written through.
		fs::remove_file(&libexec).unwrap();
		fs::create_dir(&libexec).unwrap();
		std::os::unix::fs::symlink(host.join("agent"), libexec.join("agent")).unwrap();
		install().unwrap();
		assert_eq!(fs::read(host.join("agent")).unwrap(), b"host file");
		let installed = fs::symlink_metadata(libexec.join("agent")).unwrap();
		assert!(installed.is_file());
		assert_eq!(installed.permissions().mode() & 0o7777, 0o755);
		assert_eq!(fs::read(libexec.join("agent")).unwrap(), b"new");
	}

	#[test]
	fn a_link_in_the_source_is_refused() {
		let dir = tempfile::tempdir().unwrap();
		let source = dir.path().join("source");
		fs::create_dir(&source).unwrap();
		let secret = dir.path().join("secret");
		fs::write(&secret, b"root only").unwrap();
		let nvram = source.join("nvram.bin");
		let from = File::open(&source).unwrap();

		std::os::unix::fs::symlink(&secret, &nvram).unwrap();
		source_file(&from, "nvram.bin").unwrap_err();

		// A FIFO is refused rather than waited for.
		fs::remove_file(&nvram).unwrap();
		let fifo = CString::new(nvram.to_str().unwrap()).unwrap();
		// SAFETY: `fifo` is a NUL-terminated string that outlives the call.
		assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
		source_file(&from, "nvram.bin").unwrap_err();

		// What was checked is what gets copied, whatever the name says later.
		fs::remove_file(&nvram).unwrap();
		let mut content = vec![0u8; 3 << 20];
		content[0] = 1;
		content[(3 << 20) - 1] = 2;
		fs::write(&nvram, &content).unwrap();
		let checked = source_file(&from, "nvram.bin").unwrap();
		fs::remove_file(&nvram).unwrap();
		std::os::unix::fs::symlink(&secret, &nvram).unwrap();
		let copy = dir.path().join("aux.img");
		copy_bytes(&checked, &copy).unwrap();
		assert_eq!(fs::read(copy).unwrap(), content);
	}

	#[test]
	fn an_interrupted_run_is_not_in_the_way_and_a_finished_image_stays() {
		let dir = tempfile::tempdir().unwrap();
		let to = dir.path().join("tahoe");
		// Killed: nothing cleaned up.
		std::mem::forget(Staging::create(&to).unwrap());

		let (first, second) = (Staging::create(&to).unwrap(), Staging::create(&to).unwrap());
		assert_eq!(fs::metadata(&first.0).unwrap().mode() & 0o077, 0, "only its owner gets in");
		fs::write(first.0.join(IMAGE), "first").unwrap();
		fs::write(second.0.join(IMAGE), "second").unwrap();
		first.publish(&to).unwrap();
		second.publish(&to).unwrap_err();
		assert_eq!(fs::read_to_string(to.join(IMAGE)).unwrap(), "first");
		assert_eq!(list(dir.path()), ["tahoe"]);
	}

	#[test]
	fn only_complete_images_are_listed() {
		let dir = tempfile::tempdir().unwrap();
		for (name, complete) in [("b", true), ("a", true), ("c.partial", true), ("d", false)] {
			let image = dir.path().join(name);
			fs::create_dir(&image).unwrap();
			if complete {
				fs::write(image.join(IMAGE), "{}").unwrap();
			}
		}
		assert_eq!(list(dir.path()), ["a", "b"]);
		assert_eq!(list(&dir.path().join("missing")), Vec::<String>::new());
	}

	#[test]
	fn only_the_images_own_data_volume_is_ever_mounted() {
		// disk9 is the APFS container inside the image disk10.
		let attached = json!({ "system-entities": [
			{ "dev-entry": "/dev/disk9", "content-hint": "EF57347C-0000-11AA-AA11-00306543ECAC" },
			{ "dev-entry": "/dev/disk10s2", "content-hint": "Apple_APFS" },
			{ "dev-entry": "/dev/disk10", "content-hint": "GUID_partition_scheme" },
			{ "dev-entry": "/dev/disk9s5", "content-hint": "41504653-0000-11AA-AA11-00306543ECAC" },
		]});
		let (disk, devices) = attached_devices(&attached).unwrap();
		assert_eq!(disk, "/dev/disk10");

		let volume =
			|device: &str, role: &str| json!({ "DeviceIdentifier": device, "Roles": [role] });
		let list = json!({ "Containers": [
			{ "Volumes": [volume("disk3s1", "Data"), volume("disk3s3", "System")] },
			{ "Volumes": [volume("disk9s1", "System"), volume("disk9s5", "Data")] },
		]});
		assert_eq!(data_volume(&list, &devices).unwrap(), "disk9s5");
		data_volume(&list, &["disk7".to_owned()]).expect_err("never the host's own");
		// Which of two installations boots is unknown.
		data_volume(&list, &["disk9s5".to_owned(), "disk3s1".to_owned()]).unwrap_err();
	}
}
