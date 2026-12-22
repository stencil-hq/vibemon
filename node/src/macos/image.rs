//! Prepared macOS images: what template builds start from.
//!
//! An operator prepares one from an installed macOS disk with `vmon
//! macos-image` as root, because the guest agent must be root-owned on the
//! guest's data volume. Nodes then only clone it and need no privileges.

use std::{
	fs, io,
	os::unix::fs::{MetadataExt, PermissionsExt, chown, fchown},
	path::{Path, PathBuf},
	process::{Command, Stdio},
};

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::GuestFiles;
use crate::{artifacts::copy::clone_disk, oci::sha256_digest};

/// Where prepared images are kept unless `--macos-images` says otherwise.
pub const DEFAULT_DIR: &str = "/usr/local/share/vmon/macos-images";

/// Disk of a prepared image.
const DISK: &str = "disk.img";
/// Facts about a prepared image; written last, so its presence marks the
/// image complete.
const IMAGE: &str = "image.json";

/// Prefix of a template's `fromImage` that names a prepared image.
pub const PREFIX: &str = "macos:";
/// Node feature advertising the prepared image that follows it.
pub const FEATURE_PREFIX: &str = "macos-image:";

/// Whether `name` can name an image: one safe path component.
pub fn is_valid_name(name: &str) -> bool {
	(1..=64).contains(&name.len())
		&& !name.starts_with('.')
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
		.filter(|name| is_valid_name(name) && !name.ends_with(PARTIAL))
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
pub fn prepare(request: &Prepare) -> anyhow::Result<Image> {
	ensure!(cfg!(target_os = "macos"), "macOS images can only be prepared on a Mac");
	// SAFETY: geteuid has no preconditions.
	let root = unsafe { libc::geteuid() } == 0;
	ensure!(
		root,
		"preparing an image needs root: the guest agent must be root-owned on the guest's disk"
	);
	ensure!(!request.to.exists(), "{} already exists", request.to.display());
	let parent = request.to.parent().context("--to has no parent")?;
	fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
	ensure_only_root_writes(&fs::canonicalize(parent)?)?;
	let config: Value = serde_json::from_slice(
		&fs::read(request.from.join("config.json"))
			.with_context(|| format!("{} has no config.json", request.from.display()))?,
	)?;
	ensure!(config["os"] == "darwin", "{} is not a macOS image", request.from.display());
	let model = config["hardwareModel"]
		.as_str()
		.context("config.json has no hardwareModel")?;
	let agent = fs::read(&request.agent)
		.with_context(|| format!("reading the guest agent {}", request.agent.display()))?;

	let mut name = request.to.as_os_str().to_owned();
	name.push(PARTIAL);
	let staging = Staging(PathBuf::from(name));
	let dir = staging.0.as_path();
	if dir.exists() {
		fs::remove_dir_all(dir)?;
	}
	fs::create_dir(dir)?;
	let files = GuestFiles::new(dir, dir.join(DISK));
	clone_disk(&request.from.join("disk.img"), &files.disk).context("cloning the disk")?;
	fs::copy(request.from.join("nvram.bin"), &files.aux).context("copying the boot storage")?;
	// Both copies keep the source's owner, who could write to the disk while
	// root works on it, and to the finished image, where every template starts.
	for file in [&files.disk, &files.aux] {
		chown(file, Some(0), Some(0))?;
		fs::set_permissions(file, fs::Permissions::from_mode(0o644))?;
	}
	fs::write(&files.identity, serde_json::to_vec(&json!({ "hardwareModel": model }))?)?;
	install_agent(&files.disk, &dir.join("data"), &agent, &request.user)?;
	let info = ImageInfo { user: request.user.clone(), agent_digest: sha256_digest(&agent) };
	fs::write(dir.join(IMAGE), serde_json::to_vec_pretty(&info)?)?;
	// The node clones the image as another user.
	for file in [&files.identity, &dir.join(IMAGE)] {
		fs::set_permissions(file, fs::Permissions::from_mode(0o644))?;
	}
	fs::set_permissions(dir, fs::Permissions::from_mode(0o755))?;
	fs::rename(dir, &request.to)?;
	Image::open(&request.to)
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

/// Removes an unfinished image.
struct Staging(PathBuf);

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
	let mut at = mount.to_owned();
	for dir in dirs.split('/') {
		at.push(dir);
		match fs::symlink_metadata(&at) {
			Ok(meta) => ensure!(meta.is_dir(), "{} is not a real directory", at.display()),
			Err(e) if e.kind() == io::ErrorKind::NotFound => fs::create_dir(&at)?,
			Err(e) => return Err(e.into()),
		}
	}
	at.push(name);
	// Removes a link itself, never what it points to.
	match fs::remove_file(&at) {
		Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
		_ => {},
	}
	let mut file = fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.open(&at)?;
	io::Write::write_all(&mut file, bytes)?;
	fchown(&file, Some(uid), Some(gid))?;
	file.set_permissions(fs::Permissions::from_mode(mode))?;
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
	io::Write::write_all(&mut convert.stdin.take().context("plutil has no stdin")?, &plist)?;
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
		let list = property_list(
			Command::new("/usr/bin/hdiutil")
				.args(["attach", "-imagekey", "diskimage-class=CRawDiskImage"])
				.args(["-nomount", "-owners", "on", "-plist"])
				.arg(disk),
		)?;
		let (disk, devices) = attached_devices(&list).context("hdiutil attached nothing")?;
		Ok(Self { disk, devices })
	}

	/// The image's macOS data volume.
	fn data_volume(&self) -> anyhow::Result<String> {
		let list =
			property_list(Command::new("/usr/sbin/diskutil").args(["apfs", "list", "-plist"]))?;
		data_volume(&list, &self.devices).context("the disk has no macOS data volume")
	}

	/// Detaches, reporting a failure: a disk still in use must not be cloned.
	fn detach(mut self) -> anyhow::Result<()> {
		let disk = std::mem::take(&mut self.disk);
		run(Command::new("/usr/bin/hdiutil").args(["detach", &disk])).map(drop)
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
/// -plist` output. Other disks of the Mac have one too.
fn data_volume(list: &Value, devices: &[String]) -> Option<String> {
	list["Containers"]
		.as_array()?
		.iter()
		.filter_map(|container| container["Volumes"].as_array())
		.flatten()
		.filter(|volume| {
			volume["Roles"]
				.as_array()
				.is_some_and(|roles| roles.iter().any(|role| role == "Data"))
		})
		.filter_map(|volume| volume["DeviceIdentifier"].as_str())
		.find(|device| devices.iter().any(|ours| ours == device))
		.map(str::to_owned)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn image_names_stay_inside_the_images_directory() {
		for name in ["xcode-27", "tahoe_26.6", "X"] {
			assert!(is_valid_name(name), "{name}");
		}
		for name in ["", "..", ".hidden", "a/b", "../x", "a b", &"x".repeat(65)] {
			assert!(!is_valid_name(name), "{name}");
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
		assert_eq!(data_volume(&list, &devices).as_deref(), Some("disk9s5"));
		assert_eq!(data_volume(&list, &["disk7".to_owned()]), None, "never the host's own");
	}
}
