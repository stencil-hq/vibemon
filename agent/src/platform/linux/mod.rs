//! Linux guests: PID-1 init, the `vmon.gc4` virtio-console channel, and the
//! ops that work through Linux kernel interfaces.

mod netlink;

use std::{
	collections::HashMap,
	ffi::{CString, OsString},
	fs::{self, File, OpenOptions},
	io::{self, Write},
	net::Ipv4Addr,
	os::unix::{ffi::OsStringExt, fs::MetadataExt},
	path::PathBuf,
	process::{Command, Stdio},
	str::FromStr,
	thread,
	time::{Duration, Instant},
};

use serde::Deserialize;
use serde_json::{Value, json};
use vmon_agent::{
	entropy, envd, gpu,
	logging::{self, Level},
	os, proto, provision, reaper, swap, unpack,
};

use crate::gc4::{Agent, io_error_json, send_json, string_array, string_field};

/// sysfs view of virtio-console ports: `<dev>/name` per `/dev/<dev>`.
const VIRTIO_PORTS: &str = "/sys/class/virtio-ports";
/// Upper bound for the VMM's port announcement to reach userspace.
const AGENT_PORT_WAIT: Duration = Duration::from_secs(10);
const CONSOLE: &str = "/dev/console";
const DEFAULT_IFACE: &str = "eth0";

/// Run the agent. As PID 1 a failure parks instead of exiting.
pub fn main() {
	let args: Vec<String> = std::env::args().collect();
	// SAFETY: `getpid` has no preconditions.
	let pid1 = unsafe { libc::getpid() } == 1;
	let result = if !pid1 && args.get(1).map(String::as_str) == Some("envd") {
		run_envd(&args[2..]).map_err(|err| format!("envd: {err}"))
	} else {
		run(pid1)
	};
	if let Err(err) = result {
		logging::emit(Level::Error, "agent exited", json!({"error": err}));
		eprintln!("vmon-agent: {err}");
		if pid1 {
			// PID 1 must never exit (kernel panic); park forever so the host can
			// still see the console log and kill the VM.
			loop {
				thread::park();
			}
		}
		std::process::exit(1);
	}
}

fn run(pid1: bool) -> Result<(), String> {
	if std::env::var_os("PATH").is_none() {
		// SAFETY: still single-threaded; no other thread reads the
		// environment.
		unsafe { std::env::set_var("PATH", os::DEFAULT_PATH) };
	}
	let cmdline = read_cmdline_after_proc(pid1)?;
	if pid1 {
		set_child_subreaper()?;
		init_pid1(&cmdline);
	}
	// Off the startup path: readiness does not wait for it.
	thread::spawn(enable_swap);
	// Before envd serves, so the first command already sees the GPU.
	gpu::init();
	match cmdline.get("vmon.agent").map(String::as_str) {
		Some("run") => run_one_shot(&cmdline),
		_ => serve(pid1),
	}
}

/// `vmon-agent envd [--port N]`: serve envd alone, in the foreground until
/// killed.
fn run_envd(args: &[String]) -> Result<(), String> {
	// Like upstream envd, only PATH is inherited: HOME/USER/... are per request
	// user.
	let env = std::env::var("PATH")
		.map(|path| vec![("PATH".to_owned(), path)])
		.unwrap_or_default();
	let mut config = envd::EnvdConfig { env, ..envd::EnvdConfig::default() };
	let mut args = args.iter();
	while let Some(arg) = args.next() {
		let value = if let Some(value) = arg.strip_prefix("--port=") {
			value
		} else if arg == "--port" {
			args.next().map_or("", String::as_str)
		} else {
			return Err(format!("unknown envd argument {arg:?} (usage: vmon-agent envd [--port N])"));
		};
		config.port = value
			.parse()
			.map_err(|_| format!("invalid port {value:?}"))?;
	}
	// Nothing else reaps the orphans of the processes envd spawns.
	os::adopt_orphans();
	envd::spawn(config).map_err(|err| err.to_string())?.join();
	Ok(())
}

fn enable_swap() {
	match swap::enable() {
		Ok(Some(swap)) => logging::emit(
			Level::Info,
			"compressed swap enabled",
			json!({"device": swap.device, "bytes": swap.bytes}),
		),
		Ok(None) => {},
		Err(err) => {
			logging::emit(
				Level::Warn,
				"compressed swap unavailable",
				json!({"error": err.to_string()}),
			);
		},
	}
}

/// Mount `/proc` first when PID 1 so the kernel cmdline is readable.
fn read_cmdline_after_proc(pid1: bool) -> Result<HashMap<String, String>, String> {
	if pid1 {
		fs::create_dir_all("/proc").map_err(|err| format!("create /proc: {err}"))?;
		mount_fs("proc", "/proc", "proc", 0, None)?;
	}
	Ok(read_cmdline())
}

/// `/dev` node of the virtio-console port named [`proto::AGENT_PORT_NAME`].
fn find_agent_port() -> Option<std::path::PathBuf> {
	fs::read_dir(VIRTIO_PORTS)
		.ok()?
		.flatten()
		.find_map(|entry| {
			let name = fs::read_to_string(entry.path().join("name")).ok()?;
			(name.trim_end() == proto::AGENT_PORT_NAME)
				.then(|| std::path::Path::new("/dev").join(entry.file_name()))
		})
}

/// Open the GC4 channel: the VMM's `vmon.gc4` virtio-console port, a plain
/// character device (no tty line discipline, so bytes pass verbatim). The
/// device names the port in a control handshake that can finish after
/// early userspace starts, so wait for it.
fn open_agent_port() -> Result<File, String> {
	let deadline = Instant::now() + AGENT_PORT_WAIT;
	loop {
		if let Some(path) = find_agent_port() {
			return OpenOptions::new()
				.read(true)
				.write(true)
				.open(&path)
				.map_err(|err| format!("open {}: {err}", path.display()));
		}
		if Instant::now() >= deadline {
			return Err(format!(
				"no virtio-console port named {} under {VIRTIO_PORTS} after {AGENT_PORT_WAIT:?}",
				proto::AGENT_PORT_NAME
			));
		}
		thread::sleep(Duration::from_millis(10));
	}
}

fn serve(pid1: bool) -> Result<(), String> {
	let device = open_agent_port()?;
	if pid1 {
		thread::spawn(|| {
			loop {
				reaper::reap_untracked();
				thread::sleep(Duration::from_millis(100));
			}
		});
	}
	// envd listens before readiness is announced, so the host may tunnel to
	// 49983 as soon as it sees SYNC. A failed envd is logged, not fatal: GC4
	// stays usable for diagnosis.
	let _envd = match envd::spawn(envd::EnvdConfig::default()) {
		Ok(handle) => Some(handle),
		Err(err) => {
			logging::emit(Level::Error, "envd failed to start", json!({"error": err.to_string()}));
			None
		},
	};
	// Announce readiness with one complete alignment marker. The host bridge
	// discards this marker before accepting clients, so no partial startup
	// frame can leave a newly connected reader out of alignment.
	{
		let mut out = &device;
		out.write_all(&proto::SYNC)
			.map_err(|err| format!("write ready marker to the agent port: {err}"))?;
		out.flush()
			.map_err(|err| format!("flush ready marker to the agent port: {err}"))?;
	}
	let connection = device
		.try_clone()
		.map_err(|err| format!("clone the agent port: {err}"))?;
	let agent = Agent::new(device);
	logging::emit(
		Level::Info,
		"agent ready",
		json!({"version": env!("CARGO_PKG_VERSION"), "pid1": pid1}),
	);
	agent.serve(connection)
}

/// `/proc/sys/kernel/random/uuid`.
pub fn random_uuid() -> Option<String> {
	fs::read_to_string("/proc/sys/kernel/random/uuid")
		.ok()
		.map(|value| value.trim().to_owned())
}

/// What a PTY session keeps of the `env` it was opened with: nothing, since
/// [`session_context`] reads the shell's own from `/proc`.
pub fn session_env(_env: Vec<(String, String)>) -> Vec<(String, String)> {
	Vec::new()
}

/// Working directory and environment of the shell of PTY session `pid`.
pub fn session_context(
	pid: i32,
	_opened_with: Vec<(String, String)>,
) -> (Option<PathBuf>, Vec<(OsString, OsString)>) {
	let cwd = fs::read_link(format!("/proc/{pid}/cwd")).ok();
	let environ = fs::read(format!("/proc/{pid}/environ")).unwrap_or_default();
	let vars = environ
		.split(|byte| *byte == 0)
		.filter_map(|entry| {
			let index = entry.iter().position(|byte| *byte == b'=')?;
			Some((
				OsString::from_vec(entry[..index].to_vec()),
				OsString::from_vec(entry[index + 1..].to_vec()),
			))
		})
		.collect();
	(cwd, vars)
}

/// `exec` gets exactly the request's environment.
pub const fn default_exec_env(_env: &mut Vec<(String, String)>) {}

impl<W: Write + Send + 'static> Agent<W> {
	pub fn activity(&self, id: u32) {
		match activity_sample() {
			Ok(sample) => self.send_resp(id, sample),
			Err(error) => self.send_error(id, format!("reading guest activity: {error}")),
		}
	}

	pub fn reseed(&self, id: u32, request: &Value) {
		match entropy::reseed(request) {
			Ok(()) => self.send_resp(id, json!({"ok": true})),
			Err(err) => self.send_io_error(id, format!("reseed: {err}"), &err),
		}
	}

	pub fn oci_unpack(&self, id: u32, request: &Value) {
		let layers = match string_array(request, "layers") {
			Ok(layers) => layers
				.into_iter()
				.map(std::path::PathBuf::from)
				.collect::<Vec<_>>(),
			Err(err) => return self.send_error(id, err),
		};
		let dest = match string_field(request, "dest") {
			Ok(dest) => std::path::PathBuf::from(dest),
			Err(err) => return self.send_error(id, err),
		};
		let writer = self.writer.clone();
		thread::spawn(move || {
			let started = std::time::Instant::now();
			let response = match unpack::apply_layers(&layers, &dest) {
				Ok(stats) => {
					logging::emit(
						Level::Info,
						"oci_unpack done",
						json!({
							"layers": layers.len(), "files": stats.files, "bytes": stats.bytes,
							"ms": started.elapsed().as_millis() as u64,
						}),
					);
					json!({"ok": true, "bytes": stats.bytes, "files": stats.files, "whiteouts": stats.whiteouts})
				},
				Err(err) => io_error_json(format!("oci_unpack: {err}"), &err),
			};
			send_json(&writer, proto::FRAME_RESP, id, &response);
		});
	}

	pub fn provision(&self, id: u32, request: Value) {
		let request: provision::ProvisionRequest = match serde_json::from_value(request) {
			Ok(request) => request,
			Err(err) => return self.send_error(id, format!("provision request: {err}")),
		};
		let writer = self.writer.clone();
		thread::spawn(move || {
			let response = match provision::provision(&request) {
				Ok(user) => {
					let mut value = serde_json::to_value(user).unwrap_or_default();
					value["ok"] = json!(true);
					value
				},
				Err(err) => io_error_json(format!("provision: {err}"), &err),
			};
			send_json(&writer, proto::FRAME_RESP, id, &response);
		});
	}

	pub fn gpu_release(&self, id: u32) {
		let writer = self.writer.clone();
		thread::spawn(move || {
			let response = match gpu::release() {
				Ok(()) => json!({"ok": true}),
				Err(err) => json!({"ok": false, "error": err}),
			};
			send_json(&writer, proto::FRAME_RESP, id, &response);
		});
	}

	pub fn poweroff(&self, id: u32) {
		self.send_resp(id, json!({"ok": true}));
		logging::emit(Level::Info, "powering off", Value::Null);
		power_off();
	}

	pub fn mount(&self, id: u32, request: &Value) {
		let Some(tag) = request
			.get("source")
			.or_else(|| request.get("tag"))
			.and_then(Value::as_str)
			.map(str::to_owned)
		else {
			self.send_error(id, "source (or tag) must be a string");
			return;
		};
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let fstype = request
			.get("fstype")
			.and_then(Value::as_str)
			.unwrap_or("virtiofs");
		let ro = request.get("ro").and_then(Value::as_bool).unwrap_or(false);

		if let Err(err) = fs::create_dir_all(&path) {
			self.send_error(id, format!("mount mkdir {path}: {err}"));
			return;
		}

		let Ok(source) = CString::new(tag.as_str()) else {
			self.send_error(id, "tag contains an interior nul byte");
			return;
		};
		let Ok(target) = CString::new(path.as_str()) else {
			self.send_error(id, "path contains an interior nul byte");
			return;
		};
		let Ok(fs_type) = CString::new(fstype) else {
			self.send_error(id, "fstype contains an interior nul byte");
			return;
		};
		let flags = if ro { libc::MS_RDONLY } else { 0 };
		let options = match request
			.get("options")
			.and_then(Value::as_str)
			.map(CString::new)
		{
			None => None,
			Some(Ok(options)) => Some(options),
			Some(Err(_)) => {
				self.send_error(id, "options contain an interior nul byte");
				return;
			},
		};
		let data = options
			.as_ref()
			.map_or(std::ptr::null(), |options| options.as_ptr().cast());

		// SAFETY: all C strings are nul-terminated and live across the call;
		// data is null or a nul-terminated option string.
		let rc =
			unsafe { libc::mount(source.as_ptr(), target.as_ptr(), fs_type.as_ptr(), flags, data) };
		if rc != 0 {
			self.send_error(id, format!("mount {tag} -> {path}: {}", io::Error::last_os_error()));
			return;
		}
		self.send_resp(id, json!({"ok": true}));
	}

	pub fn mount_overlay(&self, id: u32, request: &Value) {
		let tag = match string_field(request, "tag") {
			Ok(tag) => tag,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let base = format!("/var/lib/vmon/s3/{tag}");
		let lower = format!("{base}/lower");
		let upper = format!("{base}/upper");
		let work = format!("{base}/work");

		for directory in [&lower, &upper, &work, &path] {
			if let Err(err) = fs::create_dir_all(directory) {
				self.send_error(id, format!("mount_overlay mkdir {directory}: {err}"));
				return;
			}
		}

		let Ok(source) = CString::new(tag.as_str()) else {
			self.send_error(id, "mount_overlay tag contains an interior nul byte");
			return;
		};
		let Ok(lower_target) = CString::new(lower.as_str()) else {
			self.send_error(id, "mount_overlay lower path contains an interior nul byte");
			return;
		};
		let Ok(virtiofs) = CString::new("virtiofs") else {
			self.send_error(id, "mount_overlay virtiofs type contains an interior nul byte");
			return;
		};

		// SAFETY: the source, target, and filesystem type C strings are
		// nul-terminated and live across the call; virtiofs takes no data.
		let rc = unsafe {
			libc::mount(
				source.as_ptr(),
				lower_target.as_ptr(),
				virtiofs.as_ptr(),
				libc::MS_RDONLY,
				std::ptr::null(),
			)
		};
		if rc != 0 {
			self.send_error(
				id,
				format!("mount_overlay lower {tag} -> {lower}: {}", io::Error::last_os_error()),
			);
			return;
		}
		// The overlay root takes the upper dir's attributes: mirror the
		// lower root's so users the lower admits may write at the top.
		if let Ok(meta) = fs::metadata(&lower) {
			use std::os::unix::fs::PermissionsExt;
			let _ = fs::set_permissions(&upper, fs::Permissions::from_mode(meta.mode() & 0o7777));
			let _ = std::os::unix::fs::chown(&upper, Some(meta.uid()), Some(meta.gid()));
		}

		let Ok(overlay_source) = CString::new("overlay") else {
			self.send_error(id, "mount_overlay overlay source contains an interior nul byte");
			return;
		};
		let Ok(target) = CString::new(path.as_str()) else {
			self.send_error(id, "mount_overlay path contains an interior nul byte");
			return;
		};
		let Ok(overlay_type) = CString::new("overlay") else {
			self.send_error(id, "mount_overlay overlay type contains an interior nul byte");
			return;
		};
		let options = format!("lowerdir={lower},upperdir={upper},workdir={work}");
		let Ok(data) = CString::new(options) else {
			self.send_error(id, "mount_overlay options contain an interior nul byte");
			return;
		};

		// SAFETY: source, target, filesystem type, and data are
		// nul-terminated C strings that remain live across the call; data
		// contains the overlayfs lowerdir, upperdir, and workdir options.
		let rc = unsafe {
			libc::mount(
				overlay_source.as_ptr(),
				target.as_ptr(),
				overlay_type.as_ptr(),
				0,
				data.as_ptr().cast(),
			)
		};
		if rc != 0 {
			self.send_error(
				id,
				format!("mount_overlay overlay {path}: {}", io::Error::last_os_error()),
			);
			return;
		}

		self.send_resp(id, json!({"ok": true}));
	}
}

/// `reboot(2)` command that makes the VMM exit cleanly. `x86_64`
/// direct-kernel boots carry no ACPI tables, so `RB_POWER_OFF` would only
/// halt the vCPUs and the VMM would never exit; a restart under the
/// `reboot=t` cmdline triple-faults into `KVM_EXIT_SHUTDOWN`, which the VMM
/// treats as a clean guest shutdown. aarch64 powers off through PSCI
/// `SYSTEM_OFF`.
#[cfg(target_arch = "x86_64")]
const POWER_OFF_CMD: libc::c_int = libc::RB_AUTOBOOT;
#[cfg(not(target_arch = "x86_64"))]
const POWER_OFF_CMD: libc::c_int = libc::RB_POWER_OFF;

/// Sync, unmount real filesystems, and power the VM off. Never returns
/// unless `reboot` fails.
fn power_off() {
	if let Err(err) = gpu::release() {
		logging::emit(Level::Error, "NVIDIA driver unload failed", json!({"error": err}));
	}
	// SAFETY: `sync` takes no arguments.
	unsafe { libc::sync() };
	let mounts = fs::read_to_string("/proc/mounts").unwrap_or_default();
	let pseudo = ["proc", "sysfs", "devtmpfs", "devpts", "tmpfs", "cgroup2", "mqueue", "virtiofs"];
	for line in mounts.lines().rev() {
		let mut fields = line.split_ascii_whitespace();
		let (Some(_), Some(target), Some(fstype)) = (fields.next(), fields.next(), fields.next())
		else {
			continue;
		};
		if target == "/" || pseudo.contains(&fstype) {
			continue;
		}
		let target = target.replace("\\040", " ");
		if let Ok(target) = CString::new(target) {
			// SAFETY: valid C string; failure leaves the mount for the kernel.
			unsafe {
				if libc::umount2(target.as_ptr(), 0) != 0 {
					libc::umount2(target.as_ptr(), libc::MNT_DETACH);
				}
			}
		}
	}
	// SAFETY: remount of `/` read-only with null source/type/data is valid.
	unsafe {
		libc::mount(
			std::ptr::null(),
			c"/".as_ptr(),
			std::ptr::null(),
			libc::MS_REMOUNT | libc::MS_RDONLY,
			std::ptr::null(),
		);
		libc::sync();
		libc::reboot(POWER_OFF_CMD);
	}
	logging::emit(
		Level::Error,
		"poweroff failed",
		json!({"error": io::Error::last_os_error().to_string()}),
	);
}

fn activity_sample() -> io::Result<Value> {
	let stat = fs::read_to_string("/proc/stat")?;
	let cpu_ticks = stat
		.lines()
		.next()
		.filter(|line| line.starts_with("cpu "))
		.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing aggregate CPU row"))?
		.split_ascii_whitespace()
		.skip(1)
		.enumerate()
		.filter(|(index, _)| matches!(index, 0 | 1 | 2 | 5 | 6 | 7))
		.filter_map(|(_, value)| value.parse::<u64>().ok())
		.fold(0_u64, u64::saturating_add);
	let disk_sectors = fs::read_to_string("/proc/diskstats")?
		.lines()
		.filter_map(|line| {
			let mut fields = line.split_ascii_whitespace();
			let read = fields.nth(5)?.parse::<u64>().ok()?;
			let written = fields.nth(3)?.parse::<u64>().ok()?;
			Some(read.saturating_add(written))
		})
		.fold(0_u64, u64::saturating_add);
	let network_bytes = fs::read_to_string("/proc/net/dev")?
		.lines()
		.filter_map(|line| line.split_once(':').map(|(_, counters)| counters))
		.filter_map(|counters| {
			let mut fields = counters.split_ascii_whitespace();
			let received = fields.next()?.parse::<u64>().ok()?;
			let sent = fields.nth(7)?.parse::<u64>().ok()?;
			Some(received.saturating_add(sent))
		})
		.fold(0_u64, u64::saturating_add);
	Ok(json!({
		"ok": true,
		"cpu_ticks": cpu_ticks,
		"disk_sectors": disk_sectors,
		"network_bytes": network_bytes,
	}))
}

/// PID-1 duties: pseudo filesystems, loopback, hostname. Failures are
/// logged, never fatal (a missing mount point or kernel feature must not
/// keep GC4 from coming up). `/tmp` stays on the rootfs: template build
/// steps run under this init, and files they write to `/tmp` must persist
/// into the template like they do upstream.
fn init_pid1(cmdline: &HashMap<String, String>) {
	let nosuid = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC;
	let mounts: [(&str, &str, &str, libc::c_ulong, Option<&str>); 7] = [
		("sysfs", "/sys", "sysfs", nosuid, None),
		("devtmpfs", "/dev", "devtmpfs", libc::MS_NOSUID, Some("mode=0755")),
		(
			"devpts",
			"/dev/pts",
			"devpts",
			libc::MS_NOSUID | libc::MS_NOEXEC,
			Some("gid=5,mode=620,ptmxmode=666"),
		),
		("tmpfs", "/dev/shm", "tmpfs", libc::MS_NOSUID | libc::MS_NODEV, Some("mode=1777")),
		("tmpfs", "/run", "tmpfs", libc::MS_NOSUID | libc::MS_NODEV, Some("mode=0755")),
		("cgroup2", "/sys/fs/cgroup", "cgroup2", nosuid, None),
		("none", "/run/e2b", "", 0, None),
	];
	for (source, target, fstype, flags, data) in mounts {
		if let Err(err) = fs::create_dir_all(target) {
			logging::emit(
				Level::Warn,
				"mkdir failed",
				json!({"path": target, "error": err.to_string()}),
			);
			continue;
		}
		if fstype.is_empty() {
			continue;
		}
		if let Err(err) = mount_fs(source, target, fstype, flags, data) {
			logging::emit(Level::Warn, "mount failed", json!({"path": target, "error": err}));
		}
	}
	let _ = std::os::unix::fs::symlink("/proc/self/fd", "/dev/fd");
	if let Err(err) = bring_up("lo") {
		logging::emit(Level::Warn, "lo up failed", json!({"error": err}));
	}
	let hostname = cmdline
		.get("vmon.hostname")
		.cloned()
		.or_else(|| {
			fs::read_to_string("/etc/hostname")
				.ok()
				.map(|h| h.trim().to_owned())
		})
		.filter(|h| !h.is_empty())
		.unwrap_or_else(|| "vibemon".to_owned());
	// SAFETY: pointer/length describe the live `hostname` bytes.
	if unsafe { libc::sethostname(hostname.as_ptr().cast(), hostname.len()) } != 0 {
		logging::emit(
			Level::Warn,
			"sethostname failed",
			json!({"error": io::Error::last_os_error().to_string()}),
		);
	}
}

fn bring_up(iface: &str) -> Result<(), String> {
	let name = CString::new(iface).map_err(|err| err.to_string())?;
	// SAFETY: `name` is a valid C string.
	let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
	if index == 0 {
		return Err(format!("if_nametoindex {iface}: {}", io::Error::last_os_error()));
	}
	netlink::set_link_up(index)
}

fn mount_fs(
	source: &str,
	target: &str,
	fstype: &str,
	flags: libc::c_ulong,
	data: Option<&str>,
) -> Result<(), String> {
	let source = CString::new(source).map_err(|err| err.to_string())?;
	let target = CString::new(target).map_err(|err| err.to_string())?;
	let fstype = CString::new(fstype).map_err(|err| err.to_string())?;
	let data = data
		.map(CString::new)
		.transpose()
		.map_err(|err| err.to_string())?;
	let data_ptr = data
		.as_ref()
		.map_or(std::ptr::null(), |d| d.as_ptr().cast());
	// SAFETY: all C strings are nul-terminated and live across the call.
	let rc =
		unsafe { libc::mount(source.as_ptr(), target.as_ptr(), fstype.as_ptr(), flags, data_ptr) };
	if rc == 0 {
		return Ok(());
	}
	let err = io::Error::last_os_error();
	if err.raw_os_error() == Some(libc::EBUSY) {
		Ok(())
	} else {
		Err(format!("mount {target:?}: {err}"))
	}
}

fn set_child_subreaper() -> Result<(), String> {
	// SAFETY: PR_SET_CHILD_SUBREAPER takes integer arguments only; enabling
	// it for the agent lets PID1 reap orphaned descendants.
	let rc = unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
	if rc == 0 {
		Ok(())
	} else {
		Err(format!("prctl PR_SET_CHILD_SUBREAPER: {}", io::Error::last_os_error()))
	}
}

fn read_cmdline() -> HashMap<String, String> {
	fs::read_to_string("/proc/cmdline")
		.unwrap_or_default()
		.split_whitespace()
		.map(|part| match part.split_once('=') {
			Some((key, value)) => (key.to_string(), value.to_string()),
			None => (part.to_string(), "1".to_string()),
		})
		.collect()
}

#[derive(Deserialize)]
struct Entry {
	cmd: Vec<String>,
	cwd: Option<String>,
	env: Option<HashMap<String, String>>,
}

fn run_one_shot(cmdline: &HashMap<String, String>) -> Result<(), String> {
	let encoded = cmdline
		.get("vmon.entry")
		.ok_or_else(|| "vmon.entry missing".to_string())?;
	let bytes = decode_base64(encoded)?;
	let entry: Entry = serde_json::from_slice(&bytes).map_err(|err| format!("entry json: {err}"))?;
	if entry.cmd.is_empty() {
		return Err("entry cmd must not be empty".to_string());
	}

	let console = OpenOptions::new()
		.read(true)
		.write(true)
		.open(CONSOLE)
		.map_err(|err| format!("open {CONSOLE}: {err}"))?;

	let mut command = Command::new(&entry.cmd[0]);
	command.args(&entry.cmd[1..]);
	if let Some(cwd) = entry.cwd {
		command.current_dir(cwd);
	}
	command.env_clear();
	if let Some(env) = entry.env {
		command.envs(env);
	}
	command
		.stdin(Stdio::from(
			console
				.try_clone()
				.map_err(|err| format!("clone console stdin: {err}"))?,
		))
		.stdout(Stdio::from(
			console
				.try_clone()
				.map_err(|err| format!("clone console stdout: {err}"))?,
		))
		.stderr(Stdio::from(console));

	let mut child = command
		.spawn()
		.map_err(|err| format!("spawn entry: {err}"))?;
	let _ = child.wait().map_err(|err| format!("wait entry: {err}"))?;
	reboot_guest()
}

fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
	let mut out = Vec::with_capacity(input.len() * 3 / 4);
	let mut buffer = 0u32;
	let mut bits = 0u8;

	for byte in input.bytes() {
		let value = match byte {
			b'A'..=b'Z' => byte - b'A',
			b'a'..=b'z' => byte - b'a' + 26,
			b'0'..=b'9' => byte - b'0' + 52,
			b'+' | b'-' => 62,
			b'/' | b'_' => 63,
			b'=' => break,
			b'\n' | b'\r' | b'\t' | b' ' => continue,
			_ => return Err(format!("invalid base64 byte 0x{byte:02x}")),
		} as u32;
		buffer = (buffer << 6) | value;
		bits += 6;
		if bits >= 8 {
			bits -= 8;
			out.push(((buffer >> bits) & 0xff) as u8);
		}
	}
	Ok(out)
}

fn reboot_guest() -> Result<(), String> {
	// SAFETY: `sync` and `reboot` take no Rust pointers; RB_AUTOBOOT asks
	// the kernel to restart the guest after pending writes are flushed.
	unsafe {
		libc::sync();
		if libc::reboot(libc::RB_AUTOBOOT) == 0 {
			Ok(())
		} else {
			Err(format!("reboot: {}", io::Error::last_os_error()))
		}
	}
}

/// Point `eth0` at `ip/prefix` via `gw`. The host name is PID 1's business.
pub fn apply_net_config(ip: &str, prefix: u8, gw: &str, dns: &[String]) -> Result<(), String> {
	let ip = Ipv4Addr::from_str(ip).map_err(|err| format!("ip: {err}"))?;
	let gw = Ipv4Addr::from_str(gw).map_err(|err| format!("gw: {err}"))?;
	let ifname = CString::new(DEFAULT_IFACE).map_err(|err| err.to_string())?;
	// SAFETY: `ifname` is a nul-terminated string that lives across the call.
	let ifindex = unsafe { libc::if_nametoindex(ifname.as_ptr()) };
	if ifindex == 0 {
		return Err(format!("if_nametoindex {DEFAULT_IFACE}: {}", io::Error::last_os_error()));
	}

	netlink::set_link_up(ifindex)?;
	netlink::flush_ipv4_addrs(ifindex)?;
	netlink::add_ipv4_addr(ifindex, ip, prefix)?;
	netlink::add_default_route(ifindex, gw)?;
	write_resolv_conf(dns)
}

fn write_resolv_conf(dns: &[String]) -> Result<(), String> {
	if dns.is_empty() {
		return Ok(());
	}
	let mut data = String::new();
	for server in dns {
		data.push_str("nameserver ");
		data.push_str(server);
		data.push('\n');
	}
	// A symlink (e.g. into systemd-resolved's /run directory) may dangle; the
	// sandbox's resolver config must not depend on it.
	if fs::symlink_metadata("/etc/resolv.conf").is_ok_and(|meta| meta.file_type().is_symlink()) {
		fs::remove_file("/etc/resolv.conf")
			.map_err(|err| format!("unlink /etc/resolv.conf: {err}"))?;
	}
	fs::write("/etc/resolv.conf", data).map_err(|err| format!("write /etc/resolv.conf: {err}"))
}
