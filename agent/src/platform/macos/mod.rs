//! macOS guests: a root `LaunchDaemon` serving GC4 on a vsock port, and the ops
//! that work through macOS interfaces. `launchd` is PID 1, so there is no init
//! work and nothing to reap.

mod net;

use std::{
	ffi::{CStr, OsString},
	io::{self, Write},
	mem::size_of,
	net::{Ipv4Addr, TcpListener},
	os::{
		fd::{AsRawFd, FromRawFd, OwnedFd},
		unix::{ffi::OsStringExt, net::UnixStream},
	},
	path::PathBuf,
	process::Command,
	thread,
};

pub use net::apply_net_config;
use serde_json::{Value, json};
use vmon_agent::{
	envd,
	logging::{self, Level},
	os, proto,
};

use crate::{
	gc4::{Agent, string_field},
	listen::{self, Port},
};

/// Run the agent; `launchd` restarts it after a failure.
pub fn main() {
	if let Err(err) = run() {
		logging::emit(Level::Error, "agent exited", json!({"error": err}));
		std::process::exit(1);
	}
}

fn run() -> Result<(), String> {
	// SAFETY: still single-threaded; no other thread reads the environment.
	unsafe {
		// `launchd` gives a daemon a minimal `PATH` and no login environment.
		std::env::set_var("PATH", os::DEFAULT_PATH);
		for (key, value) in
			[("HOME", "/var/root"), ("USER", "root"), ("LOGNAME", "root"), ("TERM", "xterm-256color")]
		{
			if std::env::var_os(key).is_none() {
				std::env::set_var(key, value);
			}
		}
	}
	let listener = vsock_listen(proto::AGENT_VSOCK_PORT)
		.map_err(|err| format!("listen on vsock port {}: {err}", proto::AGENT_VSOCK_PORT))?;
	// envd listens before the first connection is accepted, so the host may
	// tunnel to 49983 as soon as it sees SYNC. Without envd there is no SYNC:
	// the host would hand its token to whatever has the port instead.
	let _envd =
		start_envd(envd::EnvdConfig::default()).map_err(|err| format!("start envd: {err}"))?;
	let agent = Agent::new(Port::default());
	logging::emit(Level::Info, "agent ready", json!({"version": env!("CARGO_PKG_VERSION")}));
	listen::serve(&agent, std::iter::repeat_with(move || vsock_accept(&listener)))
}

/// Start envd, or fail if another process would get the host's tunnels.
fn start_envd(config: envd::EnvdConfig) -> io::Result<envd::EnvdHandle> {
	// std sets SO_REUSEADDR, with which macOS grants the wildcard address even
	// while another process listens on 127.0.0.1 and takes every connection to
	// it. So take 127.0.0.1 first; once envd listens, only root still could.
	let _loopback = TcpListener::bind((Ipv4Addr::LOCALHOST, config.port))?;
	envd::spawn(config)
}

fn set_cloexec(fd: &OwnedFd) -> io::Result<()> {
	// SAFETY: `fd` is open; F_SETFD takes an integer.
	if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
		return Err(io::Error::last_os_error());
	}
	Ok(())
}

fn vsock_listen(port: u32) -> io::Result<OwnedFd> {
	// SAFETY: integer arguments only; returns a new fd or -1.
	let fd = unsafe { libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM, 0) };
	if fd < 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: a freshly opened fd we own.
	let socket = unsafe { OwnedFd::from_raw_fd(fd) };
	set_cloexec(&socket)?;
	// SAFETY: plain data; zero is a valid value.
	let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
	addr.svm_len = size_of::<libc::sockaddr_vm>() as u8;
	addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
	addr.svm_port = port;
	addr.svm_cid = libc::VMADDR_CID_ANY;
	// SAFETY: `addr` is an initialized sockaddr_vm of the given length.
	let failed = unsafe {
		libc::bind(
			fd,
			std::ptr::from_ref(&addr).cast(),
			size_of::<libc::sockaddr_vm>() as libc::socklen_t,
		) != 0 || libc::listen(fd, 8) != 0
	};
	if failed {
		return Err(io::Error::last_os_error());
	}
	Ok(socket)
}

/// The next connection from the host. The channel runs commands as root, so a
/// process of the guest itself must never get it.
fn vsock_accept(listener: &OwnedFd) -> io::Result<UnixStream> {
	loop {
		// SAFETY: plain data; zero is a valid value.
		let mut peer: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
		let mut len = size_of::<libc::sockaddr_vm>() as libc::socklen_t;
		// SAFETY: `listener` is a listening socket, and `peer` is writable for
		// the `len` bytes given.
		let fd = unsafe {
			libc::accept(listener.as_raw_fd(), std::ptr::from_mut(&mut peer).cast(), &mut len)
		};
		if fd < 0 {
			return Err(io::Error::last_os_error());
		}
		// SAFETY: a freshly accepted fd we own.
		let fd = unsafe { OwnedFd::from_raw_fd(fd) };
		// Copied out: the struct is packed.
		let cid = peer.svm_cid;
		if cid != libc::VMADDR_CID_HOST {
			logging::emit(
				Level::Warn,
				"refused an agent connection from inside the guest",
				json!({"cid": cid}),
			);
			continue;
		}
		set_cloexec(&fd)?;
		// `UnixStream` only reads, writes, and shuts down, on any stream socket.
		return Ok(UnixStream::from(fd));
	}
}

/// A random (version 4) UUID.
pub fn random_uuid() -> Option<String> {
	let mut b = [0u8; 16];
	if !os::fill_random(&mut b) {
		return None;
	}
	b[6] = (b[6] & 0x0f) | 0x40;
	b[8] = (b[8] & 0x3f) | 0x80;
	let hex = format!("{:032x}", u128::from_be_bytes(b));
	Some(format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]))
}

/// What a PTY session keeps of the `env` it was opened with, for
/// [`session_context`].
pub const fn session_env(env: Vec<(String, String)>) -> Vec<(String, String)> {
	env
}

/// Working directory and environment of the shell of PTY session `pid`. The
/// kernel hides the environment of system binaries, so it is rebuilt from what
/// the session was opened with, which is what Linux's `/proc` reports too.
pub fn session_context(
	pid: i32,
	opened_with: Vec<(String, String)>,
) -> (Option<PathBuf>, Vec<(OsString, OsString)>) {
	let mut vars: Vec<_> = std::env::vars_os().collect();
	vars.extend(
		opened_with
			.into_iter()
			.map(|(key, value)| (key.into(), value.into())),
	);
	(process_cwd(pid), vars)
}

fn process_cwd(pid: i32) -> Option<PathBuf> {
	// SAFETY: plain data; zero is a valid value.
	let mut info: libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
	let size = size_of::<libc::proc_vnodepathinfo>() as libc::c_int;
	// SAFETY: `info` is writable for `size` bytes.
	let written = unsafe {
		libc::proc_pidinfo(
			pid,
			libc::PROC_PIDVNODEPATHINFO,
			0,
			std::ptr::from_mut(&mut info).cast(),
			size,
		)
	};
	if written < size {
		return None;
	}
	// SAFETY: `vip_path` is one NUL-terminated MAXPATHLEN buffer, declared by
	// libc as an array of arrays.
	let path = unsafe { CStr::from_ptr(info.pvi_cdir.vip_path.as_ptr().cast()) };
	Some(OsString::from_vec(path.to_bytes().to_vec()).into())
}

/// Processes find Homebrew and the system tools even when the request names no
/// `PATH`; the libc default has neither.
pub fn default_exec_env(env: &mut Vec<(String, String)>) {
	if !env.iter().any(|(key, _)| key == "PATH") {
		env.push(("PATH".to_owned(), os::DEFAULT_PATH.to_owned()));
	}
}

impl<W: Write + Send + 'static> Agent<W> {
	fn unsupported(&self, id: u32, op: &str) {
		self.send_error(id, format!("{op} is not supported on macOS guests"));
	}

	pub fn activity(&self, id: u32) {
		self.unsupported(id, "activity");
	}

	pub fn reseed(&self, id: u32, _request: &Value) {
		self.unsupported(id, "reseed");
	}

	pub fn oci_unpack(&self, id: u32, _request: &Value) {
		self.unsupported(id, "oci_unpack");
	}

	#[allow(clippy::needless_pass_by_value, reason = "same signature as on Linux")]
	pub fn provision(&self, id: u32, _request: Value) {
		self.unsupported(id, "provision");
	}

	pub fn mount_overlay(&self, id: u32, _request: &Value) {
		self.unsupported(id, "mount_overlay");
	}

	/// There is never an NVIDIA driver to unload.
	pub fn gpu_release(&self, id: u32) {
		self.send_resp(id, json!({"ok": true}));
	}

	pub fn poweroff(&self, id: u32) {
		self.send_resp(id, json!({"ok": true}));
		logging::emit(Level::Info, "powering off", Value::Null);
		os::sync_filesystems();
		// Waited for elsewhere: the frame loop keeps serving while the system
		// stops its services.
		thread::spawn(|| {
			let result = Command::new("/sbin/shutdown").args(["-h", "now"]).status();
			if !matches!(&result, Ok(status) if status.success()) {
				logging::emit(
					Level::Error,
					"poweroff failed",
					json!({"result": format!("{result:?}")}),
				);
			}
		});
	}

	/// virtio-fs only: there are no Linux block file systems here.
	pub fn mount(&self, id: u32, request: &Value) {
		let Some(tag) = request
			.get("source")
			.or_else(|| request.get("tag"))
			.and_then(Value::as_str)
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
		if fstype != "virtiofs" {
			self.unsupported(id, &format!("mounting {fstype}"));
			return;
		}
		if let Err(err) = std::fs::create_dir_all(&path) {
			self.send_error(id, format!("mount mkdir {path}: {err}"));
			return;
		}
		let mut command = Command::new("/sbin/mount");
		command.args(["-t", "virtiofs"]);
		if request.get("ro").and_then(Value::as_bool).unwrap_or(false) {
			command.arg("-r");
		}
		if let Some(options) = request.get("options").and_then(Value::as_str) {
			command.args(["-o", options]);
		}
		match command.args([tag, &path]).output() {
			Ok(output) if output.status.success() => self.send_resp(id, json!({"ok": true})),
			Ok(output) => self.send_error(
				id,
				format!("mount {tag} -> {path}: {}", String::from_utf8_lossy(&output.stderr).trim()),
			),
			Err(err) => self.send_io_error(id, format!("mount {tag} -> {path}: {err}"), &err),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn envd_does_not_share_its_port_with_a_loopback_listener() {
		let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
		let port = other.local_addr().unwrap().port();
		let config = envd::EnvdConfig { port, ..envd::EnvdConfig::default() };
		let Err(err) = start_envd(config) else {
			panic!("envd started behind another listener");
		};
		assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
	}
}
