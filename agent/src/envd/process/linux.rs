//! Signalling through a pidfd, `/proc` OOM priority, and cgroup placement.

use std::{
	ffi::{CStr, CString},
	io,
	os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
	process::ExitStatus,
};

use parking_lot::Mutex;
use tokio::process::Child;

/// How `Proc::signal` reaches the process.
pub enum SignalTarget {
	/// Its pidfd, so a recycled pid is never hit.
	Pidfd(OwnedFd),
	/// Its bare pid, where `pidfd_open` is unavailable.
	Pid,
	/// Reaped: nothing to signal, and the pidfd is closed (an exited process
	/// stays in the registry for `EXIT_RETENTION`, which must not pin an fd).
	Reaped,
}

impl SignalTarget {
	pub fn new(pid: u32) -> Self {
		pidfd_open(pid).map_or(Self::Pid, Self::Pidfd)
	}

	pub fn signal(&self, pid: u32, sig: libc::c_int) -> io::Result<()> {
		let rc = match self {
			// SAFETY: raw syscall with a valid pidfd and null siginfo.
			Self::Pidfd(fd) => unsafe {
				libc::syscall(
					libc::SYS_pidfd_send_signal,
					fd.as_raw_fd(),
					sig,
					std::ptr::null::<libc::siginfo_t>(),
					0,
				)
			},
			Self::Pid => {
				// SAFETY: plain kill(2).
				libc::c_long::from(unsafe { libc::kill(pid.cast_signed(), sig) })
			},
			Self::Reaped => return Err(io::Error::from_raw_os_error(libc::ESRCH)),
		};
		if rc == 0 {
			Ok(())
		} else {
			Err(io::Error::last_os_error())
		}
	}
}

fn pidfd_open(pid: u32) -> Option<OwnedFd> {
	// SAFETY: raw pidfd_open(2); returns a new fd or -1.
	let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
	let fd = RawFd::try_from(fd).ok().filter(|&fd| fd >= 0)?;
	// SAFETY: a non-negative return is a new fd we own.
	Some(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Wait for `child` and close its pidfd.
pub async fn reap(
	child: &mut Child,
	_pid: u32,
	target: &Mutex<SignalTarget>,
) -> io::Result<ExitStatus> {
	let status = child.wait().await;
	*target.lock() = SignalTarget::Reaped;
	status
}

const OOM_SCORE_ADJ: &CStr = c"/proc/self/oom_score_adj";

/// Runs in the forked child: only async-signal-safe calls.
pub fn confine_child(cgroup_procs: Option<RawFd>) {
	// SAFETY: plain syscalls on NUL-terminated strings and buffers of the
	// given length.
	unsafe {
		// envd makes user processes the preferred OOM victims.
		let fd = libc::open(OOM_SCORE_ADJ.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
		if fd >= 0 {
			libc::write(fd, b"100".as_ptr().cast(), 3);
			libc::close(fd);
		}
		if let Some(procs) = cgroup_procs {
			libc::write(procs, b"0".as_ptr().cast(), 1);
		}
	}
}

/// A new non-blocking, close-on-exec PTY master.
pub fn open_pty_master() -> io::Result<OwnedFd> {
	// SAFETY: posix_openpt returns a new fd or -1.
	let master = unsafe {
		libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC | libc::O_NONBLOCK)
	};
	if master < 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: master is a freshly opened fd we own.
	Ok(unsafe { OwnedFd::from_raw_fd(master) })
}

pub fn pty_slave_name(master: RawFd) -> io::Result<CString> {
	let mut name = [0u8; 128];
	// SAFETY: name is a valid buffer of the given length.
	let rc = unsafe { libc::ptsname_r(master, name.as_mut_ptr().cast(), name.len()) };
	if rc != 0 {
		return Err(io::Error::from_raw_os_error(rc));
	}
	CStr::from_bytes_until_nul(&name)
		.map(CStr::to_owned)
		.map_err(|_| io::Error::from(io::ErrorKind::InvalidData))
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::{
		super::{
			super::{
				server::{EnvdConfig, build_state},
				users::NameCache,
			},
			Event, SpawnContext,
			pb::{self, ProcessConfig, process_selector::Selector},
			spawn,
		},
		SignalTarget,
	};

	/// An exited process stays connectable for `EXIT_RETENTION`, but its pidfd
	/// must close when it is reaped. Kept until the start timeout instead, every
	/// short command held one descriptor, and a burst exhausted envd's limit
	/// ("No file descriptors available").
	#[tokio::test(flavor = "multi_thread")]
	async fn reaped_process_releases_its_pidfd() {
		let state = build_state(&EnvdConfig::default());
		// SAFETY: geteuid is always safe.
		let me = NameCache::default().user(unsafe { libc::geteuid() });
		let user = state.resolve_user(Some(&me)).unwrap();
		let req = pb::StartRequest {
			// Long enough to still be running at the first assertion.
			process: Some(ProcessConfig {
				cmd: "/bin/sleep".into(),
				args: vec!["0.2".into()],
				..Default::default()
			}),
			stdin: Some(false),
			..Default::default()
		};
		let ctx = SpawnContext { user: &user, lifetime: Some(Duration::from_secs(600)) };
		let (proc, mut events) = spawn(&state, req, &ctx).unwrap();
		assert!(matches!(*proc.target.lock(), SignalTarget::Pidfd(_)), "pidfd_open failed");
		while let Some(event) = events.recv().await {
			if matches!(event, Event::End(_)) {
				break;
			}
		}
		let selector = pb::ProcessSelector { selector: Some(Selector::Pid(proc.pid)) };
		assert!(state.processes.find_connectable(Some(&selector)).is_ok(), "retained for Connect");
		assert!(matches!(*proc.target.lock(), SignalTarget::Reaped), "pidfd still open");
	}
}
