//! macOS has no pidfd: a pid is only signalled while the child is unreaped,
//! and it is reaped under the same lock that signallers take, so a recycled
//! pid is never hit.

use std::{
	ffi::{CStr, CString},
	io,
	os::fd::{FromRawFd, OwnedFd, RawFd},
	process::ExitStatus,
};

use parking_lot::Mutex;
use tokio::{
	process::Child,
	signal::unix::{SignalKind, signal},
};

/// How `Proc::signal` reaches the process.
pub enum SignalTarget {
	/// Not yet reaped: the pid is still the child's.
	Pid,
	/// Reaped: the pid may name another process by now.
	Reaped,
}

impl SignalTarget {
	pub const fn new(_pid: u32) -> Self {
		Self::Pid
	}

	pub fn signal(&self, pid: u32, sig: libc::c_int) -> io::Result<()> {
		match self {
			Self::Reaped => Err(io::Error::from_raw_os_error(libc::ESRCH)),
			// SAFETY: plain kill(2).
			Self::Pid if unsafe { libc::kill(pid.cast_signed(), sig) } == 0 => Ok(()),
			Self::Pid => Err(io::Error::last_os_error()),
		}
	}
}

/// Whether `pid` has exited, leaving it unreaped. A pid that is no longer our
/// child also counts, so a wait for it cannot hang.
fn has_exited(pid: u32) -> bool {
	// SAFETY: an all-zero `siginfo_t` is a valid buffer for `waitid`.
	let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
	// SAFETY: `info` is writable; WNOWAIT leaves the child waitable.
	let rc = unsafe {
		libc::waitid(libc::P_PID, pid, &mut info, libc::WEXITED | libc::WNOHANG | libc::WNOWAIT)
	};
	// SAFETY: `info` is initialized (zeroed, or filled by `waitid`).
	rc != 0 || unsafe { info.si_pid() } != 0
}

/// Wait for `child` to exit, then reap it while holding `target`.
pub async fn reap(
	child: &mut Child,
	pid: u32,
	target: &Mutex<SignalTarget>,
) -> io::Result<ExitStatus> {
	// Registered before the first check, so no exit goes unnoticed.
	let mut exits = signal(SignalKind::child())?;
	while !has_exited(pid) {
		if exits.recv().await.is_none() {
			break;
		}
	}
	{
		let mut target = target.lock();
		if let Some(status) = child.try_wait()? {
			*target = SignalTarget::Reaped;
			return Ok(status);
		}
	}
	// Unreachable while `has_exited` and `try_wait` agree.
	let status = child.wait().await;
	*target.lock() = SignalTarget::Reaped;
	status
}

/// No OOM priorities or cgroups to join.
pub const fn confine_child(_cgroup_procs: Option<RawFd>) {}

/// A new non-blocking, close-on-exec PTY master.
pub fn open_pty_master() -> io::Result<OwnedFd> {
	// SAFETY: the path is NUL-terminated; open returns a new fd or -1.
	let master = unsafe {
		libc::open(
			c"/dev/ptmx".as_ptr(),
			libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC | libc::O_NONBLOCK,
		)
	};
	if master < 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: master is a freshly opened fd we own.
	Ok(unsafe { OwnedFd::from_raw_fd(master) })
}

pub fn pty_slave_name(master: RawFd) -> io::Result<CString> {
	// TIOCPTYGNAME writes at most 128 bytes (its ioctl encodes that size).
	let mut name = [0u8; 128];
	// SAFETY: `name` is a writable buffer of the size the request encodes.
	let rc =
		unsafe { libc::ioctl(master, libc::c_ulong::from(libc::TIOCPTYGNAME), name.as_mut_ptr()) };
	if rc != 0 {
		return Err(io::Error::last_os_error());
	}
	CStr::from_bytes_until_nul(&name)
		.map(CStr::to_owned)
		.map_err(|_| io::Error::from(io::ErrorKind::InvalidData))
}
