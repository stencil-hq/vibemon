use std::{ffi::CStr, io};

/// `PATH` of processes when nothing else provides one.
pub const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// Directory holding the `.E2B_*` identity files.
pub const RUN_DIR: &str = "/run/e2b";

/// Become the reaper of orphaned descendants and reap them in the background.
pub fn adopt_orphans() {
	// SAFETY: prctl(PR_SET_CHILD_SUBREAPER) only changes this process's flag.
	unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
	std::thread::spawn(|| {
		loop {
			std::thread::sleep(std::time::Duration::from_millis(200));
			crate::reaper::reap_untracked();
		}
	});
}

/// Nothing to mark: descriptors arrive close-on-exec.
pub const fn close_inherited_on_exec() {}

/// Switch this process to `uid`/`gid` with supplementary `groups`.
/// Async-signal-safe, for `pre_exec`.
pub fn set_credentials(
	uid: libc::uid_t,
	gid: libc::gid_t,
	groups: &[libc::gid_t],
) -> io::Result<()> {
	// SAFETY: `groups` is a live slice of the given length; the other calls
	// take integers.
	let failed = unsafe {
		libc::setgroups(groups.len(), groups.as_ptr()) != 0
			|| libc::setgid(gid) != 0
			|| libc::setuid(uid) != 0
	};
	if failed {
		Err(io::Error::last_os_error())
	} else {
		Ok(())
	}
}

/// One `getgrouplist` call into `capacity` slots: the groups, or how many
/// slots they need.
pub fn group_list(
	name: &CStr,
	gid: libc::gid_t,
	capacity: usize,
) -> Result<Vec<libc::gid_t>, usize> {
	let mut groups = vec![0 as libc::gid_t; capacity];
	let mut count = capacity as libc::c_int;
	// SAFETY: `groups` has `count` writable slots; `name` is NUL-terminated.
	let rc = unsafe { libc::getgrouplist(name.as_ptr(), gid, groups.as_mut_ptr(), &mut count) };
	let count = usize::try_from(count).unwrap_or(0);
	if rc < 0 {
		return Err(count);
	}
	groups.truncate(count);
	Ok(groups)
}

/// Flush every file system.
pub fn sync_filesystems() {
	// SAFETY: `sync` has no pointer arguments.
	unsafe { libc::sync() };
}

/// Fill `bytes` (at most 256) from the kernel CSPRNG.
pub fn fill_random(bytes: &mut [u8]) -> bool {
	// SAFETY: getrandom fills the given buffer.
	let n = unsafe { libc::getrandom(bytes.as_mut_ptr().cast(), bytes.len(), 0) };
	usize::try_from(n) == Ok(bytes.len())
}
