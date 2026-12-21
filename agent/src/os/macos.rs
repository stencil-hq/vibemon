use std::{ffi::CStr, fs::OpenOptions, io, os::fd::AsRawFd};

/// `PATH` of processes when nothing else provides one. Homebrew comes first.
pub const DEFAULT_PATH: &str = "/opt/homebrew/bin:/opt/homebrew/sbin:/usr/local/sbin:/usr/local/\
                                bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// Directory holding the `.E2B_*` identity files.
pub const RUN_DIR: &str = "/var/run/e2b";

/// Supplementary groups a macOS credential holds.
const NGROUPS_MAX: usize = 16;
/// `initgroups(ngroups, gidset, gmuid)` in xnu's `syscalls.master`.
const SYS_INITGROUPS: libc::c_int = 243;

/// Orphans go to `launchd`, which reaps them.
pub const fn adopt_orphans() {}

/// Switch this process to `uid`/`gid` with supplementary `groups`.
/// Async-signal-safe, for `pre_exec`.
///
/// A credential holds 16 groups, primary first; `initgroups(2)` also names
/// `uid` as the account whose further memberships the kernel resolves on
/// demand, which `setgroups` would switch off. libc's `initgroups(3)` does a
/// directory lookup, which is not safe between `fork` and `exec`.
pub fn set_credentials(
	uid: libc::uid_t,
	gid: libc::gid_t,
	groups: &[libc::gid_t],
) -> io::Result<()> {
	let count = groups.len().min(NGROUPS_MAX) as libc::c_int;
	// SAFETY: `groups` holds at least `count` entries, which the kernel only
	// reads; the other calls take integers.
	#[allow(deprecated, reason = "`syscall` is the only binding of initgroups(2)")]
	let failed = unsafe {
		libc::syscall(SYS_INITGROUPS, count, groups.as_ptr(), uid) != 0
			|| libc::setgid(gid) != 0
			|| libc::setuid(uid) != 0
	};
	if failed {
		Err(io::Error::last_os_error())
	} else {
		Ok(())
	}
}

/// One `getgrouplist` call into `capacity` slots: the groups, or a larger
/// capacity to retry with (macOS does not report the size needed).
pub fn group_list(
	name: &CStr,
	gid: libc::gid_t,
	capacity: usize,
) -> Result<Vec<libc::gid_t>, usize> {
	let mut groups = vec![0 as libc::c_int; capacity];
	let mut count = capacity as libc::c_int;
	// SAFETY: `groups` has `count` writable slots; `name` is NUL-terminated.
	let rc = unsafe {
		libc::getgrouplist(name.as_ptr(), gid as libc::c_int, groups.as_mut_ptr(), &mut count)
	};
	if rc < 0 {
		return Err(capacity * 2);
	}
	groups.truncate(usize::try_from(count).unwrap_or(0));
	Ok(groups
		.into_iter()
		.map(|group| group as libc::gid_t)
		.collect())
}

/// Flush every file system and the drive's own write cache.
pub fn sync_filesystems() {
	// SAFETY: `sync` has no pointer arguments.
	unsafe { libc::sync() };
	// `sync` only schedules the writes. A full fsync of any file on the data
	// volume drains the device; best effort, like `sync` itself.
	let flushed = OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open("/private/var/run/vmon-agent.flush")
		.and_then(|file| {
			// SAFETY: F_FULLFSYNC takes no argument and `file` is open.
			if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) } == 0 {
				Ok(())
			} else {
				Err(io::Error::last_os_error())
			}
		});
	if let Err(err) = flushed {
		crate::logging::emit(
			crate::logging::Level::Warn,
			"full fsync failed",
			serde_json::json!({"error": err.to_string()}),
		);
	}
}

/// `(busy, total)` CPU ticks (100 Hz) summed over all CPUs.
pub fn cpu_ticks() -> Result<(u64, u64), String> {
	// SAFETY: plain data; zero is a valid value.
	let mut load: libc::host_cpu_load_info = unsafe { std::mem::zeroed() };
	let mut count = libc::HOST_CPU_LOAD_INFO_COUNT;
	// SAFETY: `load` holds `count` integers, which the call may fill.
	#[allow(deprecated, reason = "libc's mach bindings are stable; no mach2 dependency")]
	let rc = unsafe {
		libc::host_statistics(
			libc::mach_host_self(),
			libc::HOST_CPU_LOAD_INFO,
			std::ptr::from_mut(&mut load).cast(),
			&mut count,
		)
	};
	if rc != libc::KERN_SUCCESS {
		return Err(format!("host_statistics: kern_return {rc}"));
	}
	let ticks = |state: libc::c_int| u64::from(load.cpu_ticks[state as usize]);
	let busy =
		ticks(libc::CPU_STATE_USER) + ticks(libc::CPU_STATE_SYSTEM) + ticks(libc::CPU_STATE_NICE);
	Ok((busy, busy + ticks(libc::CPU_STATE_IDLE)))
}

/// Fill `bytes` (at most 256) from the kernel CSPRNG.
pub fn fill_random(bytes: &mut [u8]) -> bool {
	// SAFETY: getentropy fills the given buffer.
	unsafe { libc::getentropy(bytes.as_mut_ptr().cast(), bytes.len()) == 0 }
}
