//! CPU ticks and VM statistics from Mach, memory size from sysctl.

use std::sync::LazyLock;

/// The host port. Every `mach_host_self` adds a reference to the send right
/// that nothing releases, so the process asks for it once.
#[allow(deprecated, reason = "libc's mach bindings are stable; no mach2 dependency")]
static HOST: LazyLock<libc::mach_port_t> = LazyLock::new(|| {
	// SAFETY: mach_host_self has no preconditions.
	unsafe { libc::mach_host_self() }
});

/// (busy, total) ticks (100 Hz) summed over all CPUs.
pub fn cpu_ticks() -> Result<Option<(u64, u64)>, String> {
	// SAFETY: plain data; zero is a valid value.
	let mut load: libc::host_cpu_load_info = unsafe { std::mem::zeroed() };
	let mut count = libc::HOST_CPU_LOAD_INFO_COUNT;
	// SAFETY: `load` holds `count` integers, which the call may fill.
	let rc = unsafe {
		libc::host_statistics(
			*HOST,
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
	Ok(Some((busy, busy + ticks(libc::CPU_STATE_IDLE))))
}

/// (total, used, cached) bytes; used = wired + compressor + anonymous pages
/// that cannot be purged, so file cache does not count, as on Linux; cached =
/// file-backed pages.
pub fn memory() -> Result<(u64, u64, u64), String> {
	let total = mem_total().ok_or("sysctl hw.memsize failed")?;
	// SAFETY: plain data; zero is a valid value.
	let mut vm: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
	let mut count = libc::HOST_VM_INFO64_COUNT;
	// SAFETY: `vm` holds `count` integers, which the call may fill.
	let rc = unsafe {
		libc::host_statistics64(
			*HOST,
			libc::HOST_VM_INFO64,
			std::ptr::from_mut(&mut vm).cast(),
			&mut count,
		)
	};
	if rc != libc::KERN_SUCCESS {
		return Err(format!("host_statistics64: kern_return {rc}"));
	}
	// SAFETY: sysconf is always safe to call.
	let page = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap_or(16 << 10);
	let used = (u64::from(vm.wire_count)
		+ u64::from(vm.compressor_page_count)
		+ u64::from(vm.internal_page_count))
	.saturating_sub(u64::from(vm.purgeable_count))
		* page;
	let cached = u64::from(vm.external_page_count) * page;
	Ok((total, used, cached))
}

pub fn mem_total() -> Option<u64> {
	let mut total = 0u64;
	let mut len = size_of::<u64>();
	// SAFETY: `total` is writable for `len` bytes; nothing is written back.
	let rc = unsafe {
		libc::sysctlbyname(
			c"hw.memsize".as_ptr(),
			std::ptr::from_mut(&mut total).cast(),
			&mut len,
			std::ptr::null_mut(),
			0,
		)
	};
	(rc == 0).then_some(total)
}

/// A macOS guest has a fixed CPU set.
pub const fn cpu_possible() -> Option<u32> {
	None
}
