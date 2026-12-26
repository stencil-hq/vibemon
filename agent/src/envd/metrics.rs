//! `GET /metrics`: guest resource usage in envd's `Metrics` shape — CPU
//! count and usage since the previous scrape, memory (gopsutil semantics),
//! and root filesystem usage. CPU and memory come from `/proc` on Linux and
//! from Mach and sysctl on macOS.

use std::ffi::CString;

use serde::Serialize;

#[cfg_attr(target_os = "linux", path = "metrics/linux.rs")]
#[cfg_attr(target_os = "macos", path = "metrics/macos.rs")]
mod os;

pub use os::mem_total;

/// envd `Metrics` (fields we cannot observe are omitted, as envd does).
#[derive(Debug, Serialize, PartialEq)]
pub struct Metrics {
	pub ts:                   i64,
	pub cpu_count:            u32,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub cpu_possible:         Option<u32>,
	pub cpu_target:           u32,
	pub cpu_target_attempts:  u32,
	pub cpu_write_pending_ms: u64,
	pub cpu_used_pct:         f32,
	pub mem_total:            u64,
	pub mem_used:             u64,
	pub mem_cache:            u64,
	pub disk_used:            u64,
	pub disk_total:           u64,
}

/// Previous aggregate CPU sample (busy, total ticks).
#[derive(Debug, Default)]
pub struct CpuSampler {
	prev: Option<(u64, u64)>,
}

impl CpuSampler {
	/// Usage percent since the previous call (since boot on the first);
	/// `ticks` is (busy, total), `None` when unreadable.
	pub fn sample(&mut self, ticks: Option<(u64, u64)>) -> f32 {
		let Some((busy, total)) = ticks else {
			return 0.0;
		};
		let (pb, pt) = self.prev.unwrap_or((0, 0));
		self.prev = Some((busy, total));
		let dt = total.saturating_sub(pt);
		if dt == 0 {
			return 0.0;
		}
		#[allow(
			clippy::cast_precision_loss,
			reason = "jiffy counts fit f64 precision for a percentage"
		)]
		let pct = busy.saturating_sub(pb) as f64 / dt as f64 * 100.0;
		#[allow(clippy::cast_possible_truncation, reason = "percent fits f32")]
		let pct = ((pct * 100.0).round() / 100.0) as f32;
		pct
	}
}

/// (used, total) bytes of the filesystem holding `/`.
fn disk_usage() -> (u64, u64) {
	let root = CString::from(c"/");
	// SAFETY: zeroed statvfs is a valid out-parameter.
	let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
	// SAFETY: valid path and out-pointer.
	if unsafe { libc::statvfs(root.as_ptr(), &mut st) } != 0 {
		return (0, 0);
	}
	#[allow(clippy::useless_conversion, reason = "statvfs field widths differ per libc")]
	let (blocks, bfree, frsize) =
		(u64::from(st.f_blocks), u64::from(st.f_bfree), u64::from(st.f_frsize));
	((blocks - bfree) * frsize, blocks * frsize)
}

/// Collect a snapshot.
pub fn collect(cpu: &mut CpuSampler, cpu_target: (u32, u32)) -> Result<Metrics, String> {
	let ticks = os::cpu_ticks()?;
	let (mem_total, mem_used, mem_cache) = os::memory()?;
	// SAFETY: sysconf is always safe to call.
	let online = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
	let (disk_used, disk_total) = disk_usage();
	Ok(Metrics {
		ts: super::time::now_unix(),
		cpu_count: u32::try_from(online).unwrap_or(1),
		cpu_possible: os::cpu_possible(),
		cpu_target: cpu_target.0,
		cpu_target_attempts: cpu_target.1,
		cpu_write_pending_ms: 0,
		cpu_used_pct: cpu.sample(ticks),
		mem_total,
		mem_used,
		mem_cache,
		disk_used,
		disk_total,
	})
}
