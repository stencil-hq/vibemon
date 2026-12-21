//! CPU and memory from `/proc`, possible CPUs from sysfs.

/// (busy, total) jiffies; `None` when `/proc/stat` has no aggregate line.
pub fn cpu_ticks() -> Result<Option<(u64, u64)>, String> {
	let stat = std::fs::read_to_string("/proc/stat").map_err(|e| format!("read /proc/stat: {e}"))?;
	Ok(parse_cpu_line(&stat))
}

/// (total, used, cached) bytes.
pub fn memory() -> Result<(u64, u64, u64), String> {
	let meminfo =
		std::fs::read_to_string("/proc/meminfo").map_err(|e| format!("read /proc/meminfo: {e}"))?;
	parse_meminfo(&meminfo).ok_or_else(|| "unparsable /proc/meminfo".to_owned())
}

pub fn mem_total() -> Option<u64> {
	memory().ok().map(|(total, ..)| total)
}

pub fn cpu_possible() -> Option<u32> {
	std::fs::read_to_string("/sys/devices/system/cpu/possible")
		.ok()
		.and_then(|s| possible_cpus(&s))
}

/// (busy, total) jiffies from the aggregate `cpu` line; idle = idle + iowait,
/// guest time is already part of user/nice.
fn parse_cpu_line(proc_stat: &str) -> Option<(u64, u64)> {
	let line = proc_stat.lines().find(|l| l.starts_with("cpu "))?;
	let v: Vec<u64> = line
		.split_whitespace()
		.skip(1)
		.filter_map(|x| x.parse().ok())
		.collect();
	if v.len() < 4 {
		return None;
	}
	let total: u64 = v.iter().take(8).sum();
	let idle = v[3] + v.get(4).copied().unwrap_or(0);
	Some((total - idle, total))
}

/// (total, used, cached) bytes; used = total − free − buffers − cached
/// (gopsutil), cached includes reclaimable slab.
fn parse_meminfo(meminfo: &str) -> Option<(u64, u64, u64)> {
	let get = |key: &str| -> Option<u64> {
		meminfo
			.lines()
			.find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))
			.and_then(|rest| rest.split_whitespace().next()?.parse::<u64>().ok())
			.map(|kb| kb * 1024)
	};
	let total = get("MemTotal")?;
	let free = get("MemFree").unwrap_or(0);
	let buffers = get("Buffers").unwrap_or(0);
	let cached = get("Cached").unwrap_or(0) + get("SReclaimable").unwrap_or(0);
	let used = total.saturating_sub(free + buffers + cached);
	Some((total, used, cached))
}

fn possible_cpus(spec: &str) -> Option<u32> {
	let mut n = 0;
	for part in spec.trim().split(',').filter(|p| !p.is_empty()) {
		let (a, b) = part.split_once('-').unwrap_or((part, part));
		n += b.trim().parse::<u32>().ok()? - a.trim().parse::<u32>().ok()? + 1;
	}
	Some(n)
}

#[cfg(test)]
mod tests {
	use super::{super::CpuSampler, *};

	#[test]
	fn cpu_usage_is_delta_since_previous_sample() {
		let mut s = CpuSampler::default();
		let mut sample = |stat| s.sample(parse_cpu_line(stat));
		// busy = 100+0+100 = 200 (+0 irq...), idle = 700+100 = 800, total 1000.
		let a = "cpu  100 0 100 700 100 0 0 0 0 0\ncpu0 1 2 3 4\n";
		assert!((sample(a) - 20.0).abs() < f32::EPSILON);
		// +50 busy, +50 idle → 50%.
		let b = "cpu  150 0 100 750 100 0 0 0 0 0\n";
		assert!((sample(b) - 50.0).abs() < f32::EPSILON);
		// No progress → 0, never NaN.
		assert!(sample(b).abs() < f32::EPSILON);
	}

	#[test]
	fn meminfo_used_excludes_cache_and_buffers() {
		let m = "MemTotal: 1000 kB\nMemFree: 200 kB\nBuffers: 100 kB\nCached: 300 kB\nSReclaimable: \
		         50 kB\n";
		assert_eq!(parse_meminfo(m), Some((1_024_000, 358_400, 358_400)));
		assert_eq!(parse_meminfo("MemFree: 1 kB\n"), None);
	}

	#[test]
	fn possible_cpu_ranges() {
		assert_eq!(possible_cpus("0-7\n"), Some(8));
		assert_eq!(possible_cpus("0,2-3"), Some(3));
		assert_eq!(possible_cpus("x"), None);
	}
}
