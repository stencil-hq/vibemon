//! `/init` effects through sysfs and `mount(2)`.

use std::{ffi::CString, io};

use super::VolumeSource;

/// System trust-store bundles a CA is appended to (those that exist).
pub const CA_BUNDLES: [&str; 4] = [
	"/etc/ssl/certs/ca-certificates.crt",
	"/etc/pki/tls/certs/ca-bundle.crt",
	"/etc/ssl/cert.pem",
	"/etc/ssl/ca-bundle.pem",
];

/// Whether installing a CA may take long enough to leave the async workers.
pub const TRUST_STORE_IS_SLOW: bool = false;

/// The bundle files are the whole trust store.
#[allow(clippy::unnecessary_wraps, reason = "same signature as the macOS keychain")]
pub const fn trust_ca(_pem: &str) -> io::Result<()> {
	Ok(())
}

/// Bring CPUs `0..target` online and the rest offline (best effort);
/// returns the number of sysfs writes attempted.
pub fn hotplug_cpus(target: u32) -> u32 {
	let mut attempts = 0;
	let Ok(entries) = std::fs::read_dir("/sys/devices/system/cpu") else {
		return 0;
	};
	for e in entries.filter_map(Result::ok) {
		let name = e.file_name();
		let Some(n) = name
			.to_str()
			.and_then(|s| s.strip_prefix("cpu"))
			.and_then(|s| s.parse::<u32>().ok())
		else {
			continue;
		};
		let online = e.path().join("online");
		if n == 0 || !online.exists() {
			continue;
		}
		let want = if n < target { "1" } else { "0" };
		if std::fs::read_to_string(&online).is_ok_and(|v| v.trim() == want) {
			continue;
		}
		attempts += 1;
		let _ = std::fs::write(&online, want);
	}
	attempts
}

pub fn is_mounted(path: &str) -> bool {
	std::fs::read_to_string("/proc/self/mountinfo")
		.is_ok_and(|m| m.lines().any(|l| l.split_whitespace().nth(4) == Some(path)))
}

pub fn mount(source: VolumeSource<'_>, path: &str) -> Result<(), String> {
	let (source, fstype, data) = match source {
		VolumeSource::VirtioFs(tag) => (tag.to_owned(), "virtiofs", String::new()),
		VolumeSource::Nfs(target) => {
			let host = target.split_once(':').map_or(target, |(h, _)| h);
			(
				target.to_owned(),
				"nfs",
				format!("vers=3,proto=tcp,nolock,mountproto=tcp,addr={host},mountaddr={host}"),
			)
		},
	};
	let c = |s: &str| CString::new(s).map_err(|_| format!("invalid mount argument: {s:?}"));
	let (src, dst, ty, dat) = (c(&source)?, c(path)?, c(fstype)?, c(&data)?);
	// SAFETY: all arguments are valid NUL-terminated strings.
	let rc = unsafe { libc::mount(src.as_ptr(), dst.as_ptr(), ty.as_ptr(), 0, dat.as_ptr().cast()) };
	if rc != 0 {
		return Err(format!("mount {source} ({fstype}) at {path}: {}", io::Error::last_os_error()));
	}
	Ok(())
}
