//! `/init` effects through the system tools: `security` for the keychain and
//! `mount(8)` for volumes.

use std::{
	ffi::{CStr, CString},
	io,
	process::Command,
};

use super::VolumeSource;
use crate::os::RUN_DIR;

/// The bundle `LibreSSL` and `OpenSSL` based tools read; the keychain is the
/// system's own store.
pub const CA_BUNDLES: [&str; 1] = ["/etc/ssl/cert.pem"];

const SYSTEM_KEYCHAIN: &str = "/Library/Keychains/System.keychain";
const END_CERTIFICATE: &str = "-----END CERTIFICATE-----";

/// Whether installing a CA may take long enough to leave the async workers: the
/// keychain is changed by a tool.
pub const TRUST_STORE_IS_SLOW: bool = true;

/// Add every certificate of `pem` to the system keychain as a trusted root.
pub fn trust_ca(pem: &str) -> io::Result<()> {
	std::fs::create_dir_all(RUN_DIR)?;
	// `security` trusts the first certificate of a file only.
	for (index, part) in pem.split_inclusive(END_CERTIFICATE).enumerate() {
		if !part.ends_with(END_CERTIFICATE) {
			continue;
		}
		let file = format!("{RUN_DIR}/ca-{}-{index}.pem", std::process::id());
		std::fs::write(&file, format!("{}\n", part.trim()))?;
		let result = Command::new("/usr/bin/security")
			.args(["add-trusted-cert", "-d", "-r", "trustRoot", "-k", SYSTEM_KEYCHAIN, &file])
			.output();
		let _ = std::fs::remove_file(&file);
		let output = result?;
		if !output.status.success() {
			return Err(io::Error::other(format!(
				"security add-trusted-cert: {}: {}",
				output.status,
				String::from_utf8_lossy(&output.stderr).trim()
			)));
		}
	}
	Ok(())
}

/// A macOS guest has a fixed CPU set.
pub const fn hotplug_cpus(_target: u32) -> u32 {
	0
}

pub fn is_mounted(path: &str) -> bool {
	let (Ok(canonical), Ok(c_path)) = (std::fs::canonicalize(path), CString::new(path)) else {
		return false;
	};
	// SAFETY: zeroed statfs is a valid out-parameter.
	let mut st: libc::statfs = unsafe { std::mem::zeroed() };
	// SAFETY: valid path and out-pointer.
	if unsafe { libc::statfs(c_path.as_ptr(), &mut st) } != 0 {
		return false;
	}
	// SAFETY: the kernel NUL-terminates the mount point within its array.
	let mounted_on = unsafe { CStr::from_ptr(st.f_mntonname.as_ptr()) };
	canonical.as_os_str().as_encoded_bytes() == mounted_on.to_bytes()
}

pub fn mount(source: VolumeSource<'_>, path: &str) -> Result<(), String> {
	let (source, fstype, options) = match source {
		VolumeSource::VirtioFs(tag) => (tag, "virtiofs", None),
		VolumeSource::Nfs(target) => (target, "nfs", Some("vers=3,tcp,nolocks")),
	};
	let mut command = Command::new("/sbin/mount");
	command.args(["-t", fstype]);
	if let Some(options) = options {
		command.args(["-o", options]);
	}
	let output = command
		.args([source, path])
		.output()
		.map_err(|e| format!("run mount: {e}"))?;
	if !output.status.success() {
		return Err(format!(
			"mount {source} ({fstype}) at {path}: {}",
			String::from_utf8_lossy(&output.stderr).trim()
		));
	}
	Ok(())
}
