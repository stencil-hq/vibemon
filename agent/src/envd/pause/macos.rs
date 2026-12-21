use std::io;

/// Flush every file system. APFS cannot be frozen, so writes made afterwards
/// are not held back.
#[allow(clippy::unnecessary_wraps, reason = "same signature as the Linux freeze")]
pub fn fs_freeze() -> io::Result<()> {
	crate::os::sync_filesystems();
	Ok(())
}

/// Nothing is ever frozen.
#[allow(clippy::unnecessary_wraps, reason = "same signature as the Linux thaw")]
pub const fn fs_thaw() -> io::Result<()> {
	Ok(())
}

pub fn collapse() -> io::Result<()> {
	Err(io::Error::new(
		io::ErrorKind::Unsupported,
		"memory collapse is not supported on macOS guests",
	))
}
