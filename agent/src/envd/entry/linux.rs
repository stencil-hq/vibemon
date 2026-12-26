//! Extended attributes of a path itself, never of a symlink's target.

use std::ffi::CStr;

/// NUL-separated attribute names into `names`; the length, or negative.
pub fn list_xattr(path: &CStr, names: &mut [u8]) -> isize {
	// SAFETY: `names` is a valid buffer of the given length.
	unsafe { libc::llistxattr(path.as_ptr(), names.as_mut_ptr().cast(), names.len()) }
}

/// Value of `name` into `value`; the length, or negative.
pub fn get_xattr(path: &CStr, name: &CStr, value: &mut [u8]) -> isize {
	// SAFETY: `value` is a valid buffer of the given length.
	unsafe { libc::lgetxattr(path.as_ptr(), name.as_ptr(), value.as_mut_ptr().cast(), value.len()) }
}

pub fn remove_xattr(path: &CStr, name: &CStr) {
	// SAFETY: valid NUL-terminated strings.
	unsafe { libc::lremovexattr(path.as_ptr(), name.as_ptr()) };
}

/// 0 on success, else `errno` is set.
pub fn set_xattr(path: &CStr, name: &CStr, value: &[u8]) -> libc::c_int {
	// SAFETY: valid NUL-terminated strings and a value buffer of the given
	// length.
	unsafe { libc::lsetxattr(path.as_ptr(), name.as_ptr(), value.as_ptr().cast(), value.len(), 0) }
}
