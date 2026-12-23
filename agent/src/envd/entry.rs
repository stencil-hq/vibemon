//! `filesystem.EntryInfo` construction from `lstat`: type (following
//! symlinks), Go-style permission string, owner/group names, mtime, symlink
//! target, and `user.e2b.*` xattr metadata. Used by Stat/ListDir/MakeDir/Move,
//! watch events, and `/files/compose`.

use std::{
	collections::HashMap,
	ffi::CString,
	fs::Metadata,
	io,
	os::unix::{ffi::OsStrExt, fs::MetadataExt},
	path::Path,
};

use super::{pb::filesystem as pb, users::NameCache};

#[cfg_attr(target_os = "linux", path = "entry/linux.rs")]
#[cfg_attr(target_os = "macos", path = "entry/macos.rs")]
mod os;

/// `st_mode` bits as `u32` (`mode_t` is 16 bits wide on macOS).
#[allow(clippy::unnecessary_cast, reason = "mode_t is u16 on macOS")]
mod mode {
	pub const FMT: u32 = libc::S_IFMT as u32;
	pub const DIR: u32 = libc::S_IFDIR as u32;
	pub const LNK: u32 = libc::S_IFLNK as u32;
	pub const BLK: u32 = libc::S_IFBLK as u32;
	pub const CHR: u32 = libc::S_IFCHR as u32;
	pub const FIFO: u32 = libc::S_IFIFO as u32;
	pub const SOCK: u32 = libc::S_IFSOCK as u32;
	pub const SUID: u32 = libc::S_ISUID as u32;
	pub const SGID: u32 = libc::S_ISGID as u32;
	pub const VTX: u32 = libc::S_ISVTX as u32;
}

/// xattr namespace for envd file metadata (the prefix is stripped in APIs).
pub const XATTR_PREFIX: &str = "user.e2b.";

/// Build the entry for `path` (not following a final symlink for identity).
pub fn entry_info(path: &Path, names: &mut NameCache) -> io::Result<pb::EntryInfo> {
	let meta = std::fs::symlink_metadata(path)?;
	Ok(entry_from_meta(path, &meta, names))
}

/// Build the entry from already-fetched `lstat` metadata.
pub fn entry_from_meta(path: &Path, meta: &Metadata, names: &mut NameCache) -> pb::EntryInfo {
	let is_symlink = meta.file_type().is_symlink();
	// Upstream semantics: a symlink reports its target's type and permission
	// bits; a dangling one is FILE_TYPE_UNSPECIFIED with mode 0.
	let (file_type, mode, symlink_target) = if is_symlink {
		let target = std::fs::canonicalize(path)
			.ok()
			.or_else(|| std::fs::read_link(path).ok());
		let (ty, mode) = std::fs::metadata(path)
			.map_or((pb::FileType::Unspecified, 0), |m| (type_of(&m), m.mode() & 0o777));
		(ty, mode, target.map(|t| t.to_string_lossy().into_owned()))
	} else {
		(type_of(meta), meta.mode() & 0o777, None)
	};
	let name = path
		.file_name()
		.map_or_else(|| path.to_string_lossy().into_owned(), |n| n.to_string_lossy().into_owned());
	pb::EntryInfo {
		name,
		r#type: file_type as i32,
		path: path.to_string_lossy().into_owned(),
		size: meta.size().cast_signed(),
		mode,
		permissions: go_mode_string(meta.mode()),
		owner: names.user(meta.uid()),
		group: names.group(meta.gid()),
		modified_time: Some(pbjson_types::Timestamp {
			seconds: meta.mtime(),
			nanos:   i32::try_from(meta.mtime_nsec()).unwrap_or(0),
		}),
		symlink_target,
		metadata: read_metadata(path),
		// Released envd (≤ 0.9.0, and the 0.6.6 we advertise) never sets this
		// flag; SDKs map it to FILE_TYPE_SYMLINK, which would turn a symlink to a
		// file into `symlink` instead of upstream's `file`.
		is_symlink: false,
	}
}

fn type_of(meta: &Metadata) -> pb::FileType {
	let ft = meta.file_type();
	if ft.is_dir() {
		pb::FileType::Directory
	} else if ft.is_file() {
		pb::FileType::File
	} else if ft.is_symlink() {
		pb::FileType::Symlink
	} else {
		// Devices, fifos, sockets: upstream reports an unknown type.
		pb::FileType::Unspecified
	}
}

/// Go `fs.FileMode.String()` for a Unix `st_mode`, e.g. `drwxr-xr-x`,
/// `Lrwxrwxrwx`, `urwxr-xr-x`, `Dcrw-rw-rw-`.
pub fn go_mode_string(mode: u32) -> String {
	let fmt = mode & mode::FMT;
	let mut out = String::with_capacity(12);
	// Order of Go's "dalTLDpSugct?" type/flag letters.
	if fmt == mode::DIR {
		out.push('d');
	}
	if fmt == mode::LNK {
		out.push('L');
	}
	if fmt == mode::BLK || fmt == mode::CHR {
		out.push('D');
	}
	if fmt == mode::FIFO {
		out.push('p');
	}
	if fmt == mode::SOCK {
		out.push('S');
	}
	if mode & mode::SUID != 0 {
		out.push('u');
	}
	if mode & mode::SGID != 0 {
		out.push('g');
	}
	if fmt == mode::CHR {
		out.push('c');
	}
	if mode & mode::VTX != 0 {
		out.push('t');
	}
	if out.is_empty() {
		out.push('-');
	}
	for (i, c) in "rwxrwxrwx".chars().enumerate() {
		out.push(if mode & (1 << (8 - i)) != 0 { c } else { '-' });
	}
	out
}

fn c_path(path: &Path) -> Option<CString> {
	CString::new(path.as_os_str().as_bytes()).ok()
}

/// `user.e2b.*` xattrs of `path` (prefix stripped); empty when unsupported.
pub fn read_metadata(path: &Path) -> HashMap<String, String> {
	let mut out = HashMap::new();
	let Some(cpath) = c_path(path) else {
		return out;
	};
	let mut names = vec![0u8; 4096];
	let Ok(len) = usize::try_from(os::list_xattr(&cpath, &mut names)) else {
		return out;
	};
	for raw in names[..len].split(|&b| b == 0).filter(|n| !n.is_empty()) {
		let Ok(name) = std::str::from_utf8(raw) else {
			continue;
		};
		let Some(key) = name.strip_prefix(XATTR_PREFIX) else {
			continue;
		};
		let Ok(cname) = CString::new(raw) else {
			continue;
		};
		let mut value = vec![0u8; 4096];
		if let Ok(n) = usize::try_from(os::get_xattr(&cpath, &cname, &mut value)) {
			out.insert(key.to_owned(), String::from_utf8_lossy(&value[..n]).into_owned());
		}
	}
	out
}

/// Replace the `user.e2b.*` xattrs of `path` with `metadata`. Filesystems
/// without user xattrs (`ENOTSUP`) are tolerated, as in envd.
pub fn write_metadata(path: &Path, metadata: &[(String, String)]) -> io::Result<()> {
	let Some(cpath) = c_path(path) else {
		return Err(io::Error::from(io::ErrorKind::InvalidInput));
	};
	for key in read_metadata(path).keys() {
		if let Ok(cname) = CString::new(format!("{XATTR_PREFIX}{key}")) {
			os::remove_xattr(&cpath, &cname);
		}
	}
	for (key, value) in metadata {
		let Ok(cname) = CString::new(format!("{XATTR_PREFIX}{key}")) else {
			continue;
		};
		if os::set_xattr(&cpath, &cname, value.as_bytes()) != 0 {
			let err = io::Error::last_os_error();
			if err.raw_os_error() == Some(libc::ENOTSUP) {
				return Ok(());
			}
			return Err(err);
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn go_mode_strings() {
		// POSIX file type bits, the same on every system.
		let (reg, dir, lnk, chr, fifo) = (0o100_000, mode::DIR, mode::LNK, mode::CHR, mode::FIFO);
		assert_eq!(go_mode_string(reg | 0o644), "-rw-r--r--");
		assert_eq!(go_mode_string(dir | 0o755), "drwxr-xr-x");
		assert_eq!(go_mode_string(lnk | 0o777), "Lrwxrwxrwx");
		assert_eq!(go_mode_string(reg | mode::SUID | 0o755), "urwxr-xr-x");
		assert_eq!(go_mode_string(chr | 0o666), "Dcrw-rw-rw-");
		assert_eq!(go_mode_string(dir | mode::VTX | 0o777), "dtrwxrwxrwx");
		assert_eq!(go_mode_string(fifo | 0o600), "prw-------");
	}

	#[test]
	fn entry_for_symlink_describes_target_type_like_released_envd() {
		let dir = std::env::temp_dir().join(format!("envd-entry-{}", std::process::id()));
		std::fs::create_dir_all(dir.join("real")).unwrap();
		// macOS temporary directories sit behind a symlink.
		let dir = dir.canonicalize().unwrap();
		let link = dir.join("link");
		let _ = std::fs::remove_file(&link);
		std::os::unix::fs::symlink(dir.join("real"), &link).unwrap();
		let mut names = NameCache::default();
		let e = entry_info(&link, &mut names).unwrap();
		assert!(!e.is_symlink);
		assert_eq!(e.r#type, pb::FileType::Directory as i32);
		assert_eq!(e.symlink_target.as_deref(), Some(dir.join("real").to_str().unwrap()));
		assert!(e.permissions.starts_with('L'));
		assert_eq!(e.name, "link");
		let dangling = dir.join("dangling");
		let _ = std::fs::remove_file(&dangling);
		std::os::unix::fs::symlink(dir.join("missing"), &dangling).unwrap();
		let e = entry_info(&dangling, &mut names).unwrap();
		assert_eq!((e.r#type, e.mode), (pb::FileType::Unspecified as i32, 0));
		assert!(!e.is_symlink);
		// A FIFO is neither a file nor a directory.
		let fifo = dir.join("fifo");
		let c = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
		// SAFETY: valid NUL-terminated path.
		assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
		let e = entry_info(&fifo, &mut names).unwrap();
		assert_eq!((e.r#type, e.mode), (pb::FileType::Unspecified as i32, 0o600));
		assert_eq!(e.permissions, "prw-------");
		std::fs::remove_dir_all(&dir).unwrap();
	}
}
