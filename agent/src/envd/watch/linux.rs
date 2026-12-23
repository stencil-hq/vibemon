//! inotify backend with fsnotify's op mapping: one event per op bit, in the
//! order CREATE, RENAME, CHMOD, WRITE, REMOVE.

use std::{
	collections::HashMap,
	ffi::CString,
	io,
	os::{
		fd::{AsRawFd, FromRawFd, OwnedFd},
		unix::ffi::OsStrExt,
	},
	path::{Path, PathBuf},
};

use tokio::io::unix::AsyncFd;

use super::{super::connect::RpcError, EventType};

const WATCH_MASK: u32 = libc::IN_MOVED_TO
	| libc::IN_MOVED_FROM
	| libc::IN_CREATE
	| libc::IN_ATTRIB
	| libc::IN_MODIFY
	| libc::IN_MOVE_SELF
	| libc::IN_DELETE
	| libc::IN_DELETE_SELF;

/// Filesystem magic numbers envd treats as network mounts.
const NETWORK_FS: [i64; 5] = [
	0x6969,      // NFS
	0x517b,      // SMB
	0xff53_4d42, // CIFS
	0xfe53_4d42, // SMB2
	0x6573_5546, // FUSE (incl. virtio-fs)
];

/// fsnotify op bits of an inotify mask, in envd's emission order.
fn event_types(mask: u32) -> Vec<EventType> {
	let mut out = Vec::new();
	if mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0 {
		out.push(EventType::Create);
	}
	if mask & (libc::IN_MOVE_SELF | libc::IN_MOVED_FROM) != 0 {
		out.push(EventType::Rename);
	}
	if mask & libc::IN_ATTRIB != 0 {
		out.push(EventType::Chmod);
	}
	if mask & libc::IN_MODIFY != 0 {
		out.push(EventType::Write);
	}
	if mask & (libc::IN_DELETE | libc::IN_DELETE_SELF) != 0 {
		out.push(EventType::Remove);
	}
	out
}

/// An armed inotify instance.
pub struct Backend {
	fd:        AsyncFd<OwnedFd>,
	root:      PathBuf,
	recursive: bool,
	/// wd → directory relative to `root` ("" = root).
	dirs:      HashMap<i32, PathBuf>,
	buf:       Vec<u8>,
}

impl Backend {
	pub fn arm(root: &Path, recursive: bool) -> Result<Self, RpcError> {
		// SAFETY: inotify_init1 returns a new fd or -1.
		let raw = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
		if raw < 0 {
			return Err(RpcError::internal(format!("inotify: {}", io::Error::last_os_error())));
		}
		// SAFETY: fresh fd we own.
		let owned = unsafe { OwnedFd::from_raw_fd(raw) };
		// SAFETY: the `OwnedFd` keeps its fd open and unchanged until the
		// `AsyncFd` that owns it is dropped.
		let fd = unsafe { AsyncFd::register(owned) }
			.map_err(|e| RpcError::internal(format!("inotify: {e}")))?;
		let mut backend = Self {
			fd,
			root: root.to_owned(),
			recursive,
			dirs: HashMap::new(),
			buf: vec![0u8; 64 << 10],
		};
		backend
			.add(Path::new(""))
			.map_err(|e| RpcError::internal(format!("error watching {}: {e}", root.display())))?;
		Ok(backend)
	}

	/// Watch `rel` (and, when recursive, every directory below it).
	fn add(&mut self, rel: &Path) -> io::Result<()> {
		let abs = self.root.join(rel);
		let c = CString::new(abs.as_os_str().as_bytes())
			.map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
		// SAFETY: valid fd and NUL-terminated path.
		let wd = unsafe {
			libc::inotify_add_watch(
				self.fd.get_ref().as_raw_fd(),
				c.as_ptr(),
				WATCH_MASK | libc::IN_ONLYDIR,
			)
		};
		if wd < 0 {
			return Err(io::Error::last_os_error());
		}
		self.dirs.insert(wd, rel.to_owned());
		if self.recursive {
			let mut subdirs: Vec<_> = std::fs::read_dir(&abs)?
				.filter_map(Result::ok)
				.filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
				.map(|e| rel.join(e.file_name()))
				.collect();
			subdirs.sort();
			for sub in subdirs {
				// Directories that vanish or are unreadable are skipped.
				let _ = self.add(&sub);
			}
		}
		Ok(())
	}

	/// Wait for one read's worth of events (possibly none that matter).
	pub async fn next_changes(&mut self) -> io::Result<Vec<(PathBuf, EventType)>> {
		let n = loop {
			let mut guard = self.fd.readable().await?;
			let buf = &mut self.buf;
			match guard.try_io(|fd| {
				// SAFETY: reading into an owned buffer.
				let n = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
				if n < 0 {
					Err(io::Error::last_os_error())
				} else {
					Ok(n.cast_unsigned())
				}
			}) {
				Ok(r) => break r?,
				Err(_would_block) => {},
			}
		};
		let raw = parse_events(&self.buf[..n]);
		Ok(self.translate(raw))
	}

	fn translate(&mut self, raw: Vec<(i32, u32, Vec<u8>)>) -> Vec<(PathBuf, EventType)> {
		let mut out = Vec::new();
		for (wd, mask, name) in raw {
			if mask & libc::IN_IGNORED != 0 {
				self.dirs.remove(&wd);
				continue;
			}
			let Some(dir) = self.dirs.get(&wd).cloned() else {
				continue;
			};
			let is_self = name.is_empty();
			if is_self && !dir.as_os_str().is_empty() {
				// The parent watch already reported this subdirectory.
				continue;
			}
			let rel = if is_self {
				PathBuf::from(".")
			} else {
				dir.join(std::ffi::OsStr::from_bytes(&name))
			};
			if self.recursive
				&& mask & libc::IN_ISDIR != 0
				&& mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0
			{
				let _ = self.add(&rel);
			}
			out.extend(event_types(mask).into_iter().map(|ty| (rel.clone(), ty)));
		}
		out
	}
}

/// Split a buffer of `struct inotify_event` records into (wd, mask, name).
fn parse_events(buf: &[u8]) -> Vec<(i32, u32, Vec<u8>)> {
	const HDR: usize = 16;
	let mut out = Vec::new();
	let mut off = 0;
	while off + HDR <= buf.len() {
		let word = |i: usize| [buf[off + i], buf[off + i + 1], buf[off + i + 2], buf[off + i + 3]];
		let wd = i32::from_ne_bytes(word(0));
		let mask = u32::from_ne_bytes(word(4));
		let len = u32::from_ne_bytes(word(12)) as usize;
		let end = (off + HDR + len).min(buf.len());
		let name = &buf[off + HDR..end];
		let name = name.split(|&b| b == 0).next().unwrap_or(&[]).to_vec();
		out.push((wd, mask, name));
		off += HDR + len;
	}
	out
}

pub fn is_network_mount(path: &Path) -> bool {
	let Ok(c) = CString::new(path.as_os_str().as_bytes()) else {
		return false;
	};
	// SAFETY: zeroed statfs is a valid out-parameter.
	let mut st: libc::statfs = unsafe { std::mem::zeroed() };
	// SAFETY: valid path and out-pointer.
	if unsafe { libc::statfs(c.as_ptr(), &mut st) } != 0 {
		return false;
	}
	#[allow(
		clippy::useless_conversion,
		clippy::unnecessary_cast,
		reason = "f_type width differs per libc"
	)]
	let ty = i64::from(st.f_type as i64) & 0xffff_ffff;
	NETWORK_FS.contains(&ty)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn op_bits_split_in_envd_order() {
		assert_eq!(event_types(libc::IN_CREATE), [EventType::Create]);
		assert_eq!(event_types(libc::IN_MOVED_TO), [EventType::Create]);
		assert_eq!(event_types(libc::IN_MOVED_FROM), [EventType::Rename]);
		assert_eq!(
			event_types(libc::IN_DELETE | libc::IN_MODIFY | libc::IN_ATTRIB | libc::IN_CREATE),
			[EventType::Create, EventType::Chmod, EventType::Write, EventType::Remove]
		);
		let ignored = event_types(libc::IN_IGNORED);
		assert!(ignored.is_empty(), "unexpected IN_IGNORED events: {ignored:?}");
	}
}
