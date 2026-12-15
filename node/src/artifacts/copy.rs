//! Copy-on-write file cloning for rootfs images: APFS `clonefile` on macOS,
//! `FICLONE` reflinks on Linux, and a hole-preserving copy elsewhere.
//! Used for the build step cache and raw rootfs copies.
//!
//! Sandbox disks and snapshot- and `fromTemplate`-build rootfs images may
//! instead be VMM block overlays ([`vmm::disk_overlay`]): the image plus its
//! hard-linked raw base `<image>.base`. The `*_disk` helpers treat that pair
//! as one disk.

use std::{
	fs::{self, File},
	io::{self, Read, Seek, SeekFrom, Write},
	path::{Path, PathBuf},
};

pub use vmm::disk_overlay::base_path as disk_base;

/// Whether the disk image at `path` is a block overlay.
pub fn is_overlay_disk(path: &Path) -> io::Result<bool> {
	vmm::disk_overlay::is_overlay(path)
}

/// Copies the quiescent disk `src` to the new `dst`: an overlay is cloned in
/// O(written data) onto the same raw base (reflink when possible), a raw
/// image via [`clone_file`]. The copy is durable on return.
pub fn clone_disk(src: &Path, dst: &Path) -> io::Result<()> {
	if !is_overlay_disk(src)? {
		return clone_file(src, dst);
	}
	vmm::disk_overlay::clone_overlay(src, dst)?;
	let synced = File::open(dst).and_then(|file| file.sync_all());
	if synced.is_err() {
		let _ = remove_disk(dst);
	}
	synced
}

/// Copies the quiescent disk `src` to the new `dst` only when that is cheap:
/// a raw image or an overlay file must reflink (an overlay keeps sharing its
/// raw base). Returns `false`, creating nothing, otherwise.
pub fn reflink_disk(src: &Path, dst: &Path) -> io::Result<bool> {
	if !is_overlay_disk(src)? {
		return try_reflink(src, dst);
	}
	let link = link_disk_base(src, dst)?;
	let copied = try_reflink(src, dst);
	if !matches!(copied, Ok(true)) {
		let _ = fs::remove_file(&link);
	}
	copied
}

/// Creates the new disk `dst` as a durable block overlay of `parent`.
///
/// A raw `parent` becomes the base (hard-linked, O(1)); an overlay `parent`
/// is cloned onto its own raw base, so overlays never chain.
pub fn overlay_disk(parent: &Path, dst: &Path) -> io::Result<()> {
	let synced = vmm::disk_overlay::Overlay::create(parent, dst)?.sync();
	if synced.is_err() {
		let _ = remove_disk(dst);
	}
	synced
}

/// Guest-visible size of the disk `path` in bytes.
pub fn disk_size(path: &Path) -> io::Result<u64> {
	if is_overlay_disk(path)? {
		Ok(vmm::disk_overlay::Overlay::open(path, true)?.disk_size())
	} else {
		Ok(fs::metadata(path)?.len())
	}
}

/// Data of the overlay disk `path` (its written clusters) and of its raw
/// base (allocated bytes); `None` for a raw image.
pub fn overlay_usage(path: &Path) -> io::Result<Option<(u64, u64)>> {
	use std::os::unix::fs::MetadataExt;
	if !is_overlay_disk(path)? {
		return Ok(None);
	}
	let written = vmm::disk_overlay::Overlay::open(path, true)?.written_bytes();
	Ok(Some((written, fs::metadata(disk_base(path))?.blocks() * 512)))
}

/// Rewrites the overlay disk `path` in place as a raw image (with its own
/// new inode; the old base link is dropped). A raw image is left as is.
/// Returns whether it was flattened.
pub fn flatten_disk(path: &Path) -> io::Result<bool> {
	if !is_overlay_disk(path)? {
		return Ok(false);
	}
	let flat = sibling(path, ".flat");
	let _ = fs::remove_file(&flat);
	materialize_disk(path, &flat)?;
	if let Err(error) = fs::rename(&flat, path) {
		let _ = fs::remove_file(&flat);
		return Err(error);
	}
	fs::remove_file(disk_base(path))?;
	Ok(true)
}

/// Turns the raw image `path` into an empty overlay over its former self.
///
/// O(1): the raw image becomes `<path>.base` unchanged and later writes go to
/// the overlay. An overlay is left as is. Returns whether it was converted.
pub fn overlay_in_place(path: &Path) -> io::Result<bool> {
	if is_overlay_disk(path)? {
		return Ok(false);
	}
	let staged = sibling(path, ".cow");
	let _ = remove_disk(&staged);
	overlay_disk(path, &staged)?;
	if let Err(error) = move_disk(&staged, path) {
		let _ = remove_disk(&staged);
		return Err(error);
	}
	Ok(true)
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
	let mut name = path.as_os_str().to_owned();
	name.push(suffix);
	PathBuf::from(name)
}

/// Renames the disk `src` (and its overlay base, if any) to `dst`.
pub fn move_disk(src: &Path, dst: &Path) -> io::Result<()> {
	let (src_base, dst_base) = (disk_base(src), disk_base(dst));
	let has_base = fs::symlink_metadata(&src_base).is_ok();
	if has_base {
		fs::rename(&src_base, &dst_base)?;
	}
	let moved = fs::rename(src, dst);
	if moved.is_err() && has_base {
		let _ = fs::rename(&dst_base, &src_base);
	}
	moved
}

/// Deletes the disk `path` and its overlay base link; missing files are
/// fine. Returns the first other error.
pub fn remove_disk(path: &Path) -> io::Result<()> {
	let mut result = Ok(());
	for file in [path.to_owned(), disk_base(path)] {
		match fs::remove_file(&file) {
			Err(e) if e.kind() != io::ErrorKind::NotFound && result.is_ok() => result = Err(e),
			_ => {},
		}
	}
	result
}

/// Hard-links the raw base under the overlay `dest` the VMM will create from
/// `base`.
///
/// Matches `--disk-overlay-of base --rootfs dest`. The node links it because a
/// VMM that dropped privileges may not (`fs.protected_hardlinks`).
pub fn link_disk_base(base: &Path, dest: &Path) -> io::Result<PathBuf> {
	vmm::disk_overlay::link_base(base, dest)?;
	Ok(disk_base(dest))
}

/// Writes the guest-visible contents of the disk `src` as the new raw image
/// `dst` (for host tools such as `e2fsck`/`resize2fs`).
pub fn materialize_disk(src: &Path, dst: &Path) -> io::Result<()> {
	if is_overlay_disk(src)? {
		vmm::disk_overlay::materialize(src, dst)
	} else {
		clone_file(src, dst)
	}
}

/// Clones `src` to the new file `dst` (which must not exist), sharing blocks
/// when the filesystem supports it and preserving sparseness otherwise.
pub fn clone_file(src: &Path, dst: &Path) -> io::Result<()> {
	if fs::symlink_metadata(dst).is_ok() {
		return Err(io::Error::new(
			io::ErrorKind::AlreadyExists,
			format!("{} already exists", dst.display()),
		));
	}
	if reflink(src, dst)? {
		return Ok(());
	}
	let result = sparse_copy(src, dst);
	if result.is_err() {
		let _ = fs::remove_file(dst);
	}
	result
}

/// Clones `src` to `dst` only when the filesystem can share blocks; returns
/// `false` (creating nothing) otherwise. Used where a full copy is too costly.
pub fn try_reflink(src: &Path, dst: &Path) -> io::Result<bool> {
	if fs::symlink_metadata(dst).is_ok() {
		return Err(io::Error::new(
			io::ErrorKind::AlreadyExists,
			format!("{} already exists", dst.display()),
		));
	}
	reflink(src, dst)
}
#[cfg(target_os = "macos")]
fn reflink(src: &Path, dst: &Path) -> io::Result<bool> {
	use std::{ffi::CString, os::unix::ffi::OsStrExt};
	let src_c = CString::new(src.as_os_str().as_bytes())?;
	let dst_c = CString::new(dst.as_os_str().as_bytes())?;
	// SAFETY: both arguments are valid NUL-terminated paths that outlive the
	// call.
	let rc = unsafe { libc::clonefile(src_c.as_ptr(), dst_c.as_ptr(), 0) };
	if rc == 0 {
		return Ok(true);
	}
	let error = io::Error::last_os_error();
	match error.raw_os_error() {
		Some(libc::ENOTSUP | libc::EXDEV) => Ok(false),
		_ => Err(error),
	}
}

#[cfg(target_os = "linux")]
fn reflink(src: &Path, dst: &Path) -> io::Result<bool> {
	use std::os::fd::AsRawFd;
	/// `_IOW(0x94, 9, int)`.
	const FICLONE: libc::c_ulong = 0x4004_9409;
	let source = File::open(src)?;
	let dest = fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.open(dst)?;
	// SAFETY: both descriptors are open for the duration of the call; FICLONE
	// takes the source descriptor as its integer argument.
	let rc = unsafe { libc::ioctl(dest.as_raw_fd(), FICLONE as _, source.as_raw_fd()) };
	if rc == 0 {
		return Ok(true);
	}
	drop(dest);
	fs::remove_file(dst)?;
	Ok(false)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn reflink(_src: &Path, _dst: &Path) -> io::Result<bool> {
	Ok(false)
}

/// Copies the data extents of `src` (holes stay holes; cost is O(data), not
/// O(apparent size)), skipping all-zero 1 MiB blocks within them.
fn sparse_copy(src: &Path, dst: &Path) -> io::Result<()> {
	const BLOCK: usize = 1 << 20;
	let mut source = File::open(src)?;
	let len = source.metadata()?.len();
	let mut dest = fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.open(dst)?;
	let mut buf = vec![0u8; BLOCK];
	for [start, extent_len] in super::sparse::data_extents(&source, len)? {
		source.seek(SeekFrom::Start(start))?;
		let mut offset = start;
		let end = start + extent_len;
		while offset < end {
			let want = usize::try_from(end - offset).unwrap_or(BLOCK).min(BLOCK);
			source.read_exact(&mut buf[..want])?;
			if buf[..want].iter().any(|b| *b != 0) {
				dest.seek(SeekFrom::Start(offset))?;
				dest.write_all(&buf[..want])?;
			}
			offset += want as u64;
		}
	}
	dest.set_len(len)?;
	dest.sync_all()?;
	if let Ok(meta) = fs::metadata(src) {
		let _ = fs::set_permissions(dst, meta.permissions());
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn clone_preserves_content_and_length_and_refuses_existing_dest() {
		let dir = tempfile::tempdir().unwrap();
		let src = dir.path().join("src");
		let mut file = File::create(&src).unwrap();
		file.write_all(b"head").unwrap();
		file.seek(SeekFrom::Start(3 << 20)).unwrap();
		file.write_all(b"tail").unwrap();
		drop(file);
		let dst = dir.path().join("dst");
		clone_file(&src, &dst).unwrap();
		assert_eq!(fs::read(&src).unwrap(), fs::read(&dst).unwrap());
		assert_eq!(clone_file(&src, &dst).unwrap_err().kind(), io::ErrorKind::AlreadyExists);
	}

	/// Overlay disks travel with their base link: clone, move, materialize,
	/// and remove all operate on the pair, and a clone survives deleting the
	/// template base and the source.
	#[test]
	fn overlay_disk_pair_is_cloned_moved_materialized_and_removed_together() {
		let dir = tempfile::tempdir().unwrap();
		let template = dir.path().join("rootfs.ext4");
		fs::write(&template, vec![7u8; 64 << 10]).unwrap();
		let live = dir.path().join("rootfs.img");
		link_disk_base(&template, &live).unwrap();
		let mut overlay = vmm::disk_overlay::Overlay::create(&template, &live).unwrap();
		overlay.write_at(&[9u8; 4096], 8192).unwrap();
		drop(overlay);
		assert!(is_overlay_disk(&live).unwrap() && !is_overlay_disk(&template).unwrap());

		let paused = dir.path().join("paused.img");
		move_disk(&live, &paused).unwrap();
		assert!(!live.exists() && !disk_base(&live).exists() && disk_base(&paused).is_file());
		let copy = dir.path().join("build.ext4");
		clone_disk(&paused, &copy).unwrap();
		remove_disk(&paused).unwrap();
		fs::remove_file(&template).unwrap();
		assert!(!paused.exists() && !disk_base(&paused).exists());

		let flat = dir.path().join("flat.ext4");
		materialize_disk(&copy, &flat).unwrap();
		let mut expect = vec![7u8; 64 << 10];
		expect[8192..12288].fill(9);
		assert_eq!(fs::read(&flat).unwrap(), expect);
		remove_disk(&copy).unwrap();
		assert!(!disk_base(&copy).exists());
	}

	fn same_inode(a: &Path, b: &Path) -> bool {
		use std::os::unix::fs::MetadataExt;
		let (a, b) = (fs::metadata(a).unwrap(), fs::metadata(b).unwrap());
		(a.dev(), a.ino()) == (b.dev(), b.ino())
	}

	/// An overlay of an overlay lands one level over the same raw base, and
	/// both survive deleting every parent file.
	#[test]
	fn overlay_disk_stays_one_level_over_the_root_base() {
		let dir = tempfile::tempdir().unwrap();
		let root = dir.path().join("root.ext4");
		fs::write(&root, vec![1u8; 64 << 10]).unwrap();
		let child = dir.path().join("child.ext4");
		overlay_disk(&root, &child).unwrap();
		assert!(same_inode(&disk_base(&child), &root));
		assert_eq!(disk_size(&child).unwrap(), 64 << 10);
		let mut overlay = vmm::disk_overlay::Overlay::open(&child, false).unwrap();
		overlay.write_at(&[2u8; 4096], 0).unwrap();
		drop(overlay);

		let grandchild = dir.path().join("grandchild.ext4");
		overlay_disk(&child, &grandchild).unwrap();
		assert!(same_inode(&disk_base(&grandchild), &root));
		fs::remove_file(&root).unwrap();
		remove_disk(&child).unwrap();
		let flat = dir.path().join("flat");
		materialize_disk(&grandchild, &flat).unwrap();
		let mut expect = vec![1u8; 64 << 10];
		expect[..4096].fill(2);
		assert_eq!(fs::read(&flat).unwrap(), expect);
		let (overlay_bytes, base_bytes) = overlay_usage(&grandchild).unwrap().unwrap();
		assert_eq!(overlay_bytes, 4096);
		assert!(base_bytes >= 64 << 10);
		assert!(overlay_usage(&flat).unwrap().is_none());
	}

	/// In-place conversion keeps the raw bytes (and inode) as the base, and
	/// flattening turns the overlay back into a raw image of the same content.
	#[test]
	fn overlay_in_place_keeps_the_raw_image_and_flatten_undoes_it() {
		let dir = tempfile::tempdir().unwrap();
		let disk = dir.path().join("rootfs.ext4");
		fs::write(&disk, vec![3u8; 64 << 10]).unwrap();
		let other = dir.path().join("sandbox.img");
		overlay_disk(&disk, &other).unwrap();
		assert!(overlay_in_place(&disk).unwrap());
		assert!(!overlay_in_place(&disk).unwrap());
		assert!(same_inode(&disk_base(&disk), &disk_base(&other)));
		let mut overlay = vmm::disk_overlay::Overlay::open(&disk, false).unwrap();
		overlay.write_at(&[4u8; 4096], 4096).unwrap();
		drop(overlay);
		assert_eq!(fs::read(disk_base(&disk)).unwrap(), vec![3u8; 64 << 10]);
		// The sandbox overlay over the former raw image still opens.
		vmm::disk_overlay::Overlay::open(&other, true).unwrap();

		assert!(flatten_disk(&disk).unwrap());
		assert!(!flatten_disk(&disk).unwrap());
		assert!(!disk_base(&disk).exists());
		let mut expect = vec![3u8; 64 << 10];
		expect[4096..8192].fill(4);
		assert_eq!(fs::read(&disk).unwrap(), expect);
	}

	#[test]
	fn reflink_disk_keeps_an_overlay_on_its_base_or_creates_nothing() {
		let dir = tempfile::tempdir().unwrap();
		let root = dir.path().join("root.ext4");
		fs::write(&root, vec![5u8; 64 << 10]).unwrap();
		let disk = dir.path().join("disk.ext4");
		overlay_disk(&root, &disk).unwrap();
		let copy = dir.path().join("copy.ext4");
		if reflink_disk(&disk, &copy).unwrap() {
			assert!(is_overlay_disk(&copy).unwrap());
			assert!(same_inode(&disk_base(&copy), &root));
		} else {
			assert!(!copy.exists() && !disk_base(&copy).exists());
		}
	}

	#[test]
	fn sparse_copy_keeps_trailing_hole_length() {
		let dir = tempfile::tempdir().unwrap();
		let src = dir.path().join("src");
		let file = File::create(&src).unwrap();
		file.set_len(5 << 20).unwrap();
		drop(file);
		let dst = dir.path().join("dst");
		sparse_copy(&src, &dst).unwrap();
		assert_eq!(fs::metadata(&dst).unwrap().len(), 5 << 20);
		assert!(fs::read(&dst).unwrap().iter().all(|b| *b == 0));
	}
}
