//! Event mapping for `FSEvents`, which names paths that changed but not how:
//! its per-path flags accumulate over a file's life, and one notification can
//! cover several changes. A snapshot of the watched tree, compared with what
//! is on disk now, yields the events inotify would have reported; the flags
//! only settle what a comparison cannot (a rename, or a file that came and
//! went in between).

use std::{
	collections::{BTreeMap, HashMap},
	io,
	os::unix::fs::MetadataExt,
	path::{Path, PathBuf},
};

use super::EventType;

// `kFSEventStreamEventFlagItem*` from `FSEvents.h`.
pub const ITEM_CREATED: u32 = 0x0100;
pub const ITEM_REMOVED: u32 = 0x0200;
pub const ITEM_RENAMED: u32 = 0x0800;
pub const ITEM_MODIFIED: u32 = 0x1000;

/// What `lstat` said about one path.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Item {
	/// Device and inode: a different pair is a different file.
	id:      (u64, u64),
	is_dir:  bool,
	is_file: bool,
	/// Mode, owner, group.
	perms:   (u32, u32, u32),
	size:    u64,
	mtime:   (i64, i64),
	ctime:   (i64, i64),
}

impl Item {
	fn read(path: &Path) -> io::Result<Self> {
		let meta = std::fs::symlink_metadata(path)?;
		Ok(Self {
			id:      (meta.dev(), meta.ino()),
			is_dir:  meta.is_dir(),
			is_file: meta.is_file(),
			perms:   (meta.mode(), meta.uid(), meta.gid()),
			size:    meta.size(),
			mtime:   (meta.mtime(), meta.mtime_nsec()),
			ctime:   (meta.ctime(), meta.ctime_nsec()),
		})
	}
}

pub type Events = Vec<(PathBuf, EventType)>;

/// The watched directory as last reported, keyed by path relative to it (""
/// is the directory itself).
pub struct Snapshot {
	root:      PathBuf,
	recursive: bool,
	items:     BTreeMap<PathBuf, Item>,
}

impl Snapshot {
	/// Record `root`, which must be canonical.
	pub fn take(root: &Path, recursive: bool) -> io::Result<Self> {
		let mut snapshot = Self { root: root.to_owned(), recursive, items: BTreeMap::new() };
		snapshot.items.insert(PathBuf::new(), Item::read(root)?);
		scan(root, Path::new(""), recursive, &mut snapshot.items);
		Ok(snapshot)
	}

	/// Events for `changes`: relative paths with their `FSEvents` flags, in
	/// the order they were reported.
	pub fn apply(&mut self, changes: &[(PathBuf, u32)]) -> Events {
		let mut index = HashMap::new();
		let mut merged: Vec<(&Path, u32)> = Vec::with_capacity(changes.len());
		for (rel, flags) in changes {
			let at = *index.entry(rel.as_path()).or_insert_with(|| {
				merged.push((rel, 0));
				merged.len() - 1
			});
			merged[at].1 |= flags;
		}
		let mut out = Vec::new();
		for (rel, flags) in merged {
			self.change(rel, flags, &mut out);
		}
		out
	}

	/// Compare everything, after notifications were lost.
	pub fn rescan(&mut self) -> Events {
		let mut current = BTreeMap::new();
		if let Ok(root) = Item::read(&self.root) {
			current.insert(PathBuf::new(), root);
			scan(&self.root, Path::new(""), self.recursive, &mut current);
		}
		let mut differing: Vec<PathBuf> = self
			.items
			.iter()
			.filter(|(rel, item)| current.get(*rel) != Some(item))
			.map(|(rel, _)| rel.clone())
			.chain(
				current
					.keys()
					.filter(|rel| !self.items.contains_key(*rel))
					.cloned(),
			)
			.collect();
		differing.sort();
		let changes: Vec<_> = differing
			.into_iter()
			.map(|rel| (rel, ITEM_MODIFIED))
			.collect();
		self.apply(&changes)
	}

	fn change(&mut self, rel: &Path, flags: u32, out: &mut Events) {
		// Once the watched directory is gone, so is the watch.
		if !self.items.contains_key(Path::new("")) {
			return;
		}
		if !self.recursive && rel.components().nth(1).is_some() {
			return;
		}
		let is_root = rel.as_os_str().is_empty();
		let name = if is_root { Path::new(".") } else { rel };
		let mut emit = |ty| out.push((name.to_owned(), ty));
		let gone = if flags & ITEM_REMOVED == 0 && flags & ITEM_RENAMED != 0 {
			EventType::Rename
		} else {
			EventType::Remove
		};
		let now = if is_root {
			Item::read(&self.root)
		} else {
			Item::read(&self.root.join(rel))
		};
		match (self.items.get(rel).copied(), now.ok()) {
			(Some(old), Some(new)) if old.id == new.id && old.is_dir == new.is_dir => {
				let content = new.is_file
					&& (new.size != old.size || (new.mtime != old.mtime && flags & ITEM_MODIFIED != 0));
				// A directory's times also move when its entries change.
				let attributes = new.perms != old.perms
					|| (!content && new.ctime != old.ctime && (!new.is_dir || new.mtime == old.mtime));
				if attributes {
					emit(EventType::Chmod);
				}
				if content {
					emit(EventType::Write);
				}
				self.items.insert(rel.to_owned(), new);
			},
			(old, Some(new)) => {
				if let Some(old) = old {
					// Replaced under the same name.
					if old.is_dir {
						self.forget(rel);
					}
					if flags & ITEM_RENAMED == 0 && flags & ITEM_REMOVED != 0 {
						emit(EventType::Remove);
					}
				}
				emit(EventType::Create);
				let moved_in = flags & ITEM_RENAMED != 0;
				if new.is_file && new.size > 0 && !moved_in {
					emit(EventType::Write);
				}
				self.items.insert(rel.to_owned(), new);
				// A directory moved in brings contents that nothing else reports;
				// entries of a new one are reported one by one.
				if new.is_dir && self.recursive && moved_in {
					scan(&self.root, rel, true, &mut self.items);
				}
			},
			(Some(_), None) => {
				emit(gone);
				self.forget(rel);
			},
			// Came and went between two looks.
			(None, None) => {
				if flags & ITEM_CREATED != 0 && flags & (ITEM_REMOVED | ITEM_RENAMED) != 0 {
					emit(EventType::Create);
					if flags & ITEM_MODIFIED != 0 {
						emit(EventType::Write);
					}
					emit(gone);
				}
			},
		}
	}

	/// Drop `rel` and everything below it.
	fn forget(&mut self, rel: &Path) {
		if rel.as_os_str().is_empty() {
			self.items.clear();
			return;
		}
		let below: Vec<PathBuf> = self
			.items
			.range(rel.to_owned()..)
			.take_while(|(path, _)| path.starts_with(rel))
			.map(|(path, _)| path.clone())
			.collect();
		for path in below {
			self.items.remove(&path);
		}
	}
}

/// Record the entries of `root/rel`, skipping what vanishes or is unreadable.
fn scan(root: &Path, rel: &Path, recursive: bool, items: &mut BTreeMap<PathBuf, Item>) {
	let Ok(entries) = std::fs::read_dir(root.join(rel)) else {
		return;
	};
	for entry in entries.filter_map(Result::ok) {
		let child = rel.join(entry.file_name());
		let Ok(item) = Item::read(&root.join(&child)) else {
			continue;
		};
		if item.is_dir && recursive {
			scan(root, &child, true, items);
		}
		items.insert(child, item);
	}
}

#[cfg(test)]
mod tests {
	use std::{fs, os::unix::fs::PermissionsExt};

	use super::{EventType::*, *};

	struct Tree(PathBuf);

	impl Tree {
		fn new(name: &str) -> Self {
			let path =
				std::env::temp_dir().join(format!("envd-snapshot-{name}-{}", std::process::id()));
			let _ = fs::remove_dir_all(&path);
			fs::create_dir_all(&path).unwrap();
			Self(path)
		}

		fn path(&self, rel: &str) -> PathBuf {
			self.0.join(rel)
		}
	}

	impl Drop for Tree {
		fn drop(&mut self) {
			let _ = fs::remove_dir_all(&self.0);
		}
	}

	fn apply(snapshot: &mut Snapshot, changes: &[(&str, u32)]) -> Vec<(String, EventType)> {
		let changes: Vec<_> = changes
			.iter()
			.map(|(rel, flags)| (PathBuf::from(rel), *flags))
			.collect();
		named(snapshot.apply(&changes))
	}

	fn named(events: Events) -> Vec<(String, EventType)> {
		events
			.into_iter()
			.map(|(rel, ty)| (rel.to_string_lossy().into_owned(), ty))
			.collect()
	}

	fn expect(events: &[(&str, EventType)]) -> Vec<(String, EventType)> {
		events
			.iter()
			.map(|(rel, ty)| ((*rel).to_owned(), *ty))
			.collect()
	}

	#[test]
	fn lifecycle_maps_to_inotify_events_despite_accumulated_flags() {
		let tree = Tree::new("life");
		let mut snapshot = Snapshot::take(&tree.0, false).unwrap();
		fs::write(tree.path("a"), "x").unwrap();
		let mut flags = ITEM_CREATED | ITEM_MODIFIED;
		assert_eq!(apply(&mut snapshot, &[("a", flags)]), expect(&[("a", Create), ("a", Write)]));
		// The same flags again, with nothing changed, are no news.
		assert_eq!(apply(&mut snapshot, &[("a", flags)]), expect(&[]));
		fs::write(tree.path("a"), "xy").unwrap();
		assert_eq!(apply(&mut snapshot, &[("a", flags)]), expect(&[("a", Write)]));
		fs::set_permissions(tree.path("a"), fs::Permissions::from_mode(0o700)).unwrap();
		assert_eq!(apply(&mut snapshot, &[("a", flags)]), expect(&[("a", Chmod)]));
		fs::rename(tree.path("a"), tree.path("b")).unwrap();
		flags |= ITEM_RENAMED;
		assert_eq!(
			apply(&mut snapshot, &[("a", flags), ("b", flags)]),
			expect(&[("a", Rename), ("b", Create)])
		);
		fs::remove_file(tree.path("b")).unwrap();
		assert_eq!(apply(&mut snapshot, &[("b", flags | ITEM_REMOVED)]), expect(&[("b", Remove)]));
	}

	#[test]
	fn changes_that_cancel_out_between_looks_are_still_reported() {
		let tree = Tree::new("brief");
		fs::write(tree.path("target"), "old").unwrap();
		let mut snapshot = Snapshot::take(&tree.0, false).unwrap();
		assert_eq!(
			apply(&mut snapshot, &[("gone", ITEM_CREATED | ITEM_MODIFIED), ("gone", ITEM_REMOVED),]),
			expect(&[("gone", Create), ("gone", Write), ("gone", Remove)])
		);
		// An atomic save: write a temporary file, rename it over the target.
		fs::write(tree.path("tmp"), "new").unwrap();
		fs::rename(tree.path("tmp"), tree.path("target")).unwrap();
		assert_eq!(
			apply(&mut snapshot, &[
				("tmp", ITEM_CREATED | ITEM_MODIFIED | ITEM_RENAMED),
				("target", ITEM_RENAMED),
			]),
			expect(&[("tmp", Create), ("tmp", Write), ("tmp", Rename), ("target", Create)])
		);
	}

	#[test]
	fn recursion_follows_new_and_moved_directories() {
		let tree = Tree::new("rec");
		let outside = Tree::new("rec-outside");
		fs::create_dir(outside.path("in")).unwrap();
		fs::write(outside.path("in/old"), "1").unwrap();
		let mut flat = Snapshot::take(&tree.0, false).unwrap();
		let mut deep = Snapshot::take(&tree.0, true).unwrap();

		fs::rename(outside.path("in"), tree.path("in")).unwrap();
		assert_eq!(apply(&mut deep, &[("in", ITEM_RENAMED)]), expect(&[("in", Create)]));
		// Its contents were already there: a change to them is a write.
		fs::write(tree.path("in/old"), "22").unwrap();
		assert_eq!(apply(&mut deep, &[("in/old", ITEM_MODIFIED)]), expect(&[("in/old", Write)]));
		assert_eq!(
			apply(&mut flat, &[("in", ITEM_RENAMED), ("in/old", ITEM_MODIFIED)]),
			expect(&[("in", Create)])
		);
		// Moving it away again reports the directory alone.
		fs::rename(tree.path("in"), outside.path("in")).unwrap();
		assert_eq!(apply(&mut deep, &[("in", ITEM_RENAMED)]), expect(&[("in", Rename)]));
		assert_eq!(apply(&mut deep, &[("in/old", ITEM_MODIFIED)]), expect(&[]));
	}

	#[test]
	fn rescan_recovers_lost_changes_and_a_removed_root_ends_the_watch() {
		let tree = Tree::new("lost");
		fs::create_dir(tree.path("w")).unwrap();
		fs::write(tree.path("w/stays"), "1").unwrap();
		fs::write(tree.path("w/goes"), "1").unwrap();
		let mut snapshot = Snapshot::take(&tree.path("w"), true).unwrap();
		fs::remove_file(tree.path("w/goes")).unwrap();
		fs::write(tree.path("w/new"), "").unwrap();
		assert_eq!(named(snapshot.rescan()), expect(&[("goes", Remove), ("new", Create)]));

		fs::remove_dir_all(tree.path("w")).unwrap();
		assert_eq!(apply(&mut snapshot, &[("", ITEM_REMOVED)]), expect(&[(".", Remove)]));
		assert_eq!(apply(&mut snapshot, &[("new", ITEM_REMOVED)]), expect(&[]));
	}
}
