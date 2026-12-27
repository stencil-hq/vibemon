//! Event mapping for `FSEvents`, which names paths that changed but not how:
//! its per-path flags accumulate over a file's life, and one notification can
//! cover several changes. A snapshot of the watched tree, compared with what
//! is on disk now, yields the events inotify would have reported; the flags
//! only settle what a comparison cannot (a rename, or a file that came and
//! went in between).
//!
//! The volume may ignore case and Unicode form, and `FSEvents` names a removed
//! or renamed file as its caller typed it. A name therefore counts as present
//! only when its directory lists it in that spelling.

use std::{
	collections::{BTreeMap, HashMap, HashSet, btree_map::Entry},
	ffi::OsString,
	io,
	os::unix::fs::MetadataExt,
	path::{Path, PathBuf},
	sync::atomic::{AtomicUsize, Ordering},
};

use super::EventType;
#[cfg(target_os = "macos")]
use super::os::fold;

// `kFSEventStreamEventFlagItem*` from `FSEvents.h`.
pub const ITEM_CREATED: u32 = 0x0100;
pub const ITEM_REMOVED: u32 = 0x0200;
pub const ITEM_RENAMED: u32 = 0x0800;
pub const ITEM_MODIFIED: u32 = 0x1000;
/// Made by `clonefile`, which reports a directory but nothing below it.
pub const ITEM_CLONED: u32 = 0x0040_0000;
/// `Item{InodeMeta,FinderInfo,ChangeOwner}`; `chmod` sets the last. Without
/// `XattrMod`, which macOS also sets when a file is only truncated.
const ITEM_ATTRIBUTES: u32 = 0x0400 | 0x2000 | 0x4000;

/// The largest snapshot [`Snapshot::written`] looks through.
const POLLED_PATHS: usize = 4096;

/// The most entries all snapshots of this process hold together, some 190 MB.
/// As with inotify's `max_user_watches`, a watch that needs more fails.
const MAX_ENTRIES: usize = 1 << 19;

/// How many of [`MAX_ENTRIES`] are free.
static FREE_ENTRIES: AtomicUsize = AtomicUsize::new(MAX_ENTRIES);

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
	/// Recorded because its directory was moved or cloned in, with neither its
	/// creation nor a write reported since. A notification may still come for a
	/// change this already includes, so its flags count even where nothing
	/// differs.
	unseen:  bool,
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
			unseen:  false,
		})
	}
}

fn too_many_entries() -> io::Error {
	io::Error::other(format!("too many files watched (limit {MAX_ENTRIES} over all watchers)"))
}

/// Recorded entries by path, counted against a limit shared between snapshots.
struct Items {
	map:  BTreeMap<PathBuf, Item>,
	free: &'static AtomicUsize,
}

impl Items {
	fn insert(&mut self, rel: PathBuf, item: Item) -> io::Result<()> {
		match self.map.entry(rel) {
			Entry::Occupied(mut known) => {
				known.insert(item);
			},
			Entry::Vacant(new) => {
				self
					.free
					.try_update(Ordering::Relaxed, Ordering::Relaxed, |free| free.checked_sub(1))
					.map_err(|_| too_many_entries())?;
				new.insert(item);
			},
		}
		Ok(())
	}

	/// Drop `rel` and everything below it.
	fn forget(&mut self, rel: &Path) {
		let below: Vec<PathBuf> = self
			.map
			.range(rel.to_owned()..)
			.take_while(|(path, _)| path.starts_with(rel))
			.map(|(path, _)| path.clone())
			.collect();
		for path in &below {
			self.map.remove(path);
		}
		self.free.fetch_add(below.len(), Ordering::Relaxed);
	}
}

impl Drop for Items {
	fn drop(&mut self) {
		self.free.fetch_add(self.map.len(), Ordering::Relaxed);
	}
}

pub type Events = Vec<(PathBuf, EventType)>;

/// What `lstat` said about some paths: the device and inode of each.
type Ids = HashSet<(u64, u64)>;

/// What every spelling of a path shares on a volume that ignores case and
/// Unicode form: its directory and the folded name.
type Spelling<'a> = (Option<&'a Path>, Vec<u16>);

fn spelling(rel: &Path) -> Spelling<'_> {
	let name = rel.file_name().unwrap_or_default();
	let folded = match name.to_str() {
		Some(name) if !name.is_ascii() => fold(name),
		_ => name
			.as_encoded_bytes()
			.iter()
			.map(|byte| byte.to_ascii_lowercase().into())
			.collect(),
	};
	(rel.parent(), folded)
}

/// Linux only runs the tests, on volumes where every spelling is its own name.
#[cfg(not(target_os = "macos"))]
fn fold(name: &str) -> Vec<u16> {
	name.encode_utf16().collect()
}

/// One [`Snapshot::apply`]: what it was told of and what it looked up.
struct Look<'a> {
	/// Each path once, with all its flags, in the order first reported.
	changes:   Vec<(&'a Path, u32)>,
	/// Where each of those paths is in `changes`.
	named:     HashMap<&'a Path, usize>,
	/// The files recorded at those paths before this look.
	had:       Ids,
	/// The files at those paths now; read when first needed.
	has:       Option<Ids>,
	/// Entry names of the directories listed so far.
	listings:  HashMap<PathBuf, HashSet<OsString>>,
	/// How many reported paths share each spelling; counted when first needed.
	spellings: Option<HashMap<Spelling<'a>, usize>>,
	/// Per directory asked about: recorded entries no longer listed there that
	/// no path of this look names.
	vanished:  HashMap<PathBuf, Vec<PathBuf>>,
}

impl Look<'_> {
	/// Whether `rel` is listed by its directory in exactly this spelling.
	fn listed(&mut self, root: &Path, rel: &Path) -> bool {
		let (Some(parent), Some(name)) = (rel.parent(), rel.file_name()) else {
			return true;
		};
		if !self.listings.contains_key(parent) {
			let names = std::fs::read_dir(root.join(parent))
				.into_iter()
				.flatten()
				.filter_map(Result::ok)
				.map(|entry| entry.file_name())
				.collect();
			self.listings.insert(parent.to_owned(), names);
		}
		self.listings[parent].contains(name)
	}

	/// Whether the file `id` is now at one of the reported paths.
	fn is_reported_at(&mut self, root: &Path, id: (u64, u64)) -> bool {
		self
			.has
			.get_or_insert_with(|| {
				self
					.changes
					.iter()
					.filter_map(|(rel, _)| Item::read(&root.join(rel)).ok())
					.map(|item| item.id)
					.collect()
			})
			.contains(&id)
	}

	/// Whether another reported path may be a spelling of `rel`.
	fn is_reported_twice(&mut self, rel: &Path) -> bool {
		let spellings = self.spellings.get_or_insert_with(|| {
			let mut counts = HashMap::new();
			for &(path, _) in &self.changes {
				*counts.entry(spelling(path)).or_insert(0) += 1;
			}
			counts
		});
		spellings
			.get(&spelling(rel))
			.is_some_and(|&count| count > 1)
	}
}

/// How a path that is no longer there went.
const fn gone(flags: u32) -> EventType {
	if flags & ITEM_REMOVED == 0 && flags & ITEM_RENAMED != 0 {
		EventType::Rename
	} else {
		EventType::Remove
	}
}

/// The watched directory as last reported, keyed by path relative to it (""
/// is the directory itself).
pub struct Snapshot {
	root:      PathBuf,
	recursive: bool,
	items:     Items,
	/// Directories moved or cloned in, and whether [`Snapshot::written`] has run
	/// since; the second time drops them. What was removed from one before its
	/// contents were recorded is still to be reported.
	arrived:   HashMap<PathBuf, bool>,
}

impl Snapshot {
	/// Record `root`, which must be canonical.
	pub fn take(root: &Path, recursive: bool) -> io::Result<Self> {
		Self::take_within(&FREE_ENTRIES, root, recursive)
	}

	fn take_within(free: &'static AtomicUsize, root: &Path, recursive: bool) -> io::Result<Self> {
		let mut items = Items { map: BTreeMap::new(), free };
		items.insert(PathBuf::new(), Item::read(root)?)?;
		walk(root, Path::new(""), recursive, &mut |rel, item| items.insert(rel, item))?;
		Ok(Self { root: root.to_owned(), recursive, items, arrived: HashMap::new() })
	}

	/// Events for `changes`: relative paths with their `FSEvents` flags, in
	/// the order they were reported. Fails once there is too much to record.
	pub fn apply(&mut self, changes: &[(PathBuf, u32)]) -> io::Result<Events> {
		let mut index = HashMap::new();
		let mut merged: Vec<(&Path, u32)> = Vec::with_capacity(changes.len());
		for (rel, flags) in changes {
			let at = *index.entry(rel.as_path()).or_insert_with(|| {
				merged.push((rel, 0));
				merged.len() - 1
			});
			merged[at].1 |= flags;
		}
		let had = merged
			.iter()
			.filter_map(|(rel, _)| self.items.map.get(*rel))
			.map(|item| item.id)
			.collect();
		let mut look = Look {
			changes: merged,
			named: index,
			had,
			has: None,
			listings: HashMap::new(),
			spellings: None,
			vanished: HashMap::new(),
		};
		let mut out = Vec::new();
		self.replaced_directories(&mut look, &mut out)?;
		for at in 0..look.changes.len() {
			let (rel, flags) = look.changes[at];
			self.change(rel, flags, &mut look, &mut out)?;
		}
		Ok(out)
	}

	/// Directories replaced under their names go first, outer before inner:
	/// what was in one went with it, and what is below the name now is new.
	fn replaced_directories(&mut self, look: &mut Look<'_>, out: &mut Events) -> io::Result<()> {
		let mut replaced: Vec<(&Path, u32)> = look
			.changes
			.iter()
			.copied()
			.filter(|(rel, _)| self.is_replaced_directory(rel))
			.collect();
		replaced.sort_unstable_by_key(|&(rel, _)| rel);
		for (dir, flags) in replaced {
			// Went with an outer one; what is recorded now came with the new one.
			if !self.is_replaced_directory(dir) {
				continue;
			}
			for (rel, below) in &mut look.changes {
				if *below & ITEM_REMOVED != 0
					&& *rel != dir
					&& rel.starts_with(dir)
					&& self.items.map.contains_key(*rel)
				{
					out.push((rel.to_path_buf(), gone(*below)));
					self.items.forget(rel);
					// Reported here, so not a removal from the new directory.
					*below &= !ITEM_REMOVED;
				}
			}
			self.change(dir, flags, look, out)?;
		}
		Ok(())
	}

	/// Whether something else is now where a directory was recorded.
	fn is_replaced_directory(&self, rel: &Path) -> bool {
		!rel.as_os_str().is_empty()
			&& self.items.map.get(rel).is_some_and(|old| {
				old.is_dir
					&& Item::read(&self.root.join(rel)).is_ok_and(|new| new.id != old.id || !new.is_dir)
			})
	}

	/// Compare everything, after notifications were lost.
	pub fn rescan(&mut self) -> io::Result<Events> {
		let mut changes = Vec::new();
		// Both sides are in path order, so they are compared as they are read
		// rather than from a second copy of the tree.
		let mut recorded = self.items.map.iter().peekable();
		let mut free = self.items.free.load(Ordering::Relaxed);
		let mut compare = |rel: PathBuf, now: Item| {
			while let Some((gone, _)) = recorded.next_if(|(known, _)| **known < rel) {
				changes.push((gone.clone(), ITEM_REMOVED));
				free += 1;
			}
			if let Some((_, old)) = recorded.next_if(|(known, _)| **known == rel) {
				if now == (Item { unseen: false, ..*old }) {
					return Ok(());
				}
			} else {
				// `apply` would fail; do not gather more than it can record.
				free = free.checked_sub(1).ok_or_else(too_many_entries)?;
			}
			changes.push((rel, ITEM_MODIFIED));
			Ok(())
		};
		if let Ok(root) = Item::read(&self.root) {
			compare(PathBuf::new(), root)?;
			walk(&self.root, Path::new(""), self.recursive, &mut compare)?;
		}
		changes.extend(recorded.map(|(gone, _)| (gone.clone(), ITEM_REMOVED)));
		self.apply(&changes)
	}

	/// Files written to since the last look. `FSEvents` reports a write when the
	/// file is closed, so writers that keep it open are only found by looking. A
	/// tree too large to look through reports them at the close alone.
	pub fn written(&mut self) -> Events {
		let mut out = Vec::new();
		// A full interval on, their notifications have come.
		self
			.arrived
			.retain(|_, waited| !std::mem::replace(waited, true));
		if self.items.map.len() > POLLED_PATHS {
			return out;
		}
		for (rel, item) in &mut self.items.map {
			if !item.is_file {
				continue;
			}
			let Ok(now) = Item::read(&self.root.join(rel)) else {
				continue;
			};
			if now.id == item.id && (now.size != item.size || now.mtime != item.mtime) {
				(item.size, item.mtime, item.ctime) = (now.size, now.mtime, now.ctime);
				item.unseen = false;
				out.push((rel.clone(), EventType::Write));
			}
		}
		out
	}

	fn change(
		&mut self,
		rel: &Path,
		flags: u32,
		look: &mut Look<'_>,
		out: &mut Events,
	) -> io::Result<()> {
		// Once the watched directory is gone, so is the watch.
		if !self.items.map.contains_key(Path::new("")) {
			return Ok(());
		}
		if !self.recursive && rel.components().nth(1).is_some() {
			return Ok(());
		}
		let is_root = rel.as_os_str().is_empty();
		let name = if is_root { Path::new(".") } else { rel };
		let found = if is_root {
			Item::read(&self.root)
		} else {
			Item::read(&self.root.join(rel))
		}
		.ok();
		let recorded = self.items.map.get(rel).copied();
		let moved = flags & (ITEM_REMOVED | ITEM_RENAMED) != 0;
		// A recorded name is spelled right unless something may have renamed it.
		let now = found
			.filter(|_| is_root || (recorded.is_some() && !moved) || look.listed(&self.root, rel));
		// Perhaps another spelling of a recorded name that is gone.
		if recorded.is_none() && now.is_none() && moved && self.gone_as_spelled(rel, flags, look, out)
		{
			return Ok(());
		}
		// Made in or moved into a directory after that arrived.
		let is_new = |old: Item| old.unseen && flags & (ITEM_CREATED | ITEM_RENAMED) != 0;
		let mut emit = |ty| out.push((name.to_owned(), ty));
		match (recorded, now) {
			(Some(old), Some(new)) if old.id == new.id && old.is_dir == new.is_dir && !is_new(old) => {
				let content = new.is_file
					&& (new.size != old.size
						|| (flags & ITEM_MODIFIED != 0 && (old.unseen || new.mtime != old.mtime)));
				// A directory's times also move when its entries change.
				let attributes = new.perms != old.perms
					|| (!content
						&& ((old.unseen && flags & ITEM_ATTRIBUTES != 0)
							|| (new.ctime != old.ctime && (!new.is_dir || new.mtime == old.mtime))));
				if attributes {
					emit(EventType::Chmod);
				}
				if content {
					emit(EventType::Write);
				}
				let unseen = old.unseen && !content;
				self.items.insert(rel.to_owned(), Item { unseen, ..new })?;
			},
			(old, Some(new)) => {
				let renamed = flags & ITEM_RENAMED != 0;
				if let Some(old) = old {
					// Replaced under the same name.
					if old.is_dir {
						self.items.forget(rel);
					}
					if renamed && old.id != new.id && look.is_reported_at(&self.root, old.id) {
						emit(EventType::Rename);
					} else if !renamed && flags & ITEM_REMOVED != 0 {
						emit(EventType::Remove);
					}
				}
				emit(EventType::Create);
				// The renamed flag outlives the rename: a file made since, under
				// a name that was renamed away, has its content still to report.
				let moved_in = renamed && (flags & ITEM_CREATED == 0 || look.had.contains(&new.id));
				if new.is_file && new.size > 0 && !moved_in {
					emit(EventType::Write);
				}
				self.items.insert(rel.to_owned(), new)?;
				// A directory moved or cloned in brings contents that nothing else
				// reports; entries of a new one are reported one by one.
				if new.is_dir && self.recursive && flags & (ITEM_RENAMED | ITEM_CLONED) != 0 {
					let items = &mut self.items;
					walk(&self.root, rel, true, &mut |path, item| {
						// Entries already looked at keep what was reported of them.
						if items.map.contains_key(&path) {
							return Ok(());
						}
						items.insert(path, Item { unseen: true, ..item })
					})?;
					self.arrived.insert(rel.to_owned(), false);
				}
			},
			(Some(_), None) => {
				emit(gone(flags));
				self.items.forget(rel);
			},
			// Came and went between two looks, or arrived with its directory and
			// went. A name found under another spelling, or one the look also
			// reports in another, is not a file of its own.
			(None, None) => {
				let created = flags & ITEM_CREATED != 0;
				let arrived = || rel.ancestors().any(|dir| self.arrived.contains_key(dir));
				if found.is_none() && moved && (created || arrived()) && !look.is_reported_twice(rel) {
					if created {
						emit(EventType::Create);
					}
					if flags & ITEM_MODIFIED != 0 {
						emit(EventType::Write);
					}
					emit(gone(flags));
				}
			},
		}
		Ok(())
	}

	/// Report under its recorded name each entry that `rel` may be a spelling
	/// of and that is gone without being named itself; whether there was one.
	fn gone_as_spelled(
		&mut self,
		rel: &Path,
		flags: u32,
		look: &mut Look<'_>,
		out: &mut Events,
	) -> bool {
		let Some(parent) = rel.parent() else {
			return false;
		};
		if !look.vanished.contains_key(parent) {
			let vanished = self
				.items
				.map
				.range(parent.to_owned()..)
				.map(|(path, _)| path)
				.take_while(|path| path.starts_with(parent))
				.filter(|path| {
					path.parent() == Some(parent)
						&& !look.named.contains_key(path.as_path())
						&& !look.listed(&self.root, path)
				})
				.cloned()
				.collect();
			look.vanished.insert(parent.to_owned(), vanished);
		}
		let wanted = spelling(rel);
		let mut reported = false;
		for known in &look.vanished[parent] {
			if self.items.map.contains_key(known) && spelling(known) == wanted {
				out.push((known.clone(), gone(flags)));
				self.items.forget(known);
				reported = true;
			}
		}
		reported
	}
}

/// Visit the entries of `root/rel` in path order until `visit` fails, skipping
/// what vanishes or is unreadable.
fn walk(
	root: &Path,
	rel: &Path,
	recursive: bool,
	visit: &mut impl FnMut(PathBuf, Item) -> io::Result<()>,
) -> io::Result<()> {
	let Ok(entries) = std::fs::read_dir(root.join(rel)) else {
		return Ok(());
	};
	let mut names: Vec<OsString> = entries
		.filter_map(Result::ok)
		.map(|entry| entry.file_name())
		.collect();
	names.sort_unstable();
	for name in names {
		let child = rel.join(name);
		let Ok(item) = Item::read(&root.join(&child)) else {
			continue;
		};
		if item.is_dir && recursive {
			visit(child.clone(), item)?;
			walk(root, &child, true, visit)?;
		} else {
			visit(child, item)?;
		}
	}
	Ok(())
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
		named(snapshot.apply(&changes).unwrap())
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
	fn changes_in_a_directory_that_just_arrived_are_reported() {
		let tree = Tree::new("arrived");
		let outside = Tree::new("arrived-outside");
		fs::create_dir(outside.path("in")).unwrap();
		for name in ["chmod", "gone", "late", "left", "still", "written"] {
			fs::write(outside.path("in").join(name), "1").unwrap();
		}
		let mut snapshot = Snapshot::take(&tree.0, true).unwrap();

		fs::rename(outside.path("in"), tree.path("in")).unwrap();
		fs::write(tree.path("in/written"), "2").unwrap();
		fs::set_permissions(tree.path("in/chmod"), fs::Permissions::from_mode(0o700)).unwrap();
		fs::remove_file(tree.path("in/gone")).unwrap();
		fs::remove_file(tree.path("in/late")).unwrap();
		fs::rename(tree.path("in/left"), tree.path("in/right")).unwrap();
		fs::create_dir(tree.path("in/new")).unwrap();
		fs::write(tree.path("in/new/file"), "1").unwrap();
		assert_eq!(
			apply(&mut snapshot, &[
				("in", ITEM_RENAMED),
				("in/written", ITEM_MODIFIED),
				("in/chmod", 0x4000),
				("in/gone", ITEM_REMOVED),
				("in/left", ITEM_RENAMED),
				("in/right", ITEM_RENAMED),
			]),
			expect(&[
				("in", Create),
				("in/written", Write),
				("in/chmod", Chmod),
				("in/gone", Remove),
				("in/left", Rename),
				("in/right", Create),
			])
		);
		// The look at the directory was ahead of these notifications.
		let late = [("in/new", ITEM_CREATED), ("in/new/file", ITEM_CREATED | ITEM_MODIFIED)];
		assert_eq!(
			apply(&mut snapshot, &late),
			expect(&[("in/new", Create), ("in/new/file", Create), ("in/new/file", Write)])
		);
		assert_eq!(apply(&mut snapshot, &late), expect(&[]));
		assert_eq!(
			apply(&mut snapshot, &[("in/late", ITEM_REMOVED)]),
			expect(&[("in/late", Remove)])
		);
	}

	#[test]
	fn removals_from_a_replaced_directory_do_not_touch_the_one_moved_in() {
		let tree = Tree::new("swapped");
		let aside = Tree::new("swapped-aside");
		for dir in [tree.path("in"), aside.path("in")] {
			fs::create_dir_all(dir.join("sub")).unwrap();
			fs::write(dir.join("sub/both"), "1").unwrap();
		}
		fs::write(tree.path("in/only"), "1").unwrap();
		let mut snapshot = Snapshot::take(&tree.0, true).unwrap();
		// Moved rather than removed, so no file system reuses its inodes.
		fs::rename(tree.path("in"), aside.path("old")).unwrap();
		fs::rename(aside.path("in"), tree.path("in")).unwrap();
		assert_eq!(
			apply(&mut snapshot, &[
				("in/sub/both", ITEM_REMOVED),
				("in/sub", ITEM_REMOVED),
				("in/only", ITEM_REMOVED),
				("in", ITEM_REMOVED),
				("in", ITEM_RENAMED),
			]),
			expect(&[
				("in/sub/both", Remove),
				("in/sub", Remove),
				("in/only", Remove),
				("in", Create),
			])
		);
		fs::write(tree.path("in/sub/both"), "22").unwrap();
		assert_eq!(
			apply(&mut snapshot, &[("in/sub/both", ITEM_MODIFIED)]),
			expect(&[("in/sub/both", Write)])
		);
	}

	#[test]
	fn a_replaced_directory_goes_before_what_is_in_it() {
		let tree = Tree::new("replaced");
		let aside = Tree::new("replaced-aside");
		fs::create_dir(tree.path("out")).unwrap();
		fs::write(tree.path("out/a"), "1").unwrap();
		let mut snapshot = Snapshot::take(&tree.0, true).unwrap();
		// Moved rather than removed, so no file system reuses its inode.
		fs::rename(tree.path("out"), aside.path("old")).unwrap();
		fs::create_dir(tree.path("out")).unwrap();
		fs::write(tree.path("out/a"), "x").unwrap();
		// `rm -rf` names the children first.
		let flags = ITEM_CREATED | ITEM_REMOVED;
		assert_eq!(
			apply(&mut snapshot, &[("out/a", flags | ITEM_MODIFIED), ("out", flags)]),
			expect(&[
				("out/a", Remove),
				("out", Remove),
				("out", Create),
				("out/a", Create),
				("out/a", Write),
			])
		);
		fs::write(tree.path("out/a"), "xy").unwrap();
		assert_eq!(apply(&mut snapshot, &[("out/a", ITEM_MODIFIED)]), expect(&[("out/a", Write)]));
	}

	#[test]
	fn a_file_renamed_away_and_made_again_is_renamed_and_written() {
		let tree = Tree::new("rotate");
		fs::write(tree.path("log"), "old").unwrap();
		let mut snapshot = Snapshot::take(&tree.0, false).unwrap();
		fs::rename(tree.path("log"), tree.path("log.1")).unwrap();
		fs::write(tree.path("log"), "new").unwrap();
		let flags = ITEM_CREATED | ITEM_MODIFIED | ITEM_RENAMED;
		assert_eq!(
			apply(&mut snapshot, &[("log", flags), ("log.1", flags)]),
			expect(&[("log", Rename), ("log", Create), ("log", Write), ("log.1", Create)])
		);
	}

	#[test]
	fn a_removal_under_another_spelling_is_reported_under_the_recorded_one() {
		let tree = Tree::new("spelling");
		fs::write(tree.path("README.md"), "1").unwrap();
		fs::write(tree.path("other"), "1").unwrap();
		let mut snapshot = Snapshot::take(&tree.0, false).unwrap();
		fs::remove_file(tree.path("README.md")).unwrap();
		assert_eq!(
			apply(&mut snapshot, &[("readme.md", ITEM_CREATED | ITEM_REMOVED)]),
			expect(&[("README.md", Remove)])
		);
	}

	#[test]
	fn unrelated_unicode_names_are_not_spellings_of_one_another() {
		let tree = Tree::new("unicode");
		fs::write(tree.path("月"), "1").unwrap();
		let mut snapshot = Snapshot::take(&tree.0, false).unwrap();
		fs::remove_file(tree.path("月")).unwrap();
		let brief = ITEM_CREATED | ITEM_REMOVED;
		assert_eq!(
			apply(&mut snapshot, &[("日", brief), ("本", brief)]),
			expect(&[("日", Create), ("日", Remove), ("本", Create), ("本", Remove)])
		);
		assert_eq!(apply(&mut snapshot, &[("月", ITEM_REMOVED)]), expect(&[("月", Remove)]));
	}

	#[test]
	fn a_snapshot_fails_past_the_limit_and_returns_its_entries() {
		static FREE: AtomicUsize = AtomicUsize::new(4);

		let tree = Tree::new("limit");
		fs::create_dir(tree.path("d")).unwrap();
		fs::write(tree.path("d/a"), "").unwrap();
		let mut first = Snapshot::take_within(&FREE, &tree.0, true).unwrap();
		assert!(Snapshot::take_within(&FREE, &tree.0, true).is_err());
		// The failed one holds nothing: there is room for one more entry.
		fs::write(tree.path("d/b"), "").unwrap();
		assert_eq!(apply(&mut first, &[("d/b", ITEM_CREATED)]), expect(&[("d/b", Create)]));
		fs::write(tree.path("d/c"), "").unwrap();
		assert!(first.apply(&[("d/c".into(), ITEM_CREATED)]).is_err());
		assert!(first.rescan().is_err());
		// Removed entries make room.
		fs::remove_file(tree.path("d/a")).unwrap();
		assert_eq!(named(first.rescan().unwrap()), expect(&[("d/a", Remove), ("d/c", Create)]));
		drop(first);
		assert_eq!(FREE.load(Ordering::Relaxed), 4);
	}

	#[test]
	fn a_cloned_directory_is_known_with_its_contents() {
		let tree = Tree::new("cloned");
		let mut snapshot = Snapshot::take(&tree.0, true).unwrap();
		fs::create_dir(tree.path("pkg")).unwrap();
		fs::write(tree.path("pkg/index"), "1").unwrap();
		assert_eq!(
			apply(&mut snapshot, &[("pkg", ITEM_CREATED | ITEM_CLONED)]),
			expect(&[("pkg", Create)])
		);
		fs::write(tree.path("pkg/index"), "22").unwrap();
		assert_eq!(
			apply(&mut snapshot, &[("pkg/index", ITEM_MODIFIED)]),
			expect(&[("pkg/index", Write)])
		);
	}

	#[test]
	fn writes_to_a_file_still_open_are_found_once() {
		use std::io::Write as _;

		let tree = Tree::new("open");
		let mut log = fs::File::create(tree.path("log")).unwrap();
		let mut snapshot = Snapshot::take(&tree.0, false).unwrap();
		log.write_all(b"line\n").unwrap();
		assert_eq!(named(snapshot.written()), expect(&[("log", Write)]));
		assert_eq!(named(snapshot.written()), expect(&[]));
		// Closing it then tells nothing new.
		drop(log);
		assert_eq!(apply(&mut snapshot, &[("log", ITEM_MODIFIED)]), expect(&[]));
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
		assert_eq!(named(snapshot.rescan().unwrap()), expect(&[("goes", Remove), ("new", Create)]));

		fs::remove_dir_all(tree.path("w")).unwrap();
		assert_eq!(apply(&mut snapshot, &[("", ITEM_REMOVED)]), expect(&[(".", Remove)]));
		assert_eq!(apply(&mut snapshot, &[("new", ITEM_REMOVED)]), expect(&[]));
	}
}
