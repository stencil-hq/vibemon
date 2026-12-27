//! macOS guests on this node: the slots they run in and the files they run
//! from.
//!
//! Apple allows two running macOS guests per Mac and its framework refuses a
//! third, so every boot of one, sandbox or build, first takes a slot here. The
//! node is the authority: a driver only sees slots through gossip.

pub mod image;

use std::{
	fs, io,
	path::{Path, PathBuf},
	sync::Arc,
	time::Duration,
};

use parking_lot::Mutex;
use tokio::{sync::Notify, time::Instant};

use crate::{
	api::GuestOs,
	artifacts::copy::{clone_disk, move_disk, remove_disk},
	server::ApiError,
};

/// Most macOS guests Apple lets one Mac run at once.
pub const MAX_SLOTS: u32 = 2;
/// How long a slot a build freed is left to sandboxes: longer than the driver
/// takes to learn of it and retry a queued CI job (every 15 s).
const SANDBOX_TURN: Duration = Duration::from_secs(20);

/// Auxiliary storage of a guest or template, beside its disk.
pub const AUX: &str = "aux.img";
/// Platform identity of a guest or template, beside its disk.
pub const IDENTITY: &str = "identity.json";
/// Marks a complete saved state (written last by the VMM's `snapshot`).
const SAVED_STATE: &str = "state.vzvmsave";

/// Whether `dir` holds a saved macOS guest that can be resumed.
pub fn is_saved_state(dir: &Path) -> bool {
	dir.join(SAVED_STATE).is_file()
}

/// The files one macOS guest or template consists of. A Linux guest has only
/// the disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuestFiles {
	pub disk:     PathBuf,
	pub aux:      PathBuf,
	pub identity: PathBuf,
}

impl GuestFiles {
	/// The files kept in `dir` beside the disk image `disk`.
	pub fn new(dir: &Path, disk: PathBuf) -> Self {
		Self { disk, aux: dir.join(AUX), identity: dir.join(IDENTITY) }
	}

	/// Copies these quiescent files to `to`, replacing what is there. The disk
	/// is an APFS clone. With `new_guest` the copy drops the machine ID, so its
	/// first boot creates its own: two running guests must not share one, and
	/// a saved guest resumes only with the one it had.
	pub fn clone_to(&self, to: &Self, new_guest: bool) -> io::Result<()> {
		let mut identity: serde_json::Map<String, serde_json::Value> =
			serde_json::from_slice(&fs::read(&self.identity)?)?;
		if new_guest {
			identity.remove("machineId");
		}
		to.remove()?;
		clone_disk(&self.disk, &to.disk)?;
		fs::copy(&self.aux, &to.aux)?;
		fs::write(&to.identity, serde_json::to_vec(&identity)?)
	}

	/// Renames the files of a `guest_os` guest to `to`: all of them or, when
	/// one is missing or cannot move, none. The disk goes last, so it never has
	/// to be moved back.
	pub fn move_to(&self, to: &Self, guest_os: GuestOs) -> io::Result<()> {
		if guest_os.is_linux() {
			return move_disk(&self.disk, &to.disk);
		}
		let beside = [(&self.aux, &to.aux), (&self.identity, &to.identity)];
		let mut done = 0;
		let moved = (|| {
			for (from, to) in beside {
				fs::rename(from, to)?;
				done += 1;
			}
			move_disk(&self.disk, &to.disk)
		})();
		if moved.is_err() {
			for (from, to) in &beside[..done] {
				if let Err(error) = fs::rename(to, from) {
					tracing::error!(path = %to.display(), %error, "moving a macOS guest's file back failed");
				}
			}
		}
		moved
	}

	/// Deletes the files; missing ones are fine.
	pub fn remove(&self) -> io::Result<()> {
		remove_disk(&self.disk)?;
		for file in [&self.aux, &self.identity] {
			match fs::remove_file(file) {
				Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
				_ => {},
			}
		}
		Ok(())
	}
}

/// One running macOS guest's slot; free again once every clone is dropped.
/// Whoever watches the VMM process keeps one, so a slot is never free while its
/// guest runs.
#[derive(Clone, Debug)]
pub struct MacosSlot {
	_held: Arc<HeldSlot>,
}

#[derive(Debug)]
struct HeldSlot {
	slots: MacosSlots,
	build: bool,
}

impl Drop for HeldSlot {
	fn drop(&mut self) {
		let mut builds_from = Instant::now();
		if self.build {
			builds_from += SANDBOX_TURN;
		}
		// Freed first: whoever is notified must see the slot free.
		self.slots.state.lock().put(builds_from);
		self.slots.changed.notify_one();
		self.slots.freed.notify_one();
	}
}

#[derive(Debug)]
struct SlotState {
	/// When builds may take each free slot too, ascending. Until then it is for
	/// sandboxes only.
	free:    Vec<Instant>,
	/// Builds that wait for a slot.
	waiting: usize,
}

impl SlotState {
	fn put(&mut self, builds_from: Instant) {
		self.free.push(builds_from);
		self.free.sort_unstable();
	}

	/// Takes a slot for a sandbox: one builds may not take yet or, when more
	/// are free than builds wait for, another.
	fn take_for_sandbox(&mut self) -> bool {
		let now = Instant::now();
		let for_builds = self.free.partition_point(|from| *from <= now);
		let available = self.free.len() > for_builds || for_builds > self.waiting;
		available && self.free.pop().is_some()
	}
}

/// Counts a build as waiting until it is dropped, also by a cancelled build.
struct Waiting<'a>(&'a Mutex<SlotState>);

impl<'a> Waiting<'a> {
	fn new(state: &'a Mutex<SlotState>) -> Self {
		state.lock().waiting += 1;
		Self(state)
	}
}

impl Drop for Waiting<'_> {
	fn drop(&mut self) {
		self.0.lock().waiting -= 1;
	}
}

/// The macOS guest slots of this node.
///
/// A template build waits here for a slot; a sandbox is turned away when none
/// is free and asks again later. So they take turns, and neither starves the
/// other: a slot a sandbox frees goes to the build waiting longest at once, and
/// one a build frees is left to sandboxes for [`SANDBOX_TURN`] before the next
/// build may take it.
#[derive(Clone, Debug)]
pub struct MacosSlots {
	total:      u32,
	state:      Arc<Mutex<SlotState>>,
	changed:    Arc<Notify>,
	/// Wakes the build whose turn is next.
	freed:      Arc<Notify>,
	/// Held by the build whose turn is next; the others queue behind it.
	next_build: Arc<tokio::sync::Mutex<()>>,
}

impl MacosSlots {
	/// `total` slots; 0 (the default) = this node runs no macOS guests.
	pub fn new(total: u32) -> Self {
		let free = vec![Instant::now(); total as usize];
		Self {
			total,
			state: Arc::new(Mutex::new(SlotState { free, waiting: 0 })),
			changed: Arc::default(),
			freed: Arc::default(),
			next_build: Arc::default(),
		}
	}

	/// Waits until a slot was taken or freed since the last call. With so few
	/// slots, drivers must learn of a change at once, not with the next periodic
	/// report. For one waiting task.
	pub async fn changed(&self) {
		self.changed.notified().await;
	}

	/// The slot just removed from the free ones.
	fn slot(&self, build: bool) -> MacosSlot {
		self.changed.notify_one();
		MacosSlot { _held: Arc::new(HeldSlot { slots: self.clone(), build }) }
	}

	pub const fn total(&self) -> u32 {
		self.total
	}

	pub fn used(&self) -> u32 {
		self.total - self.state.lock().free.len() as u32
	}

	/// A slot for a sandbox: `busy` when none is free, or only one a build is
	/// about to take, so the driver tries another node or queues the job.
	pub fn try_take(&self) -> Result<MacosSlot, ApiError> {
		if self.state.lock().take_for_sandbox() {
			return Ok(self.slot(false));
		}
		Err(ApiError::busy(if self.total == 0 {
			"this node runs no macOS guests".to_owned()
		} else {
			format!("all {} macOS guest slots of this node are taken", self.total)
		}))
	}

	/// A slot for a template build, which waits for its turn.
	pub async fn take(&self) -> anyhow::Result<MacosSlot> {
		anyhow::ensure!(self.total > 0, "this node runs no macOS guests");
		let _waiting = Waiting::new(&self.state);
		let _next = self.next_build.lock().await;
		loop {
			let next = {
				let mut state = self.state.lock();
				let next = state.free.first().copied();
				if next.is_some_and(|from| from <= Instant::now()) {
					state.free.remove(0);
					return Ok(self.slot(true));
				}
				next
			};
			// A sandbox may free another slot before builds may take this one.
			let freed = self.freed.notified();
			match next {
				Some(from) => drop(tokio::time::timeout_at(from, freed).await),
				None => freed.await,
			}
		}
	}
}

impl Default for MacosSlots {
	fn default() -> Self {
		Self::new(0)
	}
}

/// What template builds of macOS guests need; the default builds none.
#[derive(Clone, Debug, Default)]
pub struct MacosBuilds {
	/// Shared with the sandbox manager.
	pub slots:  MacosSlots,
	/// Directory of prepared images ([`image`]).
	pub images: PathBuf,
	/// macOS guest agent, installed over an older one in a base.
	pub agent:  Option<PathBuf>,
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_slot_is_taken_until_its_guest_is_gone() {
		let slots = MacosSlots::new(2);
		let first = slots.try_take().unwrap();
		let _second = slots.try_take().unwrap();
		assert_eq!(slots.used(), 2);
		assert_eq!(slots.try_take().unwrap_err().code, "busy");
		drop(first);
		assert_eq!(slots.used(), 1);
		let _third = slots.try_take().expect("the freed slot is available");
	}

	#[test]
	fn a_new_guest_gets_its_own_machine_id_and_a_paused_one_keeps_it() {
		let root = std::env::temp_dir().join(format!("vmon-macos-{}", std::process::id()));
		let files = |name: &str| {
			let dir = root.join(name);
			fs::create_dir_all(&dir).unwrap();
			GuestFiles::new(&dir, dir.join("rootfs.img"))
		};
		let (paused, resumed, created) = (files("paused"), files("resumed"), files("created"));
		fs::write(&paused.disk, vec![7u8; 8192]).unwrap();
		fs::write(&paused.aux, b"aux").unwrap();
		fs::write(&paused.identity, br#"{"hardwareModel":"aGk=","machineId":"aWQ="}"#).unwrap();
		fs::write(&created.aux, b"left over").unwrap();

		paused.clone_to(&resumed, false).unwrap();
		paused.clone_to(&created, true).unwrap();
		let machine_id = |files: &GuestFiles| {
			let identity: serde_json::Value =
				serde_json::from_slice(&fs::read(&files.identity).unwrap()).unwrap();
			assert_eq!(identity["hardwareModel"], "aGk=", "the disk boots on this model only");
			identity.get("machineId").cloned()
		};
		assert_eq!(machine_id(&resumed), Some("aWQ=".into()));
		assert_eq!(machine_id(&created), None);
		assert_eq!(fs::read(&created.disk).unwrap(), vec![7u8; 8192]);
		assert_eq!(fs::read(&created.aux).unwrap(), b"aux");
		created.remove().unwrap();
		created.remove().expect("removing nothing is fine");
		fs::remove_dir_all(&root).unwrap();
	}

	#[test]
	fn a_macos_guests_files_move_together_or_not_at_all() {
		let root = tempfile::tempdir().unwrap();
		let files = |name: &str| {
			let dir = root.path().join(name);
			fs::create_dir(&dir).unwrap();
			GuestFiles::new(&dir, dir.join("rootfs.img"))
		};
		let (live, paused) = (files("live"), files("paused"));
		let all = |files: &GuestFiles| [&files.disk, &files.aux, &files.identity].map(|f| f.exists());
		for file in [&live.disk, &live.aux, &live.identity] {
			fs::write(file, b"data").unwrap();
		}
		// A directory in the way makes the rename of that one file fail.
		for blocked in [&paused.disk, &paused.aux, &paused.identity] {
			fs::create_dir(blocked).unwrap();
			live.move_to(&paused, GuestOs::Macos).unwrap_err();
			assert_eq!(all(&live), [true; 3], "{} was blocked", blocked.display());
			fs::remove_dir(blocked).unwrap();
			assert_eq!(all(&paused), [false; 3], "{} was blocked", blocked.display());
		}
		live.move_to(&paused, GuestOs::Macos).unwrap();
		assert_eq!((all(&live), all(&paused)), ([false; 3], [true; 3]));

		// It could not resume without its identity.
		fs::remove_file(&paused.identity).unwrap();
		paused.move_to(&live, GuestOs::Macos).unwrap_err();
		assert_eq!((all(&live), all(&paused)), ([false; 3], [true, true, false]));
		// A Linux guest has only the disk.
		fs::remove_file(&paused.aux).unwrap();
		paused.move_to(&live, GuestOs::Linux).unwrap();
		assert_eq!((all(&live), all(&paused)), ([true, false, false], [false; 3]));
	}

	#[tokio::test]
	async fn taking_and_freeing_a_slot_are_reported_at_once() {
		let slots = MacosSlots::new(1);
		let within = std::time::Duration::from_secs(5);
		let slot = slots.try_take().unwrap();
		tokio::time::timeout(within, slots.changed())
			.await
			.expect("taking a slot is a change");
		let waiting = tokio::spawn({
			let slots = slots.clone();
			async move {
				slots.changed().await;
				slots.used()
			}
		});
		drop(slot);
		let used = tokio::time::timeout(within, waiting)
			.await
			.expect("freeing a slot is a change")
			.unwrap();
		assert_eq!(used, 0, "the report must already count the slot as free");
	}

	#[tokio::test(start_paused = true)]
	async fn queued_builds_and_sandboxes_take_turns() {
		let slots = MacosSlots::new(1);
		let queue = || {
			let slots = slots.clone();
			tokio::spawn(async move { slots.take().await.unwrap() })
		};
		let second = Duration::from_secs(1);
		let running = slots.take().await.unwrap();
		let (next, last) = (queue(), queue());
		tokio::time::sleep(second).await;

		// The build ends: a queued CI job, retried 15 s later, comes first.
		drop(running);
		tokio::time::sleep(Duration::from_secs(15)).await;
		let sandbox = slots
			.try_take()
			.expect("the freed slot is left to sandboxes");
		tokio::time::sleep(SANDBOX_TURN).await;
		assert!(!next.is_finished() && !last.is_finished());

		// The sandbox ends: now a build's turn, without a pause.
		drop(sandbox);
		let running = tokio::time::timeout(second, next)
			.await
			.expect("a slot a sandbox freed goes to the waiting build at once")
			.unwrap();

		// No sandbox wants it: the next build gets it after their turn.
		drop(running);
		tokio::time::timeout(SANDBOX_TURN + second, last)
			.await
			.expect("an unwanted slot goes to the next build")
			.unwrap();
	}

	#[tokio::test(start_paused = true)]
	async fn a_slot_a_sandbox_frees_is_kept_for_the_waiting_build() {
		let slots = MacosSlots::new(2);
		let queue = || {
			let slots = slots.clone();
			tokio::spawn(async move { slots.take().await.unwrap() })
		};
		let second = Duration::from_secs(1);
		let (sandbox, build) = (slots.try_take().unwrap(), slots.take().await.unwrap());
		let waiting = queue();
		tokio::time::sleep(second).await;

		// Each slot has its own turn: the one the build frees goes to sandboxes,
		// the other to the waiting build, even if a sandbox asks first.
		drop(build);
		drop(sandbox);
		let _sandbox = slots.try_take().expect("one slot is left to sandboxes");
		assert_eq!(slots.try_take().unwrap_err().code, "busy", "the other is the build's");
		let build = tokio::time::timeout(second, waiting)
			.await
			.expect("another build's end does not delay it")
			.unwrap();

		// A cancelled build no longer keeps a slot from sandboxes.
		let cancelled = queue();
		tokio::time::sleep(second).await;
		cancelled.abort();
		cancelled.await.unwrap_err();
		drop(build);
		tokio::time::sleep(SANDBOX_TURN + second).await;
		slots.try_take().expect("no build waits for the slot");
	}

	#[tokio::test]
	async fn a_node_without_slots_refuses_instead_of_waiting() {
		let slots = MacosSlots::new(0);
		assert_eq!(slots.try_take().unwrap_err().code, "busy");
		slots.take().await.unwrap_err();
	}
}
