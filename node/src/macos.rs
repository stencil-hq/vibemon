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
};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::{
	artifacts::copy::{clone_disk, move_disk, remove_disk},
	server::ApiError,
	vm::MacosBoot,
};

/// Most macOS guests Apple lets one Mac run at once.
pub const MAX_SLOTS: u32 = 2;

/// MAC address of every macOS guest. Each one is alone behind its own
/// user-mode NAT, and a saved guest resumes only with the address it had.
pub const GUEST_MAC: &str = "02:76:6d:00:00:01";

/// Auxiliary storage of a guest or template, beside its disk.
const AUX: &str = "aux.img";
/// Platform identity of a guest or template, beside its disk.
const IDENTITY: &str = "identity.json";
/// Marks a complete saved state (written last by the VMM's `snapshot`).
const SAVED_STATE: &str = "state.vzvmsave";

/// Whether `dir` holds a saved macOS guest that can be resumed.
pub fn is_saved_state(dir: &Path) -> bool {
	dir.join(SAVED_STATE).is_file()
}

/// The files one macOS guest or template consists of.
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

	/// Renames these files to `to`.
	pub fn move_to(&self, to: &Self) -> io::Result<()> {
		move_disk(&self.disk, &to.disk)?;
		fs::rename(&self.aux, &to.aux)?;
		fs::rename(&self.identity, &to.identity)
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

	/// Boots from these files, or resumes the saved state in `restore`.
	pub fn boot(self, restore: Option<PathBuf>) -> MacosBoot {
		MacosBoot { disk: self.disk, aux: self.aux, identity: self.identity, restore }
	}
}

/// One running macOS guest's slot; free again when dropped.
#[derive(Debug)]
pub struct MacosSlot {
	/// `None` only while dropping.
	permit:  Option<OwnedSemaphorePermit>,
	changed: Arc<Notify>,
}

impl Drop for MacosSlot {
	fn drop(&mut self) {
		// Freed first: whoever is notified must see the slot free.
		self.permit.take();
		self.changed.notify_one();
	}
}

/// The macOS guest slots of this node.
#[derive(Clone, Debug)]
pub struct MacosSlots {
	total:   u32,
	free:    Arc<Semaphore>,
	changed: Arc<Notify>,
}

impl MacosSlots {
	/// `total` slots; 0 (the default) = this node runs no macOS guests.
	pub fn new(total: u32) -> Self {
		Self { total, free: Arc::new(Semaphore::new(total as usize)), changed: Arc::default() }
	}

	/// Waits until a slot was taken or freed since the last call. With so few
	/// slots, drivers must learn of a change at once, not with the next periodic
	/// report. For one waiting task.
	pub async fn changed(&self) {
		self.changed.notified().await;
	}

	fn slot(&self, permit: OwnedSemaphorePermit) -> MacosSlot {
		self.changed.notify_one();
		MacosSlot { permit: Some(permit), changed: Arc::clone(&self.changed) }
	}

	pub const fn total(&self) -> u32 {
		self.total
	}

	pub fn used(&self) -> u32 {
		let free = u32::try_from(self.free.available_permits()).unwrap_or(u32::MAX);
		self.total.saturating_sub(free)
	}

	/// A slot for a sandbox: `busy` when none is free, so the driver tries
	/// another node or queues the job.
	pub fn try_take(&self) -> Result<MacosSlot, ApiError> {
		let permit = Arc::clone(&self.free).try_acquire_owned().map_err(|_| {
			ApiError::busy(if self.total == 0 {
				"this node runs no macOS guests".to_owned()
			} else {
				format!("all {} macOS guest slots of this node are taken", self.total)
			})
		})?;
		Ok(self.slot(permit))
	}

	/// A slot for a template build, which waits for one.
	pub async fn take(&self) -> anyhow::Result<MacosSlot> {
		anyhow::ensure!(self.total > 0, "this node runs no macOS guests");
		Ok(self.slot(Arc::clone(&self.free).acquire_owned().await?))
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

	#[tokio::test]
	async fn a_node_without_slots_refuses_instead_of_waiting() {
		let slots = MacosSlots::new(0);
		assert_eq!(slots.try_take().unwrap_err().code, "busy");
		slots.take().await.unwrap_err();
	}
}
