//! Child ownership: who reaps which pid.
//!
//! Children whose owner waits for them itself (exec sessions, PTYs, envd
//! processes) are *tracked*: owners hold [`spawn_guard`] across the spawn,
//! [`SpawnGuard::track`] the pid, and [`untrack`] it after their own wait.
//!
//! On Linux the agent (as PID 1 / child subreaper) also inherits every orphan.
//! `reap_untracked` reaps those, holding the exclusive side of the same lock
//! while it scans, so a freshly spawned child can never be reaped before it is
//! tracked. A macOS agent is never a parent of orphans: `launchd` reaps them.

use std::{
	collections::HashSet,
	sync::{LazyLock, Mutex, RwLock, RwLockReadGuard},
};

#[cfg(target_os = "linux")]
#[path = "reaper/linux.rs"]
mod linux;
#[cfg(target_os = "linux")]
pub use linux::reap_untracked;

static SPAWN_LOCK: RwLock<()> = RwLock::new(());
static TRACKED: LazyLock<Mutex<HashSet<i32>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// Held by a spawner between `spawn()` and [`SpawnGuard::track`].
pub struct SpawnGuard {
	_guard: RwLockReadGuard<'static, ()>,
}

impl SpawnGuard {
	/// Mark `pid` as owned by the caller: the reaper will leave it alone.
	pub fn track(&self, pid: i32) {
		tracked().insert(pid);
	}
}

/// Take before spawning a child you will wait for yourself (exec, envd).
pub fn spawn_guard() -> SpawnGuard {
	SpawnGuard {
		_guard: SPAWN_LOCK
			.read()
			.unwrap_or_else(std::sync::PoisonError::into_inner),
	}
}

/// Release `pid` after the owner's wait has reaped it.
pub fn untrack(pid: i32) {
	tracked().remove(&pid);
}

fn tracked() -> std::sync::MutexGuard<'static, HashSet<i32>> {
	TRACKED
		.lock()
		.unwrap_or_else(std::sync::PoisonError::into_inner)
}
