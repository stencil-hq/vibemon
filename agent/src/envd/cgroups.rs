//! Workload cgroups and the `/freeze` / `/unfreeze` sweeps over them. macOS has
//! no cgroups: there the manager is the same no-op Linux falls back to without
//! cgroup v2, so freezing reports that nothing was requested or frozen.

use serde::Serialize;

#[cfg_attr(target_os = "linux", path = "cgroups/linux.rs")]
#[cfg_attr(target_os = "macos", path = "cgroups/macos.rs")]
mod os;

pub use os::Cgroups;

/// Where cgroup v2 is expected.
pub const CGROUP_MOUNT: &str = "/sys/fs/cgroup";

/// Which workload cgroup a process joins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
	User,
	Pty,
	System,
}

/// `/freeze?mode=`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
	Legacy,
	Hierarchy,
}

/// envd `FreezeResult`.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FreezeResult {
	pub mode:         Option<Mode>,
	pub visited:      u32,
	pub allowlisted:  u32,
	pub truncated:    bool,
	pub pre_frozen:   u32,
	pub requested:    u32,
	pub frozen:       u32,
	pub not_frozen:   u32,
	pub failed:       u32,
	pub vanished:     u32,
	pub unobservable: u32,
	pub sweep_ms:     u64,
	pub wait_ms:      u64,
}
