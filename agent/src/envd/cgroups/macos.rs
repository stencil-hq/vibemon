//! The no-op manager.

use std::{future, os::fd::RawFd, path::Path, time::Duration};

use super::{FreezeResult, Kind, Mode};

/// Workload manager that never places or freezes anything.
pub struct Cgroups;

impl Cgroups {
	pub const fn init(_mount: &Path) -> Self {
		Self
	}

	#[allow(clippy::unused_self, reason = "same signature as the Linux manager")]
	pub const fn procs_fd(&self, _kind: Kind) -> Option<RawFd> {
		None
	}

	#[allow(clippy::unused_self, reason = "same signature as the Linux manager")]
	pub fn freeze(
		&self,
		mode: Mode,
		_max_cgroups: Option<usize>,
		_max_wait: Option<Duration>,
	) -> future::Ready<FreezeResult> {
		future::ready(FreezeResult { mode: Some(mode), ..FreezeResult::default() })
	}

	#[allow(
		clippy::unused_self,
		clippy::unnecessary_wraps,
		reason = "same signature as the Linux manager"
	)]
	pub const fn thaw(&self) -> Result<(), String> {
		Ok(())
	}
}
