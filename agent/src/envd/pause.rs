//! Pre-pause hooks: `/fsfreeze` / `/fsthaw` and `/collapse`. Linux freezes the
//! root filesystem and collapses envd's heap into huge pages. macOS can only
//! flush: `/fsfreeze` succeeds once everything written is on disk, without
//! blocking later writes, and `/collapse` is refused.

#[cfg_attr(target_os = "linux", path = "pause/linux.rs")]
#[cfg_attr(target_os = "macos", path = "pause/macos.rs")]
mod os;

pub use os::{collapse, fs_freeze, fs_thaw};
