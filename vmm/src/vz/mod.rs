//! macOS guests on Apple's Virtualization.framework (`vmon vmm --macos-guest`).
//!
//! The HVF backend ([`crate::hv`]) boots Linux kernels; macOS only boots on
//! Apple's own platform device model, which the framework provides. This engine
//! keeps the process contract of the Linux VMM, so the node drives both the
//! same way: the control socket, `agent.sock` carrying GC4, `status.json`, and
//! the user-mode NAT with its egress filter.
//!
//! What differs from a Linux guest:
//! - The agent channel is a vsock port the guest agent listens on.
//! - A saved state opens only on the Mac and user account that wrote it, and
//!   only with the same disk, identity and MAC address. There are no delta
//!   snapshots and no forks.

mod bridge;
#[cfg(target_os = "macos")]
mod machine;
#[cfg(target_os = "macos")]
mod net;
#[cfg(target_os = "macos")]
mod run;

#[cfg(target_os = "macos")]
pub use run::run_cli;
