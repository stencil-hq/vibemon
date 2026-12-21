//! Shared guest-agent pieces: the GC4 frame protocol (also used by the host
//! node), the tunnel runtime, structured console logging, the guest envd
//! server and reaper (Linux and macOS), and the Linux-only OCI unpacker,
//! rootfs provisioner, GPU driver bring-up, and compressed swap.

#[cfg(target_os = "linux")]
pub mod entropy;
pub mod envd;
#[cfg(target_os = "linux")]
pub mod gpu;
pub mod logging;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod os;
pub mod proto;
#[cfg(target_os = "linux")]
pub mod provision;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod reaper;
#[cfg(target_os = "linux")]
pub mod swap;
pub mod tunnel;
#[cfg(target_os = "linux")]
pub mod unpack;
pub mod wire;
