//! The system calls Linux and macOS guests spell differently. Both versions
//! have the same signatures.

#[cfg_attr(target_os = "linux", path = "os/linux.rs")]
#[cfg_attr(target_os = "macos", path = "os/macos.rs")]
mod imp;

pub use imp::*;
