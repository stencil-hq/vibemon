//! `vmon-agent`: guest PID 1 on Linux, a root `LaunchDaemon` on macOS, and the
//! `envd` service on both. Dispatch: `envd [--port N]` runs only the envd
//! server; anything else serves GC4 to the host (plus envd).

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod gc4;
// The macOS host channel; built on Linux only so its tests run there too.
#[cfg(any(target_os = "macos", all(test, target_os = "linux")))]
mod listen;
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[cfg_attr(target_os = "linux", path = "platform/linux/mod.rs")]
#[cfg_attr(target_os = "macos", path = "platform/macos/mod.rs")]
mod platform;

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn main() {
	platform::main();
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn main() {
	eprintln!("vmon-agent runs only in Linux and macOS guests");
	std::process::exit(1);
}
