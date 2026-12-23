//! The numbers a host or SDK reads are Linux numbers, whatever the guest.
//!
//! Hosts compare one `errno` (111 = port not open) and read the signal that
//! ended a process. A macOS guest translates those; a Linux guest passes them
//! through.

/// The `errno` to report for a native one. Only a refused connection is
/// compared by a host; other numbers are just shown in messages.
pub const fn errno(native: i32) -> i32 {
	if native == libc::ECONNREFUSED {
		111
	} else {
		native
	}
}

/// Linux signal number for a native one.
pub const fn signal_to_wire(signal: i32) -> i32 {
	if cfg!(target_os = "macos") {
		signal_from_darwin(signal)
	} else {
		signal
	}
}

/// xnu signal number → Linux. `SIGEMT` (7) reports as `SIGILL` and `SIGINFO`
/// (29) as `SIGIO`, which Linux has no closer match for.
const fn signal_from_darwin(signal: i32) -> i32 {
	match signal {
		7 => 4,
		10 => 7,
		12 => 31,
		16 => 23,
		17 => 19,
		18 => 20,
		19 => 18,
		20 => 17,
		23 | 29 => 29,
		30 => 10,
		31 => 12,
		n => n,
	}
}
