//! Numbers on the wire are Linux numbers, whatever the guest.
//!
//! Hosts read `errno` in replies (111 = port not open) and send and receive
//! signal numbers. A macOS guest translates; a Linux guest passes them through.

const MACOS: bool = cfg!(target_os = "macos");

/// Linux `errno` for a native one.
pub const fn errno(native: i32) -> i32 {
	if MACOS {
		errno_from_darwin(native)
	} else {
		native
	}
}

/// Native signal for a Linux signal number; `None` when this system has no
/// such signal.
pub const fn signal_from_wire(signal: i32) -> Option<i32> {
	if MACOS {
		signal_to_darwin(signal)
	} else {
		Some(signal)
	}
}

/// Linux signal number for a native one.
pub const fn signal_to_wire(signal: i32) -> i32 {
	if MACOS {
		signal_from_darwin(signal)
	} else {
		signal
	}
}

/// xnu `sys/errno.h` → Linux. 1–34 agree except `EDEADLK`; numbers Linux has
/// no equivalent for map to the closest one.
const fn errno_from_darwin(errno: i32) -> i32 {
	match errno {
		11 => 35,              // EDEADLK
		35 => 11,              // EAGAIN
		36 => 115,             // EINPROGRESS
		37 => 114,             // EALREADY
		38..=44 => errno + 50, // ENOTSOCK … ESOCKTNOSUPPORT
		45 | 102 => 95,        // ENOTSUP, EOPNOTSUPP
		46..=61 => errno + 50, // EPFNOSUPPORT … ECONNREFUSED
		62 => 40,              // ELOOP
		63 => 36,              // ENAMETOOLONG
		64 => 112,             // EHOSTDOWN
		65 => 113,             // EHOSTUNREACH
		66 => 39,              // ENOTEMPTY
		67 => 11,              // EPROCLIM
		68 => 87,              // EUSERS
		69 => 122,             // EDQUOT
		70 => 116,             // ESTALE
		71 => 66,              // EREMOTE
		77 => 37,              // ENOLCK
		78 => 38,              // ENOSYS
		79 => 22,              // EFTYPE
		80 | 81 => 13,         // EAUTH, ENEEDAUTH
		82 | 83 => 5,          // EPWROFF, EDEVERR
		84 => 75,              // EOVERFLOW
		85 | 86 | 88 => 8,     // EBADEXEC, EBADARCH, EBADMACHO
		87 => 80,              // ESHLIBVERS
		89 => 125,             // ECANCELED
		90 => 43,              // EIDRM
		91 => 42,              // ENOMSG
		92 => 84,              // EILSEQ
		93 | 96 => 61,         // ENOATTR, ENODATA
		94 => 74,              // EBADMSG
		95 => 72,              // EMULTIHOP
		97 => 67,              // ENOLINK
		98 => 63,              // ENOSR
		99 => 60,              // ENOSTR
		100 => 71,             // EPROTO
		101 => 62,             // ETIME
		104 => 131,            // ENOTRECOVERABLE
		105 => 130,            // EOWNERDEAD
		1..=34 => errno,
		_ => 5, // EIO
	}
}

/// Linux signal number → xnu. Linux's `SIGSTKFLT` (16), `SIGPWR` (30) and
/// real-time signals do not exist there.
const fn signal_to_darwin(signal: i32) -> Option<i32> {
	Some(match signal {
		1..=6 | 8 | 9 | 11 | 13..=15 | 21 | 22 | 24..=28 => signal,
		7 => 10,  // SIGBUS
		10 => 30, // SIGUSR1
		12 => 31, // SIGUSR2
		17 => 20, // SIGCHLD
		18 => 19, // SIGCONT
		19 => 17, // SIGSTOP
		20 => 18, // SIGTSTP
		23 => 16, // SIGURG
		29 => 23, // SIGIO
		31 => 12, // SIGSYS
		_ => return None,
	})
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

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn darwin_errnos_become_linux_errnos() {
		// (xnu, Linux): the ones hosts and SDKs act on.
		for (darwin, linux) in [
			(2, 2),    // ENOENT
			(13, 13),  // EACCES
			(17, 17),  // EEXIST
			(11, 35),  // EDEADLK
			(35, 11),  // EAGAIN
			(48, 98),  // EADDRINUSE
			(54, 104), // ECONNRESET
			(60, 110), // ETIMEDOUT
			(61, 111), // ECONNREFUSED: the port is not open
			(62, 40),  // ELOOP
			(63, 36),  // ENAMETOOLONG
			(65, 113), // EHOSTUNREACH
			(66, 39),  // ENOTEMPTY
			(69, 122), // EDQUOT
			(78, 38),  // ENOSYS
			(102, 95), // EOPNOTSUPP
		] {
			assert_eq!(errno_from_darwin(darwin), linux, "xnu errno {darwin}");
		}
	}

	#[test]
	fn signals_translate_by_meaning_and_round_trip() {
		assert_eq!(signal_to_darwin(9), Some(9));
		assert_eq!(signal_to_darwin(10), Some(30), "SIGUSR1");
		assert_eq!(signal_to_darwin(19), Some(17), "SIGSTOP");
		assert_eq!(signal_to_darwin(16), None, "SIGSTKFLT");
		for linux in 1..=31 {
			if let Some(darwin) = signal_to_darwin(linux) {
				assert_eq!(signal_from_darwin(darwin), linux);
			}
		}
	}
}
