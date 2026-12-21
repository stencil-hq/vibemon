//! The guest NIC: raw Ethernet frames between the framework's datagram socket
//! and vmon's user-mode NAT, which applies the egress filter.

use std::{
	io,
	os::{
		fd::{AsRawFd, OwnedFd},
		unix::net::UnixDatagram,
	},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread::{self, JoinHandle},
};

use tracing::{info, warn};

use crate::{
	result::{Result, err},
	tap::VNET_HDR_SIZE,
	virtio::net::user::UserNet,
};

/// Largest frame either side sends (1500-byte MTU plus Ethernet header, with
/// room for a VLAN tag).
const MAX_FRAME: usize = 2048;
/// Frames moved in one direction before the other gets a turn.
const BURST: usize = 64;
/// Socket buffers: the framework wants the receive side at least twice, ideally
/// four times, the send side.
const SEND_BUFFER: libc::c_int = 1024 * 1024;
const RECEIVE_BUFFER: libc::c_int = 4 * SEND_BUFFER;
const IDLE_MS: libc::c_int = 200;
/// Retry delay while a side is full. macOS reports a full datagram peer as
/// `ENOBUFS`, which `poll` does not wait for.
const BLOCKED_MS: libc::c_int = 1;

fn set_buffer(socket: &UnixDatagram, option: libc::c_int, bytes: libc::c_int) -> io::Result<()> {
	// SAFETY: the option value is a live `c_int` of the size passed, and the
	// socket is open for the duration of the call.
	let rc = unsafe {
		libc::setsockopt(
			socket.as_raw_fd(),
			libc::SOL_SOCKET,
			option,
			(&raw const bytes).cast(),
			size_of::<libc::c_int>() as libc::socklen_t,
		)
	};
	if rc == 0 {
		Ok(())
	} else {
		Err(io::Error::last_os_error())
	}
}

/// Starts moving frames; returns the guest's end of the wire and the thread,
/// which ends once `stop` is set.
pub fn start(user: Arc<UserNet>, stop: Arc<AtomicBool>) -> Result<(OwnedFd, JoinHandle<()>)> {
	let (ours, guest) = UnixDatagram::pair()?;
	for socket in [&ours, &guest] {
		set_buffer(socket, libc::SO_SNDBUF, SEND_BUFFER)?;
		set_buffer(socket, libc::SO_RCVBUF, RECEIVE_BUFFER)?;
	}
	ours.set_nonblocking(true)?;
	let thread = thread::Builder::new()
		.name("vmon-vz-net".to_owned())
		.spawn(move || {
			if let Err(error) = pump(&user, &ours, &stop) {
				warn!("guest network stopped: {error}");
			}
		})
		.map_err(|e| err(format!("spawning the guest network thread: {e}")))?;
	Ok((guest.into(), thread))
}

/// Whether a send failed only because the peer's buffer is full.
fn is_full(error: &io::Error) -> bool {
	error.kind() == io::ErrorKind::WouldBlock || error.raw_os_error() == Some(libc::ENOBUFS)
}

fn pump(user: &UserNet, guest: &UnixDatagram, stop: &AtomicBool) -> io::Result<()> {
	// `UserNet` frames start with a vnet header; it stays zero (no offloads).
	let mut out = vec![0u8; VNET_HDR_SIZE + MAX_FRAME];
	let mut back = vec![0u8; VNET_HDR_SIZE + MAX_FRAME];
	// Length of a frame the other side had no room for yet.
	let mut out_held: Option<usize> = None;
	let mut back_held: Option<usize> = None;
	let mut heard = false;

	while !stop.load(Ordering::Relaxed) {
		for _ in 0..BURST {
			let len = match out_held.take() {
				Some(len) => len,
				None => match guest.recv(&mut out[VNET_HDR_SIZE..]) {
					Ok(n) => VNET_HDR_SIZE + n,
					Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
					Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
					Err(e) => return Err(e),
				},
			};
			if !heard {
				heard = true;
				info!("macOS guest sent its first network frame");
			}
			match user.write(&out[..len]) {
				Ok(_) => {},
				Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
					out_held = Some(len);
					break;
				},
				Err(e) => return Err(e),
			}
		}
		for _ in 0..BURST {
			let len = match back_held.take() {
				Some(len) => len,
				None => match user.read(&mut back) {
					Ok(len) => len,
					Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
					Err(e) => return Err(e),
				},
			};
			match guest.send(&back[VNET_HDR_SIZE..len]) {
				Ok(_) => {},
				Err(e) if is_full(&e) => {
					back_held = Some(len);
					break;
				},
				Err(e) if e.kind() == io::ErrorKind::Interrupted => back_held = Some(len),
				Err(e) => return Err(e),
			}
		}

		let blocked = out_held.is_some() || back_held.is_some();
		let events = |held: Option<usize>| if held.is_none() { libc::POLLIN } else { 0 };
		let mut fds = [
			libc::pollfd { fd: guest.as_raw_fd(), events: events(out_held), revents: 0 },
			libc::pollfd { fd: user.as_raw_fd(), events: events(back_held), revents: 0 },
		];
		let timeout = if blocked { BLOCKED_MS } else { IDLE_MS };
		// SAFETY: `fds` is an array of two initialized entries that outlives the
		// call.
		if unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout) } < 0 {
			let error = io::Error::last_os_error();
			if error.kind() != io::ErrorKind::Interrupted {
				return Err(error);
			}
		}
	}
	Ok(())
}
