//! `agent.sock` of a macOS guest: relays one host client at a time to the
//! guest agent's stream.
//!
//! Same rules as the Linux VMM's bridge: clients are accepted only after the
//! agent's `SYNC` marker, and guest output without a client is discarded.
//! Unlike a virtio-console port the guest stream can end (agent restart,
//! restore) and is redialed. Every client gets a stream of its own: one that
//! left in the middle of a frame would otherwise have the next one's first
//! bytes read as the rest of it. The agent's sessions outlive the stream.

use std::{
	fs::File,
	io::{self, Read, Write},
	os::{
		fd::{AsRawFd, OwnedFd, RawFd},
		unix::net::{UnixListener, UnixStream},
	},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread,
	time::Duration,
};

use crate::vmm::{SyncScan, accept_agent_client};

/// Pause between attempts to reach the agent.
const DIAL_RETRY: Duration = Duration::from_millis(100);
/// How often a quiet relay checks for shutdown.
const POLL_MS: libc::c_int = 200;
const CHUNK: usize = 64 * 1024;
/// Bytes queued for one side before the other side is no longer read.
const MAX_QUEUED: usize = 1024 * 1024;

/// Bytes read from one side and not yet written to the other.
#[derive(Default)]
struct Queue {
	bytes: Vec<u8>,
	sent:  usize,
}

impl Queue {
	const fn is_empty(&self) -> bool {
		self.bytes.is_empty()
	}

	const fn has_room(&self) -> bool {
		self.bytes.len() < MAX_QUEUED
	}

	fn clear(&mut self) {
		self.bytes.clear();
		self.sent = 0;
	}

	/// Writes until the queue is empty or `to` would block.
	fn flush(&mut self, to: &mut impl Write) -> io::Result<()> {
		while self.sent < self.bytes.len() {
			match to.write(&self.bytes[self.sent..]) {
				Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
				Ok(n) => self.sent += n,
				Err(e) if e.kind() == io::ErrorKind::Interrupted => {},
				Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
				Err(e) => return Err(e),
			}
		}
		self.clear();
		Ok(())
	}
}

/// One nonblocking read: `None` when nothing is there, `Some(0)` at the end.
fn read_some(from: &mut impl Read, buf: &mut [u8]) -> io::Result<Option<usize>> {
	loop {
		match from.read(buf) {
			Ok(n) => return Ok(Some(n)),
			Err(e) if e.kind() == io::ErrorKind::Interrupted => {},
			Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
			Err(e) => return Err(e),
		}
	}
}

fn set_nonblocking(fd: &OwnedFd) -> io::Result<()> {
	// SAFETY: `fd` is open for the duration of both calls, which only read and
	// set its status flags.
	let rc = unsafe {
		let flags = libc::fcntl(fd.as_raw_fd(), libc::F_GETFL);
		if flags < 0 {
			flags
		} else {
			libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK)
		}
	};
	if rc < 0 {
		Err(io::Error::last_os_error())
	} else {
		Ok(())
	}
}

/// An entry for [`poll`]; without `events` the descriptor is left out, because
/// a hang-up nobody handles yet would end every wait at once.
const fn interest(fd: RawFd, events: libc::c_short) -> libc::pollfd {
	libc::pollfd { fd: if events == 0 { -1 } else { fd }, events, revents: 0 }
}

/// Waits up to [`POLL_MS`]; whether any entry is ready.
fn poll(fds: &mut [libc::pollfd]) -> io::Result<bool> {
	// SAFETY: `fds` is an initialized slice that outlives the call.
	let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, POLL_MS) };
	if ready < 0 {
		let error = io::Error::last_os_error();
		if error.kind() != io::ErrorKind::Interrupted {
			return Err(error);
		}
	}
	Ok(ready > 0)
}

/// The relay between `agent.sock` and the guest agent.
pub struct Bridge<D> {
	pub listener:   UnixListener,
	pub launch_uid: u32,
	/// Opens a stream to the guest agent; `None` while it is not reachable.
	pub dial:       D,
	pub stop:       Arc<AtomicBool>,
}

impl<D: FnMut() -> Option<OwnedFd>> Bridge<D> {
	/// Relays until `stop` is set.
	pub fn run(mut self) -> io::Result<()> {
		self.listener.set_nonblocking(true)?;
		while !self.stop.load(Ordering::Relaxed) {
			if let Some(guest) = (self.dial)() {
				set_nonblocking(&guest)?;
				self.serve(&mut File::from(guest))?;
			}
			// After a stream that ended too: a guest that accepts and hangs up
			// must not make this spin.
			thread::sleep(DIAL_RETRY);
		}
		Ok(())
	}

	/// Relays one client over one guest stream until either ends or `stop` is
	/// set. What the side that ended sent before is still delivered.
	fn serve(&self, guest: &mut File) -> io::Result<()> {
		let mut scan = SyncScan::new(false);
		let mut client: Option<UnixStream> = None;
		let mut client_left = false;
		let mut to_guest = Queue::default();
		let mut to_client = Queue::default();
		let mut chunk = vec![0u8; CHUNK];

		while !self.stop.load(Ordering::Relaxed) {
			if client_left {
				// Makes room, too: an agent stuck on its output reads nothing.
				to_client.clear();
				if to_guest.is_empty() {
					crate::metrics::record_agent_bridge_disconnect();
					return Ok(());
				}
			}
			let mut guest_events = 0;
			if to_client.has_room() {
				guest_events |= libc::POLLIN;
			}
			if !to_guest.is_empty() {
				guest_events |= libc::POLLOUT;
			}
			let (host_fd, host_events) = client.as_ref().map_or_else(
				|| {
					let accepts = scan.seen && !client_left;
					(self.listener.as_raw_fd(), if accepts { libc::POLLIN } else { 0 })
				},
				|stream| {
					let mut events = 0;
					if to_guest.has_room() {
						events |= libc::POLLIN;
					}
					if !to_client.is_empty() {
						events |= libc::POLLOUT;
					}
					(stream.as_raw_fd(), events)
				},
			);
			let mut fds = [interest(guest.as_raw_fd(), guest_events), interest(host_fd, host_events)];
			if !poll(&mut fds)? {
				continue;
			}

			if fds[1].revents != 0 {
				if let Some(stream) = &mut client {
					let alive = if to_guest.has_room() {
						match read_some(stream, &mut chunk) {
							Ok(Some(0)) | Err(_) => false,
							Ok(Some(n)) => {
								to_guest.bytes.extend_from_slice(&chunk[..n]);
								true
							},
							Ok(None) => fds[1].revents & (libc::POLLERR | libc::POLLNVAL) == 0,
						}
					} else {
						fds[1].revents & (libc::POLLERR | libc::POLLNVAL) == 0
					};
					if !alive {
						client = None;
						client_left = true;
					}
				} else {
					match accept_agent_client(&self.listener, self.launch_uid) {
						Ok(accepted) => client = accepted,
						// Out of descriptors, say, which the guest's own connections can
						// cause: the client stays queued and is tried again.
						Err(error) => {
							tracing::debug!(%error, "accepting an agent client failed");
							thread::sleep(DIAL_RETRY);
						},
					}
				}
			}

			if fds[0].revents & !libc::POLLOUT != 0 && to_client.has_room() {
				match read_some(guest, &mut chunk) {
					// The agent is gone: the host client ends with its stream.
					Ok(Some(0)) | Err(_) => break,
					Ok(Some(n)) => {
						scan.feed(&chunk[..n]);
						if client.is_some() {
							to_client.bytes.extend_from_slice(&chunk[..n]);
						}
					},
					Ok(None) => {},
				}
			}

			// A guest that takes nothing more may have output left to read: the
			// end of its stream is what counts.
			if to_guest.flush(guest).is_err() {
				to_guest.clear();
			}
			if let Some(stream) = &mut client
				&& to_client.flush(stream).is_err()
			{
				client = None;
				client_left = true;
			}
		}

		if let Some(stream) = &mut client {
			while !self.stop.load(Ordering::Relaxed)
				&& to_client.flush(stream).is_ok()
				&& !to_client.is_empty()
			{
				poll(&mut [interest(stream.as_raw_fd(), libc::POLLOUT)])?;
			}
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use std::{path::PathBuf, sync::atomic::AtomicU32, thread::JoinHandle, time::Instant};

	use vmon_agent::proto::SYNC;

	use super::*;

	const TIMEOUT: Duration = Duration::from_secs(10);

	/// A running bridge whose guest streams the test hands out.
	struct Rig {
		sock:        PathBuf,
		guests:      flume::Sender<OwnedFd>,
		stop:        Arc<AtomicBool>,
		thread:      Option<JoinHandle<io::Result<()>>>,
		listener:    UnixListener,
		/// The descriptor the bridge accepts on.
		listener_fd: RawFd,
	}

	impl Rig {
		fn new() -> Self {
			static NEXT: AtomicU32 = AtomicU32::new(0);
			let sock = std::env::temp_dir().join(format!(
				"vz-bridge-{}-{}.sock",
				std::process::id(),
				NEXT.fetch_add(1, Ordering::Relaxed)
			));
			let _ = std::fs::remove_file(&sock);
			let listener = UnixListener::bind(&sock).unwrap();
			let (kept, listener_fd) = (listener.try_clone().unwrap(), listener.as_raw_fd());
			let (guests, dialed) = flume::unbounded();
			let stop = Arc::new(AtomicBool::new(false));
			let bridge = Bridge {
				listener,
				// SAFETY: `getuid` has no preconditions.
				launch_uid: unsafe { libc::getuid() },
				dial: move || dialed.try_recv().ok(),
				stop: Arc::clone(&stop),
			};
			let thread = Some(thread::spawn(move || bridge.run()));
			Self { sock, guests, stop, thread, listener: kept, listener_fd }
		}

		/// Waits until the bridge has dialed every guest stream handed out.
		fn wait_until_dialed(&self) {
			let deadline = Instant::now() + TIMEOUT;
			while !self.guests.is_empty() {
				assert!(Instant::now() < deadline, "the bridge stopped dialing");
				thread::sleep(Duration::from_millis(5));
			}
		}

		/// Puts `with` under the descriptor the bridge accepts on.
		fn replace_listener(&self, with: &impl AsRawFd) {
			// SAFETY: both descriptors are open; `dup2` replaces one atomically
			// and the bridge goes on owning its number.
			let fd = unsafe { libc::dup2(with.as_raw_fd(), self.listener_fd) };
			assert_eq!(fd, self.listener_fd);
		}

		/// Makes a new guest stream the next one dialed.
		fn guest(&self) -> UnixStream {
			let (ours, theirs) = UnixStream::pair().unwrap();
			ours.set_read_timeout(Some(TIMEOUT)).unwrap();
			ours.set_write_timeout(Some(TIMEOUT)).unwrap();
			self.guests.send(theirs.into()).unwrap();
			ours
		}

		fn client(&self) -> UnixStream {
			let stream = UnixStream::connect(&self.sock).unwrap();
			stream.set_read_timeout(Some(TIMEOUT)).unwrap();
			stream
		}
	}

	impl Drop for Rig {
		fn drop(&mut self) {
			self.stop.store(true, Ordering::Relaxed);
			let result = self.thread.take().unwrap().join();
			let _ = std::fs::remove_file(&self.sock);
			if !thread::panicking() {
				result.unwrap().unwrap();
			}
		}
	}

	fn expect(stream: &mut UnixStream, want: &[u8]) {
		let mut got = vec![0; want.len()];
		stream.read_exact(&mut got).unwrap();
		assert_eq!(got, want);
	}

	#[test]
	fn client_waits_for_the_agent_and_never_sees_earlier_output() {
		let rig = Rig::new();
		let mut guest = rig.guest();
		let mut client = rig.client();
		client.write_all(b"hello").unwrap();
		guest.write_all(b"boot noise").unwrap();
		guest
			.set_read_timeout(Some(Duration::from_millis(400)))
			.unwrap();
		assert!(guest.read(&mut [0; 8]).is_err(), "served before SYNC");

		guest.set_read_timeout(Some(TIMEOUT)).unwrap();
		guest.write_all(&SYNC).unwrap();
		expect(&mut guest, b"hello");
		guest.write_all(b"reply").unwrap();
		expect(&mut client, b"reply");
	}

	#[test]
	fn next_client_gets_a_guest_stream_of_its_own() {
		let rig = Rig::new();
		let mut guest = rig.guest();
		guest.write_all(&SYNC).unwrap();
		let mut first = rig.client();
		// Both ways are full when the client leaves: the agent reads only after
		// its own output is out.
		let cut_off = vec![7; MAX_QUEUED];
		let agent = thread::spawn(move || {
			guest.write_all(&vec![1; 4 * MAX_QUEUED]).unwrap();
			let mut got = Vec::new();
			guest.read_to_end(&mut got).unwrap();
			got
		});
		first.write_all(&cut_off).unwrap();
		thread::sleep(Duration::from_millis(300));
		drop(first);
		let mut second = rig.client();
		second.write_all(b"two").unwrap();
		let got = agent.join().unwrap();
		assert!(got == cut_off, "the guest got {} bytes", got.len());

		let mut guest = rig.guest();
		guest.write_all(&SYNC).unwrap();
		expect(&mut guest, b"two");
		guest.write_all(b"for two").unwrap();
		expect(&mut second, b"for two");
	}

	#[test]
	fn a_failed_accept_does_not_end_the_bridge() {
		let rig = Rig::new();
		// Polls readable like a listener with a client, but `accept` fails on it.
		let (broken, mut other) = UnixStream::pair().unwrap();
		other.write_all(b"x").unwrap();
		// Not before the bridge has set its listener up: on macOS a descriptor
		// is invalid for a moment while `dup2` replaces it.
		let mut first = rig.guest();
		rig.wait_until_dialed();
		rig.replace_listener(&broken);
		first.write_all(&SYNC).unwrap();
		drop(first);

		// The next stream is dialed only once that one, which ended after its
		// marker and so after a failed accept, is done with.
		let mut guest = rig.guest();
		rig.wait_until_dialed();
		rig.replace_listener(&rig.listener);
		guest.write_all(&SYNC).unwrap();
		let mut client = rig.client();
		client.write_all(b"ping").unwrap();
		expect(&mut guest, b"ping");
	}

	#[test]
	fn a_lost_agent_ends_its_client_and_is_redialed() {
		let rig = Rig::new();
		let mut guest = rig.guest();
		guest.write_all(&SYNC).unwrap();
		let mut client = rig.client();
		client.write_all(b"one").unwrap();
		expect(&mut guest, b"one");
		drop(guest);
		assert_eq!(client.read(&mut [0; 8]).unwrap(), 0, "client outlived the agent");

		let mut guest = rig.guest();
		let mut client = rig.client();
		client.write_all(b"two").unwrap();
		guest.write_all(&SYNC).unwrap();
		expect(&mut guest, b"two");
	}

	#[test]
	fn a_slow_reader_gets_everything_a_lost_agent_sent() {
		let rig = Rig::new();
		let mut guest = rig.guest();
		guest.write_all(&SYNC).unwrap();
		let mut client = rig.client();
		client.write_all(b"go").unwrap();
		expect(&mut guest, b"go");

		let sent = vec![7; MAX_QUEUED / 2];
		guest.write_all(&sent).unwrap();
		drop(guest);
		// The bridge sees the end of the stream before the client reads.
		thread::sleep(Duration::from_millis(300));
		let mut got = Vec::new();
		client.read_to_end(&mut got).unwrap();
		assert!(got == sent, "the client got {} bytes", got.len());
	}

	#[test]
	fn a_slow_reader_loses_nothing_beyond_the_queue_limit() {
		let rig = Rig::new();
		let mut guest = rig.guest();
		guest.write_all(&SYNC).unwrap();
		let mut client = rig.client();
		client.write_all(b"go").unwrap();
		expect(&mut guest, b"go");

		let sent: Vec<u8> = (0..4 * MAX_QUEUED).map(|i| (i % 251) as u8).collect();
		let writer = thread::spawn({
			let sent = sent.clone();
			move || {
				guest.write_all(&sent).unwrap();
				guest
			}
		});
		thread::sleep(Duration::from_millis(300));
		let mut got = vec![0; sent.len()];
		client.read_exact(&mut got).unwrap();
		assert!(got == sent, "relayed bytes differ");
		drop(writer.join().unwrap());
	}
}
