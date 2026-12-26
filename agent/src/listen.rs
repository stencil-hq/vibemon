//! The host channel of a macOS guest: the agent listens, the VMM connects, and
//! connects again whenever the stream ends. One connection is served at a time
//! and the newest wins; sessions and pending state outlive all of them.

use std::{
	io::{self, Write},
	net::Shutdown,
	os::unix::net::UnixStream,
	sync::mpsc,
	thread,
	time::Duration,
};

use serde_json::json;
use vmon_agent::{
	logging::{self, Level},
	proto,
};

use crate::gc4::{Agent, lock};

/// Write half of the current host connection. With none, output is discarded,
/// as a virtio-console port's is without a host, so writers never fail and
/// their sessions keep running.
#[derive(Default)]
pub struct Port(Option<UnixStream>);

impl Write for Port {
	fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
		if let Some(stream) = &mut self.0 {
			match stream.write(bytes) {
				Ok(written) if written > 0 => return Ok(written),
				Err(err) if err.kind() == io::ErrorKind::Interrupted => return Err(err),
				// The connection is gone; its reader ends and the next one starts.
				Ok(_) | Err(_) => self.0 = None,
			}
		}
		Ok(bytes.len())
	}

	fn flush(&mut self) -> io::Result<()> {
		Ok(())
	}
}

/// Serve the connections `accept` yields, for as long as the process lives.
pub fn serve(
	agent: &Agent<Port>,
	mut accept: impl FnMut() -> io::Result<UnixStream> + Send + 'static,
) -> Result<(), String> {
	let (tx, connections) = mpsc::channel();
	// Accepting never waits for the serving side: a new connection is how a
	// dead one is detected.
	thread::spawn(move || {
		let mut previous: Option<UnixStream> = None;
		loop {
			match accept() {
				Ok(stream) => {
					// The VMM holds one stream at a time, so the last one is dead
					// even if it never ended here (a restored VM). Shutting it
					// down unblocks its reader and any writer stuck on it.
					if let Some(old) = previous.take() {
						let _ = old.shutdown(Shutdown::Both);
					}
					previous = stream.try_clone().ok();
					if tx.send(stream).is_err() {
						return;
					}
				},
				Err(err) => {
					logging::emit(Level::Warn, "accept failed", json!({"error": err.to_string()}));
					thread::sleep(Duration::from_millis(100));
				},
			}
		}
	});
	for stream in connections {
		if let Err(err) = connection(agent, stream) {
			logging::emit(Level::Warn, "host connection failed", json!({"error": err}));
		}
		*lock(&agent.writer) = Port::default();
		// Tunnel streams belong to the host side of the connection that ended.
		agent.tunnels.abort_all();
	}
	Err("the listener stopped".to_owned())
}

fn connection(agent: &Agent<Port>, stream: UnixStream) -> Result<(), String> {
	let reader = stream
		.try_clone()
		.map_err(|err| format!("clone the connection: {err}"))?;
	{
		// Installed and announced under one lock: the marker is the first thing
		// on the new connection.
		let mut port = lock(&agent.writer);
		*port = Port(Some(stream));
		port
			.write_all(&proto::SYNC)
			.map_err(|err| format!("write ready marker: {err}"))?;
	}
	agent.serve(reader)
}

#[cfg(test)]
mod tests {
	use std::{
		io::{BufReader, Read},
		os::unix::net::UnixListener,
		path::Path,
		sync::Arc,
	};

	use serde_json::Value;
	use vmon_agent::proto::Frame;

	use super::*;

	/// The VMM's side of one connection.
	struct Host {
		reader: BufReader<UnixStream>,
		writer: UnixStream,
	}

	impl Host {
		fn connect(path: &Path) -> Self {
			let writer = UnixStream::connect(path).unwrap();
			writer
				.set_read_timeout(Some(Duration::from_secs(10)))
				.unwrap();
			let mut host = Self { reader: BufReader::new(writer.try_clone().unwrap()), writer };
			assert!(proto::resync_to_marker(&mut host.reader).unwrap(), "no ready marker");
			host.writer.write_all(&proto::SYNC).unwrap();
			host
		}

		fn send(&mut self, ty: u8, id: u32, payload: &[u8]) {
			proto::write_frame(&mut self.writer, ty, id, payload).unwrap();
		}

		fn request(&mut self, id: u32, request: Value) {
			self.send(proto::FRAME_REQ, id, request.to_string().as_bytes());
		}

		fn frame(&mut self) -> Frame {
			proto::read_frame(&mut self.reader)
				.unwrap()
				.expect("connection ended")
		}

		/// Read `id`'s frames until `stop` accepts one; returns its output.
		fn until(&mut self, id: u32, stop: impl Fn(&Frame, &str) -> bool) -> (Frame, String) {
			let mut output = String::new();
			loop {
				let frame = self.frame();
				if frame.id != id {
					continue;
				}
				if frame.ty == proto::FRAME_STDOUT {
					output.push_str(&String::from_utf8_lossy(&frame.payload));
				}
				if stop(&frame, &output) {
					return (frame, output);
				}
			}
		}
	}

	fn exit_code(frame: &Frame) -> Value {
		serde_json::from_slice::<Value>(&frame.payload).unwrap()["code"].clone()
	}

	#[test]
	fn a_new_connection_takes_over_while_sessions_keep_running() {
		let path = std::env::temp_dir().join(format!("vmon-listen-{}.sock", std::process::id()));
		let _ = std::fs::remove_file(&path);
		let listener = UnixListener::bind(&path).unwrap();
		let agent = Arc::new(Agent::new(Port::default()));
		thread::spawn(move || serve(&agent, move || listener.accept().map(|(stream, _)| stream)));

		let mut first = Host::connect(&path);
		first.request(1, json!({"op": "exec", "cmd": ["cat"]}));
		first.send(proto::FRAME_STDIN, 1, b"before");
		first.until(1, |_, output| output == "before");
		first.request(
			2,
			json!({"op": "pty_open", "session_id": "s", "exec": "read line; echo got:$line"}),
		);
		let (opened, _) = first.until(2, |frame, _| frame.ty == proto::FRAME_RESP);
		assert_eq!(serde_json::from_slice::<Value>(&opened.payload).unwrap()["running"], true);

		// Reconnect with the old stream still open, as after a restore.
		let mut second = Host::connect(&path);
		first.reader.read_to_end(&mut Vec::new()).unwrap();

		second.send(proto::FRAME_STDIN, 1, b"after");
		second.until(1, |_, output| output == "after");
		second.send(proto::FRAME_STDIN, 1, b"");
		let (exit, _) = second.until(1, |frame, _| frame.ty == proto::FRAME_EXIT);
		assert_eq!(exit_code(&exit), 0);

		second.send(proto::FRAME_STDIN, 2, b"hi\n");
		let (exit, output) = second.until(2, |frame, _| frame.ty == proto::FRAME_EXIT);
		assert!(output.contains("got:hi"), "{output:?}");
		assert_eq!(exit_code(&exit), 0);

		std::fs::remove_file(&path).unwrap();
	}
}
