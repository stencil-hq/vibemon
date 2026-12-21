//! The GC4 agent: everything behind a request frame that both guest systems
//! share. What differs is in [`crate::platform`]: the channel, and an
//! `impl Agent` block with the ops that only make sense on one of them.

use std::{
	collections::HashMap,
	ffi::CString,
	fs::{self, File, OpenOptions},
	io::{self, BufReader, Read, Write},
	net::{TcpStream, ToSocketAddrs},
	os::{
		fd::OwnedFd,
		unix::{
			fs::{MetadataExt, OpenOptionsExt},
			io::{AsRawFd, FromRawFd},
			process::{CommandExt, ExitStatusExt},
		},
	},
	process::{Command, Stdio},
	sync::{Arc, Mutex, MutexGuard},
	thread,
	time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde_json::{Value, json};
use vmon_agent::{
	os,
	proto::{self, Frame, Op},
	reaper,
	tunnel::{ConnectRequest, FrameSink, Tunnels},
	wire,
};

use crate::platform;

/// GC4 read buffer: frame headers and small frames cost no extra syscall.
const CHANNEL_READ_BUF: usize = 64 * 1024;
const STREAM_CHUNK: usize = 64 * 1024;

type SharedWriter<W> = Arc<Mutex<W>>;
type Sessions = Arc<Mutex<HashMap<u32, Session>>>;
type PendingWrites = Arc<Mutex<HashMap<u32, PendingWrite>>>;
type PtySessions = Arc<Mutex<HashMap<String, PtySessionState>>>;

struct PtySessionState {
	pid:        i32,
	master:     File,
	cols:       u16,
	rows:       u16,
	exec:       Option<String>,
	/// The request's `env`, on top of the agent's own.
	env:        Vec<(String, String)>,
	created_at: u64,
	binding:    Option<proto::PtyBinding>,
	scrollback: proto::Scrollback,
	exit:       Option<(i32, SystemTime)>,
}

struct Session {
	pid:        i32,
	stdin:      Option<std::process::ChildStdin>,
	tty_master: Option<File>,
}

struct PendingWrite {
	file:  File,
	bytes: u64,
}

/// State of one agent. It outlives any single host connection: sessions, PTYs
/// and pending writes stay, and output goes to whatever `writer` points at.
pub struct Agent<W> {
	pub writer:     SharedWriter<W>,
	sessions:       Sessions,
	pty_sessions:   PtySessions,
	pending_writes: PendingWrites,
	pub tunnels:    Arc<Tunnels>,
	epoch:          Arc<Mutex<u64>>,
}

impl<W: Write + Send + 'static> Agent<W> {
	pub fn new(writer: W) -> Self {
		let writer = Arc::new(Mutex::new(writer));
		Self {
			tunnels: Tunnels::new(writer.clone() as Arc<dyn FrameSink>),
			writer,
			sessions: Arc::default(),
			pty_sessions: Arc::default(),
			pending_writes: Arc::default(),
			epoch: Arc::default(),
		}
	}

	/// Serve one host connection until it ends.
	pub fn serve<R: Read>(&self, connection: R) -> Result<(), String> {
		let mut reader = BufReader::with_capacity(CHANNEL_READ_BUF, connection);
		// Discard bytes up to the host's SYNC marker (a stale tail of a previous
		// host connection) so the frame loop starts on a clean boundary.
		if !proto::resync_to_marker(&mut reader)
			.map_err(|err| format!("resync the agent port: {err}"))?
		{
			return Ok(());
		}

		loop {
			match proto::read_frame(&mut reader) {
				Ok(Some(frame)) => self.handle_frame(frame),
				Ok(None) => return Ok(()),
				Err(err) => return Err(format!("read frame: {err}")),
			}
		}
	}

	fn handle_frame(&self, frame: Frame) {
		match frame.ty {
			proto::FRAME_REQ => self.handle_request(frame.id, &frame.payload),
			proto::FRAME_STDIN => self.handle_stdin(frame.id, &frame.payload),
			proto::FRAME_KILL => self.handle_kill(frame.id, &frame.payload),
			proto::FRAME_DATA | proto::FRAME_WINDOW | proto::FRAME_CLOSE => {
				self.tunnels.handle_frame(frame);
			},
			other => self.send_error(frame.id, format!("unknown frame type {other}")),
		}
	}

	fn handle_request(&self, id: u32, payload: &[u8]) {
		let request: Value = match serde_json::from_slice(payload) {
			Ok(request) => request,
			Err(err) => {
				self.send_error(id, format!("bad request json: {err}"));
				return;
			},
		};

		let Some(name) = request.get("op").and_then(Value::as_str) else {
			self.send_error(id, "missing op");
			return;
		};
		let Some(op) = Op::from_name(name) else {
			self.send_error(id, format!("unknown op {name:?}"));
			return;
		};

		match op {
			Op::Hello => self.hello(id, &request),
			Op::Ping => self.ping(id),
			Op::Activity => self.activity(id),
			Op::Exec => self.start_exec(id, &request),
			Op::Resize => self.resize(id, &request),
			Op::PtyOpen => self.pty_open(id, &request),
			Op::PtyAttach => self.pty_attach(id, &request),
			Op::PtyDetach => self.pty_detach(id, &request),
			Op::PtyResize => self.pty_resize(id, &request),
			Op::PtyList => self.pty_list(id),
			Op::PtyClose => self.pty_close(id, &request),
			Op::PtyExec => self.pty_exec(id, &request),
			Op::FsRead => self.fs_read(id, &request),
			Op::FsWrite => self.fs_write(id, &request),
			Op::FsList => self.fs_list(id, &request),
			Op::FsStat => self.fs_stat(id, &request),
			Op::FsMkdir => self.fs_mkdir(id, &request),
			Op::FsRemove => self.fs_remove(id, &request),
			Op::FsSync => self.fs_sync(id),
			Op::NetConfig => self.net_config(id, &request),
			Op::TcpProbe => self.tcp_probe(id, &request),
			Op::TcpConnect => self.tcp_connect(id, &request),
			Op::Mount => self.mount(id, &request),
			Op::MountOverlay => self.mount_overlay(id, &request),
			Op::OciUnpack => self.oci_unpack(id, &request),
			Op::Provision => self.provision(id, request),
			Op::SetTime => self.set_time(id, &request),
			Op::Reseed => self.reseed(id, &request),
			Op::GpuRelease => self.gpu_release(id),
			Op::Poweroff => self.poweroff(id),
		}
	}

	fn ping(&self, id: u32) {
		self.send_resp(
			id,
			json!({
				"ok": true,
				"version": env!("CARGO_PKG_VERSION"),
				"arch": std::env::consts::ARCH,
			}),
		);
	}

	fn activity(&self, id: u32) {
		match platform::activity_sample() {
			Ok(sample) => self.send_resp(id, sample),
			Err(error) => self.send_error(id, format!("reading guest activity: {error}")),
		}
	}

	fn fs_sync(&self, id: u32) {
		os::sync_filesystems();
		self.send_resp(id, json!({"ok": true}));
	}

	fn tcp_connect(&self, id: u32, request: &Value) {
		match ConnectRequest::from_json(request) {
			Ok(connect) => self.tunnels.open(id, connect),
			Err(err) => self.send_error(id, err),
		}
	}

	fn set_time(&self, id: u32, request: &Value) {
		let Some(unix_ns) = request.get("unix_ns").and_then(Value::as_u64) else {
			return self.send_error(id, "unix_ns must be a non-negative integer");
		};
		let ts = libc::timespec {
			tv_sec:  (unix_ns / 1_000_000_000) as _,
			tv_nsec: (unix_ns % 1_000_000_000) as _,
		};
		// SAFETY: `ts` is a valid, initialized timespec.
		if unsafe { libc::clock_settime(libc::CLOCK_REALTIME, &ts) } == 0 {
			self.send_resp(id, json!({"ok": true}));
		} else {
			let err = io::Error::last_os_error();
			self.send_io_error(id, format!("clock_settime: {err}"), &err);
		}
	}

	fn hello(&self, id: u32, request: &Value) {
		let Some(epoch) = request
			.get("epoch")
			.and_then(Value::as_u64)
			.filter(|value| *value != 0)
		else {
			self.send_error(id, "hello requires a non-zero epoch");
			return;
		};
		*lock(&self.epoch) = epoch;
		for session in lock(&self.pty_sessions).values_mut() {
			session.binding = None;
		}
		self.tunnels.abort_all();
		self.send_resp(id, json!({ "ok": true, "epoch": epoch }));
	}

	fn pty_open(&self, id: u32, request: &Value) {
		if lock(&self.pty_sessions).len() >= 128 {
			self.send_error(id, "session cap reached");
			return;
		}
		let session_id = match request
			.get("session_id")
			.and_then(Value::as_str)
			.filter(|value| !value.is_empty())
		{
			Some(value) => value.to_owned(),
			None => {
				platform::random_uuid().unwrap_or_else(|| format!("pty-{}-{}", std::process::id(), id))
			},
		};
		if lock(&self.pty_sessions).contains_key(&session_id) {
			self.send_error(id, "session already exists");
			return;
		}
		let cols = request
			.get("cols")
			.and_then(Value::as_u64)
			.unwrap_or(80)
			.clamp(1, u16::MAX as u64) as u16;
		let rows = request
			.get("rows")
			.and_then(Value::as_u64)
			.unwrap_or(24)
			.clamp(1, u16::MAX as u64) as u16;
		let exec = request
			.get("exec")
			.and_then(Value::as_str)
			.map(str::to_owned);
		let winsize = libc::winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 };
		let (master, slave) = match openpty(Some(winsize)) {
			Ok(pair) => pair,
			Err(error) => {
				self.send_error(id, format!("openpty: {error}"));
				return;
			},
		};
		let (master_fd, slave_fd) = (master.as_raw_fd(), slave.as_raw_fd());
		let mut command = Command::new("sh");
		if let Some(script) = &exec {
			command.args(["-lc", script]);
		} else {
			command.arg("-l");
		}
		if let Some(workdir) = request.get("workdir").and_then(Value::as_str) {
			command.current_dir(workdir);
		}
		let env = match request.get("env").map(env_object).transpose() {
			Ok(env) => env.unwrap_or_default(),
			Err(error) => {
				self.send_error(id, error);
				return;
			},
		};
		command.envs(env.iter().map(|(key, value)| (key, value)));
		// SAFETY: child-only closure uses async-signal-safe descriptor/session
		// syscalls.
		unsafe {
			command.pre_exec(move || {
				if libc::setsid() < 0 || libc::ioctl(slave_fd, libc::TIOCSCTTY as _, 0) < 0 {
					return Err(io::Error::last_os_error());
				}
				for target in 0..=2 {
					if libc::dup2(slave_fd, target) < 0 {
						return Err(io::Error::last_os_error());
					}
				}
				if slave_fd > 2 {
					libc::close(slave_fd);
				}
				libc::close(master_fd);
				Ok(())
			});
		}
		let guard = reaper::spawn_guard();
		let mut child = match command.spawn() {
			Ok(child) => child,
			Err(error) => {
				self.send_error(id, format!("spawn: {error}"));
				return;
			},
		};
		guard.track(child.id() as i32);
		drop(guard);
		drop(slave);
		let master = File::from(master);
		let reader = match master.try_clone() {
			Ok(reader) => reader,
			Err(error) => {
				let _ = signal_process_group(child.id() as i32, libc::SIGKILL);
				self.send_error(id, format!("pty clone: {error}"));
				return;
			},
		};
		let pid = child.id() as i32;
		let created_at = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.unwrap_or_default()
			.as_millis() as u64;
		let binding = proto::PtyBinding { epoch: *lock(&self.epoch), frame_id: id };
		lock(&self.pty_sessions).insert(session_id.clone(), PtySessionState {
			pid,
			master,
			cols,
			rows,
			exec,
			env,
			created_at,
			binding: Some(binding),
			scrollback: proto::Scrollback::new(proto::PTY_SCROLLBACK_LIMIT),
			exit: None,
		});
		self.send_resp(id, pty_meta(&session_id, lock(&self.pty_sessions).get(&session_id).unwrap()));
		let sessions = self.pty_sessions.clone();
		let writer = self.writer.clone();
		let epoch = self.epoch.clone();
		thread::spawn(move || {
			let mut reader = reader;
			let mut buffer = vec![0u8; STREAM_CHUNK];
			loop {
				match reader.read(&mut buffer) {
					Ok(0) | Err(_) => break,
					Ok(count) => {
						if !publish_pty_output(&sessions, &writer, &epoch, &session_id, &buffer[..count])
						{
							return;
						}
					},
				}
			}
			let status = child.wait().ok();
			reaper::untrack(child.id() as i32);
			let code = status.and_then(|status| status.code()).unwrap_or(-1);
			let binding = {
				let mut all = lock(&sessions);
				let Some(session) = all.get_mut(&session_id) else {
					return;
				};
				session.exit = Some((code, SystemTime::now()));
				session.binding.take()
			};
			if let Some(binding) = binding
				&& binding.epoch == *lock(&epoch)
			{
				send_json(&writer, proto::FRAME_EXIT, binding.frame_id, &json!({ "code": code }));
			}
		});
	}

	fn pty_attach(&self, id: u32, request: &Value) {
		let Some(session_id) = request.get("session_id").and_then(Value::as_str) else {
			self.send_error(id, "missing session_id");
			return;
		};
		let epoch = *lock(&self.epoch);
		let mut sessions = lock(&self.pty_sessions);
		let Some(session) = sessions.get_mut(session_id) else {
			self.send_error(id, "unknown pty session");
			return;
		};
		if let Some(cols) = request.get("cols").and_then(Value::as_u64) {
			session.cols = cols.clamp(1, u16::MAX as u64) as u16;
		}
		if let Some(rows) = request.get("rows").and_then(Value::as_u64) {
			session.rows = rows.clamp(1, u16::MAX as u64) as u16;
		}
		let winsize = libc::winsize {
			ws_row:    session.rows,
			ws_col:    session.cols,
			ws_xpixel: 0,
			ws_ypixel: 0,
		};
		// SAFETY: the session owns a live PTY master and ioctl only reads
		// winsize.
		unsafe {
			libc::ioctl(session.master.as_raw_fd(), libc::TIOCSWINSZ, &winsize);
		}
		let binding = proto::PtyBinding { epoch, frame_id: id };
		session.binding = Some(binding);
		let replay = session.scrollback.snapshot();
		let exit_code = session.exit.as_ref().map(|exit| exit.0);
		let meta = pty_meta(session_id, session);

		// Keep the session lock until the complete initial sequence is on the
		// wire. The output pump cannot publish live bytes ahead of replay.
		let result = {
			let mut writer = lock(&self.writer);
			write_pty_attach_frames(&mut *writer, id, &meta, &replay, exit_code)
		};
		if (result.is_err() || exit_code.is_some()) && session.binding == Some(binding) {
			session.binding = None;
		}
	}

	fn pty_detach(&self, id: u32, request: &Value) {
		let session_id = request.get("session_id").and_then(Value::as_str);
		let binding = proto::PtyBinding { epoch: *lock(&self.epoch), frame_id: id };
		for (name, session) in lock(&self.pty_sessions).iter_mut() {
			if session_id.is_none_or(|wanted| wanted == name) && session.binding == Some(binding) {
				session.binding = None;
			}
		}
		self.send_resp(id, json!({ "ok": true }));
	}

	fn pty_resize(&self, id: u32, request: &Value) {
		let Some(session_id) = request.get("session_id").and_then(Value::as_str) else {
			self.send_error(id, "missing session_id");
			return;
		};
		let mut sessions = lock(&self.pty_sessions);
		let Some(session) = sessions.get_mut(session_id) else {
			self.send_error(id, "unknown pty session");
			return;
		};
		if let Some(cols) = request.get("cols").and_then(Value::as_u64) {
			session.cols = cols.clamp(1, u16::MAX as u64) as u16;
		}
		if let Some(rows) = request.get("rows").and_then(Value::as_u64) {
			session.rows = rows.clamp(1, u16::MAX as u64) as u16;
		}
		let ws = libc::winsize {
			ws_row:    session.rows,
			ws_col:    session.cols,
			ws_xpixel: 0,
			ws_ypixel: 0,
		};
		// SAFETY: the session owns a live PTY master and ioctl only reads
		// winsize.
		let rc = unsafe { libc::ioctl(session.master.as_raw_fd(), libc::TIOCSWINSZ, &ws) };
		drop(sessions);
		if rc < 0 {
			self.send_error(id, format!("pty resize: {}", io::Error::last_os_error()));
		} else {
			self.send_resp(id, json!({ "ok": true }));
		}
	}

	fn pty_list(&self, id: u32) {
		let mut sessions = lock(&self.pty_sessions);
		sessions.retain(|_, session| {
			session.exit.is_none_or(|(_, exited_at)| {
				exited_at.elapsed().unwrap_or_default() < Duration::from_mins(1)
			})
		});
		let mut list = sessions
			.iter()
			.map(|(name, session)| pty_meta(name, session))
			.collect::<Vec<_>>();
		list.sort_by_key(|session| {
			session
				.get("created_at_unix_millis")
				.and_then(Value::as_u64)
				.unwrap_or_default()
		});
		self.send_resp(id, json!({ "ok": true, "sessions": list }));
	}

	fn pty_close(&self, id: u32, request: &Value) {
		let Some(session_id) = request.get("session_id").and_then(Value::as_str) else {
			self.send_error(id, "missing session_id");
			return;
		};
		let Some(session) = lock(&self.pty_sessions).remove(session_id) else {
			self.send_error(id, "unknown pty session");
			return;
		};
		let exit_code = session.exit.map(|exit| exit.0);
		let _ = signal_process_group(session.pid, libc::SIGKILL);
		if let Some(binding) = session.binding
			&& binding.epoch == *lock(&self.epoch)
		{
			send_json(
				&self.writer,
				proto::FRAME_EXIT,
				binding.frame_id,
				&json!({ "code": exit_code.unwrap_or(-libc::SIGKILL) }),
			);
		}
		self.send_resp(
			id,
			json!({
				"ok": true,
				"session_id": session_id,
				"exit_code": exit_code,
			}),
		);
	}

	fn pty_exec(&self, id: u32, request: &Value) {
		let Some(session_id) = request.get("session_id").and_then(Value::as_str) else {
			self.send_error(id, "missing session_id");
			return;
		};
		let Some(script) = request.get("command").and_then(Value::as_str) else {
			self.send_error(id, "missing command");
			return;
		};
		let (pid, env) = match lock(&self.pty_sessions).get(session_id) {
			Some(session) if session.exit.is_none() => (session.pid, session.env.clone()),
			Some(_) => {
				self.send_error(id, "pty session has exited");
				return;
			},
			None => {
				self.send_error(id, "unknown pty session");
				return;
			},
		};
		let (cwd, environ) = platform::session_context(pid, env);
		let mut command = Command::new("sh");
		command
			.args(["-c", script])
			.stdin(Stdio::null())
			.stdout(Stdio::piped())
			.stderr(Stdio::piped());
		if let Some(cwd) = cwd {
			command.current_dir(cwd);
		}
		command.env_clear();
		command.envs(environ);
		// SAFETY: setsid is async-signal-safe and isolates timeout
		// termination.
		unsafe {
			command.pre_exec(|| {
				if libc::setsid() < 0 {
					Err(io::Error::last_os_error())
				} else {
					Ok(())
				}
			});
		}
		let guard = reaper::spawn_guard();
		let mut child = match command.spawn() {
			Ok(child) => child,
			Err(error) => {
				self.send_error(id, format!("pty_exec spawn: {error}"));
				return;
			},
		};
		guard.track(child.id() as i32);
		drop(guard);
		let stdout = child.stdout.take().unwrap();
		let stderr = child.stderr.take().unwrap();
		let stdout_reader = thread::spawn(move || read_bounded(stdout, proto::PTY_SCROLLBACK_LIMIT));
		let stderr_reader = thread::spawn(move || read_bounded(stderr, proto::PTY_SCROLLBACK_LIMIT));
		let timeout = Duration::from_millis(
			request
				.get("timeout_ms")
				.and_then(Value::as_u64)
				.unwrap_or(60_000),
		);
		let deadline = std::time::Instant::now() + timeout;
		let status = loop {
			match child.try_wait() {
				Ok(Some(status)) => break Ok(status),
				Ok(None) if std::time::Instant::now() < deadline => {
					thread::sleep(Duration::from_millis(10));
				},
				Ok(None) => {
					let _ = signal_process_group(child.id() as i32, libc::SIGKILL);
					break child.wait();
				},
				Err(error) => break Err(error),
			}
		};
		reaper::untrack(child.id() as i32);
		let stdout = stdout_reader.join().unwrap_or_default();
		let stderr = stderr_reader.join().unwrap_or_default();
		match status {
			Ok(status) => self.send_resp(
				id,
				json!({
					"ok": true,
					"stdout": stdout,
					"stderr": stderr,
					"code": status.code().unwrap_or(-1),
				}),
			),
			Err(error) => self.send_error(id, format!("pty_exec wait: {error}")),
		}
	}

	fn start_exec(&self, id: u32, request: &Value) {
		let tty = request.get("tty").and_then(Value::as_bool).unwrap_or(false);

		let cmd = match string_array(request, "cmd") {
			Ok(cmd) if !cmd.is_empty() => cmd,
			Ok(_) => {
				self.send_error(id, "cmd must not be empty");
				return;
			},
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};

		let user = match request.get("user") {
			None | Some(Value::Null) => None,
			Some(spec) => match ExecUser::resolve(spec) {
				Ok(user) => Some(user),
				Err(err) => {
					self.send_error(id, err);
					return;
				},
			},
		};

		let mut command = Command::new(&cmd[0]);
		command.args(&cmd[1..]);
		if let Some(cwd) = request.get("cwd").and_then(Value::as_str) {
			command.current_dir(cwd);
		}
		command.env_clear();
		let mut env = match request.get("env") {
			None | Some(Value::Null) => Vec::new(),
			Some(env) => match env_object(env) {
				Ok(env) => env,
				Err(err) => {
					self.send_error(id, err);
					return;
				},
			},
		};
		if let Some(user) = &user {
			user.default_env(&mut env);
		}
		platform::default_exec_env(&mut env);
		command.envs(env);

		// A tty session runs the child as a session leader whose controlling
		// terminal is the pty slave bound to fd 0/1/2; the parent keeps the
		// master for stdin writes and resize. Non-tty sessions keep separate
		// piped stdin/stdout/stderr exactly as before.
		let mut pty_fds: Option<(OwnedFd, OwnedFd)> = None;
		if tty {
			let (master, slave) = match openpty(None) {
				Ok(pair) => pair,
				Err(err) => {
					self.send_error(id, format!("openpty: {err}"));
					return;
				},
			};
			let (master_fd, slave_fd) = (master.as_raw_fd(), slave.as_raw_fd());
			pty_fds = Some((master, slave));
			// SAFETY: `pre_exec` runs in the child after fork and before
			// exec. The closure only invokes async-signal-safe libc calls to
			// create a new session, attach the controlling tty, duplicate the
			// pty slave onto stdio, and close inherited pty descriptors.
			unsafe {
				command.pre_exec(move || {
					if libc::setsid() < 0 {
						return Err(io::Error::last_os_error());
					}
					if libc::ioctl(slave_fd, libc::TIOCSCTTY as _, 0 as libc::c_int) < 0 {
						return Err(io::Error::last_os_error());
					}
					if libc::dup2(slave_fd, 0) < 0
						|| libc::dup2(slave_fd, 1) < 0
						|| libc::dup2(slave_fd, 2) < 0
					{
						return Err(io::Error::last_os_error());
					}
					if slave_fd > 2 {
						libc::close(slave_fd);
					}
					libc::close(master_fd);
					Ok(())
				});
			}
		} else {
			command
				.stdin(Stdio::piped())
				.stdout(Stdio::piped())
				.stderr(Stdio::piped());
			// SAFETY: `pre_exec` runs in the child after fork and before
			// exec. `setsid` is async-signal-safe and isolates the process
			// group used by later kill requests.
			unsafe {
				command.pre_exec(|| {
					if libc::setsid() < 0 {
						Err(io::Error::last_os_error())
					} else {
						Ok(())
					}
				});
			}
		}

		if let Some(user) = user {
			user.apply(&mut command);
		}

		let guard = reaper::spawn_guard();
		let mut child = match command.spawn() {
			Ok(child) => child,
			Err(err) => {
				self.send_error(id, format!("spawn: {err}"));
				return;
			},
		};

		let pid = child.id() as i32;
		guard.track(pid);
		drop(guard);

		let (stdin, tty_master, joins) = if let Some((master, slave)) = pty_fds {
			// The child holds its own slave reference now; drop the parent's.
			drop(slave);
			let master = File::from(master);
			let reader = match master.try_clone() {
				Ok(reader) => reader,
				Err(err) => {
					let _ = signal_process_group(pid, libc::SIGKILL);
					self.send_error(id, format!("pty clone: {err}"));
					return;
				},
			};
			// Under a tty, stdout and stderr are merged onto the master.
			let join = spawn_stream_thread(self.writer.clone(), id, proto::FRAME_STDOUT, reader);
			(None, Some(master), vec![join])
		} else {
			let stdin = child.stdin.take();
			let stdout = child.stdout.take();
			let stderr = child.stderr.take();
			let mut joins = Vec::new();
			if let Some(stream) = stdout {
				joins.push(spawn_stream_thread(self.writer.clone(), id, proto::FRAME_STDOUT, stream));
			}
			if let Some(stream) = stderr {
				joins.push(spawn_stream_thread(self.writer.clone(), id, proto::FRAME_STDERR, stream));
			}
			(stdin, None, joins)
		};

		lock(&self.sessions).insert(id, Session { pid, stdin, tty_master });

		let sessions = self.sessions.clone();
		let writer = self.writer.clone();
		thread::spawn(move || {
			let status = child.wait();
			let removed = lock(&sessions).remove(&id);
			drop(removed);
			reaper::untrack(pid);

			for join in joins {
				let _ = join.join();
			}

			let payload = match status {
				Ok(status) => {
					let signal = status.signal().map(wire::signal_to_wire);
					let code = status
						.code()
						.unwrap_or_else(|| signal.map_or(-1, |sig| -sig));
					json!({
						 "code": code,
						 "signal": signal,
					})
				},
				Err(err) => json!({
					 "code": -1,
					 "signal": Value::Null,
					 "error": err.to_string(),
				}),
			};
			send_json(&writer, proto::FRAME_EXIT, id, &payload);
		});
	}

	fn handle_stdin(&self, id: u32, payload: &[u8]) {
		if self.handle_pending_write_stdin(id, payload) {
			return;
		}
		let epoch = *lock(&self.epoch);
		let mut pty_sessions = lock(&self.pty_sessions);
		if let Some(session) = pty_sessions
			.values_mut()
			.find(|session| session.binding == Some(proto::PtyBinding { epoch, frame_id: id }))
		{
			if payload.is_empty() {
				session.binding = None;
			} else if let Err(error) = session.master.write_all(payload) {
				drop(pty_sessions);
				self.send_error(id, format!("pty input: {error}"));
			}
			return;
		}
		drop(pty_sessions);

		let mut sessions = lock(&self.sessions);
		let Some(session) = sessions.get_mut(&id) else {
			drop(sessions);
			// An empty payload is an EOF / close-stdin signal. A quick command
			// can exit and have its session removed before the client's EOF
			// arrives, so closing a gone session's stdin is a benign no-op,
			// not an error.
			if !payload.is_empty() {
				self.send_error(id, "unknown stdin session");
			}
			return;
		};

		if session.tty_master.is_some() {
			// PTYs cannot be half-closed like pipes. An empty stdin frame is
			// the protocol EOF marker, so send the terminal EOF character
			// instead of dropping the master fd (the reader clone would keep
			// the pty open and leave shells waiting forever).
			let input: &[u8] = if payload.is_empty() { b"\x04" } else { payload };
			if let Some(master) = session.tty_master.as_mut()
				&& let Err(err) = master.write_all(input)
			{
				if payload.is_empty() {
					return;
				}
				drop(sessions);
				self.send_error(id, format!("tty stdin write: {err}"));
			}
			return;
		}

		if payload.is_empty() {
			session.stdin.take();
			return;
		}

		let Some(stdin) = session.stdin.as_mut() else {
			drop(sessions);
			self.send_error(id, "stdin closed");
			return;
		};

		if let Err(err) = stdin.write_all(payload) {
			drop(sessions);
			self.send_error(id, format!("stdin write: {err}"));
		}
	}

	fn handle_pending_write_stdin(&self, id: u32, payload: &[u8]) -> bool {
		let mut writes = lock(&self.pending_writes);
		let Some(write) = writes.get_mut(&id) else {
			return false;
		};

		if payload.is_empty() {
			let Some(mut finished) = writes.remove(&id) else {
				return true;
			};
			let result = finished.file.flush().map(|()| finished.bytes);
			drop(writes);
			match result {
				Ok(bytes) => self.send_resp(id, json!({"ok": true, "size": bytes})),
				Err(err) => self.send_io_error(id, format!("fs_write flush: {err}"), &err),
			}
			return true;
		}

		match write.file.write_all(payload) {
			Ok(()) => write.bytes += payload.len() as u64,
			Err(err) => {
				writes.remove(&id);
				drop(writes);
				self.send_io_error(id, format!("fs_write: {err}"), &err);
			},
		}
		true
	}

	fn handle_kill(&self, id: u32, payload: &[u8]) {
		// Signal numbers on the wire are Linux numbers.
		let requested = serde_json::from_slice::<Value>(payload)
			.ok()
			.and_then(|value| value.get("signal").and_then(Value::as_i64));
		let signal = match requested {
			Some(signal) if signal > 0 && signal <= i32::MAX as i64 => {
				let Some(native) = wire::signal_from_wire(signal as i32) else {
					self.send_error(id, format!("kill: signal {signal} is not supported"));
					return;
				};
				native
			},
			_ => libc::SIGTERM,
		};

		let pid = { lock(&self.sessions).get(&id).map(|session| session.pid) };
		let Some(pid) = pid else {
			self.send_error(id, "unknown kill session");
			return;
		};

		if let Err(err) = signal_process_group(pid, signal) {
			self.send_error(id, format!("kill: {err}"));
		}
	}

	fn fs_read(&self, id: u32, request: &Value) {
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};

		let mut file = match File::open(&path) {
			Ok(file) => file,
			Err(err) => {
				self.send_io_error(id, format!("fs_read {path}: {err}"), &err);
				return;
			},
		};

		let mut total = 0u64;
		let mut buf = vec![0u8; STREAM_CHUNK];
		loop {
			match file.read(&mut buf) {
				Ok(0) => break,
				Ok(n) => {
					total += n as u64;
					if send_frame(&self.writer, proto::FRAME_STDOUT, id, &buf[..n]).is_err() {
						return;
					}
				},
				Err(err) => {
					self.send_io_error(id, format!("fs_read {path}: {err}"), &err);
					return;
				},
			}
		}
		let _ = send_frame(&self.writer, proto::FRAME_STDOUT, id, &[]);
		self.send_resp(id, json!({"ok": true, "size": total}));
	}

	fn fs_write(&self, id: u32, request: &Value) {
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let mode = request.get("mode").and_then(Value::as_u64).unwrap_or(0o644) as u32;

		let file = match OpenOptions::new()
			.create(true)
			.truncate(true)
			.write(true)
			.mode(mode)
			.open(&path)
		{
			Ok(file) => file,
			Err(err) => {
				self.send_io_error(id, format!("fs_write {path}: {err}"), &err);
				return;
			},
		};

		lock(&self.pending_writes).insert(id, PendingWrite { file, bytes: 0 });
	}

	fn fs_list(&self, id: u32, request: &Value) {
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};

		let entries = match fs::read_dir(&path) {
			Ok(entries) => entries,
			Err(err) => {
				self.send_io_error(id, format!("fs_list {path}: {err}"), &err);
				return;
			},
		};

		let mut result = Vec::new();
		for entry in entries {
			let entry = match entry {
				Ok(entry) => entry,
				Err(err) => {
					self.send_io_error(id, format!("fs_list {path}: {err}"), &err);
					return;
				},
			};
			let metadata = match entry.metadata() {
				Ok(metadata) => metadata,
				Err(err) => {
					self.send_io_error(id, format!("fs_list metadata: {err}"), &err);
					return;
				},
			};
			let name = entry.file_name().to_string_lossy().into_owned();
			result.push(json!({
				 "name": name,
				 "type": file_type(&metadata),
				 "size": metadata.len(),
				 "mode": metadata.mode(),
				 "mtime": metadata.mtime(),
			}));
		}

		self.send_resp(id, json!({"ok": true, "entries": result}));
	}

	fn fs_stat(&self, id: u32, request: &Value) {
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};

		match fs::symlink_metadata(&path) {
			Ok(metadata) => self.send_resp(
				id,
				json!({
					 "ok": true,
					 "type": file_type(&metadata),
					 "size": metadata.len(),
					 "mode": metadata.mode(),
					 "mtime": metadata.mtime(),
				}),
			),
			Err(err) => self.send_io_error(id, format!("fs_stat {path}: {err}"), &err),
		}
	}

	fn fs_mkdir(&self, id: u32, request: &Value) {
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let parents = request
			.get("parents")
			.and_then(Value::as_bool)
			.unwrap_or(true);
		let result = if parents {
			fs::create_dir_all(&path)
		} else {
			fs::create_dir(&path)
		};
		match result {
			Ok(()) => self.send_resp(id, json!({"ok": true})),
			Err(err) => self.send_io_error(id, format!("fs_mkdir {path}: {err}"), &err),
		}
	}

	fn fs_remove(&self, id: u32, request: &Value) {
		let path = match string_field(request, "path") {
			Ok(path) => path,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let recursive = request
			.get("recursive")
			.and_then(Value::as_bool)
			.unwrap_or(false);
		let metadata = match fs::symlink_metadata(&path) {
			Ok(metadata) => metadata,
			Err(err) => {
				self.send_io_error(id, format!("fs_remove {path}: {err}"), &err);
				return;
			},
		};
		let result = if recursive && metadata.is_dir() {
			fs::remove_dir_all(&path)
		} else if metadata.is_dir() {
			fs::remove_dir(&path)
		} else {
			fs::remove_file(&path)
		};
		match result {
			Ok(()) => self.send_resp(id, json!({"ok": true})),
			Err(err) => self.send_io_error(id, format!("fs_remove {path}: {err}"), &err),
		}
	}

	fn net_config(&self, id: u32, request: &Value) {
		let ip = match string_field(request, "ip") {
			Ok(ip) => ip,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let prefix = match request.get("prefix").and_then(Value::as_u64) {
			Some(prefix) if prefix <= 32 => prefix as u8,
			_ => {
				self.send_error(id, "prefix must be 0..=32");
				return;
			},
		};
		let gw = match string_field(request, "gw") {
			Ok(gw) => gw,
			Err(err) => {
				self.send_error(id, err);
				return;
			},
		};
		let dns = match request.get("dns") {
			Some(Value::Array(_)) => match string_array(request, "dns") {
				Ok(dns) => dns,
				Err(err) => {
					self.send_error(id, err);
					return;
				},
			},
			_ => Vec::new(),
		};

		let hostname = request.get("hostname").and_then(Value::as_str);
		match platform::apply_net_config(&ip, prefix, &gw, &dns, hostname) {
			Ok(()) => self.send_resp(id, json!({"ok": true})),
			Err(err) => self.send_error(id, format!("net_config: {err}")),
		}
	}

	fn resize(&self, id: u32, request: &Value) {
		let rows = match request.get("rows").and_then(Value::as_u64) {
			Some(rows) if rows > 0 && u16::try_from(rows).is_ok() => rows as u16,
			_ => {
				self.send_error(id, "rows must be 1..=u16::MAX");
				return;
			},
		};
		let cols = match request.get("cols").and_then(Value::as_u64) {
			Some(cols) if cols > 0 && u16::try_from(cols).is_ok() => cols as u16,
			_ => {
				self.send_error(id, "cols must be 1..=u16::MAX");
				return;
			},
		};

		let ws = libc::winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 };
		let rc = {
			let sessions = lock(&self.sessions);
			let Some(session) = sessions.get(&id) else {
				drop(sessions);
				self.send_error(id, "unknown resize session");
				return;
			};
			let Some(master) = session.tty_master.as_ref() else {
				drop(sessions);
				self.send_error(id, "session has no tty");
				return;
			};
			// SAFETY: `master` stays alive while the sessions lock is held;
			// TIOCSWINSZ reads the provided winsize and updates the pty.
			unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &ws) }
		};
		if rc < 0 {
			self.send_error(id, format!("resize: {}", io::Error::last_os_error()));
		} else {
			self.send_resp(id, json!({"ok": true}));
		}
	}

	fn tcp_probe(&self, id: u32, request: &Value) {
		let port = match request.get("port").and_then(Value::as_u64) {
			Some(port) if port >= 1 && u16::try_from(port).is_ok() => port as u16,
			_ => {
				self.send_error(id, "port must be 1..=65535");
				return;
			},
		};
		let host = request
			.get("host")
			.and_then(Value::as_str)
			.unwrap_or("127.0.0.1");

		let addr = match format!("{host}:{port}").to_socket_addrs() {
			Ok(mut addrs) => {
				if let Some(addr) = addrs.next() {
					addr
				} else {
					self.send_error(id, format!("tcp_probe: cannot resolve {host}:{port}"));
					return;
				}
			},
			Err(err) => {
				self.send_error(id, format!("tcp_probe resolve {host}:{port}: {err}"));
				return;
			},
		};

		// A refused or timed-out connection is a valid `connected: false`,
		// not an error: a closed port is exactly what a readiness probe asks.
		let connected = TcpStream::connect_timeout(&addr, Duration::from_secs(1)).is_ok();
		self.send_resp(id, json!({"ok": true, "connected": connected}));
	}

	pub fn send_resp(&self, id: u32, value: Value) {
		send_json(&self.writer, proto::FRAME_RESP, id, &value);
	}

	pub fn send_error(&self, id: u32, error: impl Into<String>) {
		self.send_resp(id, json!({"ok": false, "error": error.into()}));
	}

	pub fn send_io_error(&self, id: u32, error: impl Into<String>, source: &io::Error) {
		self.send_resp(id, io_error_json(error.into(), source));
	}
}

/// `RESP {ok:false, error, errno?}` for an I/O failure; `errno` is Linux's.
pub fn io_error_json(error: String, source: &io::Error) -> Value {
	match source.raw_os_error() {
		Some(errno) => json!({"ok": false, "error": error, "errno": wire::errno(errno)}),
		None => json!({"ok": false, "error": error}),
	}
}

/// Resolved `exec.user`: credentials applied in the child before exec.
struct ExecUser {
	name:   String,
	uid:    libc::uid_t,
	gid:    libc::gid_t,
	home:   String,
	groups: Vec<libc::gid_t>,
}

impl ExecUser {
	/// Resolve a user name or numeric uid through the guest's NSS
	/// (`/etc/passwd`, `/etc/group`).
	fn resolve(spec: &Value) -> Result<Self, String> {
		let name_or_uid = match spec {
			Value::String(name) => name.clone(),
			Value::Number(uid) => uid.to_string(),
			_ => return Err("user must be a name or uid".to_owned()),
		};
		// SAFETY: getpw* return a pointer into static storage or null; we copy
		// out every field before any other NSS call.
		let entry = unsafe {
			if let Ok(uid) = name_or_uid.parse::<libc::uid_t>() {
				libc::getpwuid(uid)
			} else {
				let name = CString::new(name_or_uid.as_str()).map_err(|_| "user contains nul")?;
				libc::getpwnam(name.as_ptr())
			}
		};
		if entry.is_null() {
			// Numeric ids without a passwd entry still work (like `docker run
			// -u`).
			return match name_or_uid.parse::<libc::uid_t>() {
				Ok(uid) => Ok(Self {
					name: uid.to_string(),
					uid,
					gid: uid,
					home: "/".into(),
					groups: vec![uid],
				}),
				// envd's wording; template builds surface it verbatim (E2B SDK tests match it).
				Err(_) => Err(format!("unauthenticated: invalid username: '{name_or_uid}'")),
			};
		}
		// SAFETY: `entry` is non-null and its strings are nul-terminated.
		let (name, uid, gid, home) = unsafe {
			let entry = &*entry;
			(
				std::ffi::CStr::from_ptr(entry.pw_name)
					.to_string_lossy()
					.into_owned(),
				entry.pw_uid,
				entry.pw_gid,
				std::ffi::CStr::from_ptr(entry.pw_dir)
					.to_string_lossy()
					.into_owned(),
			)
		};
		let c_name = CString::new(name.as_str()).map_err(|_| "user contains nul")?;
		let groups = match os::group_list(&c_name, gid, 256) {
			Ok(groups) if !groups.is_empty() => groups,
			_ => vec![gid],
		};
		Ok(Self { name, uid, gid, home, groups })
	}

	/// Fill `HOME`/`USER`/`LOGNAME` unless the request set them.
	fn default_env(&self, env: &mut Vec<(String, String)>) {
		for (key, value) in [("HOME", &self.home), ("USER", &self.name), ("LOGNAME", &self.name)] {
			if !env.iter().any(|(k, _)| k == key) {
				env.push((key.to_owned(), value.clone()));
			}
		}
	}

	/// Drop privileges in the child (registered after other `pre_exec`
	/// hooks).
	fn apply(self, command: &mut Command) {
		// SAFETY: the closure only makes async-signal-safe credential calls on
		// data prepared before fork.
		unsafe {
			command.pre_exec(move || os::set_credentials(self.uid, self.gid, &self.groups));
		}
	}
}

fn spawn_stream_thread<W, R>(
	writer: SharedWriter<W>,
	id: u32,
	ty: u8,
	mut stream: R,
) -> thread::JoinHandle<()>
where
	W: Write + Send + 'static,
	R: Read + Send + 'static,
{
	thread::spawn(move || {
		let mut buf = vec![0u8; STREAM_CHUNK];
		loop {
			match stream.read(&mut buf) {
				Ok(0) => break,
				Ok(n) => {
					if send_frame(&writer, ty, id, &buf[..n]).is_err() {
						return;
					}
				},
				Err(err) if err.kind() == io::ErrorKind::Interrupted => {},
				Err(_) => break,
			}
		}
		let _ = send_frame(&writer, ty, id, &[]);
	})
}

pub fn send_json<W: Write>(writer: &SharedWriter<W>, ty: u8, id: u32, value: &Value) {
	if let Ok(payload) = serde_json::to_vec(value) {
		let _ = send_frame(writer, ty, id, &payload);
	}
}

fn send_frame<W: Write>(
	writer: &SharedWriter<W>,
	ty: u8,
	id: u32,
	payload: &[u8],
) -> io::Result<()> {
	let mut guard = lock(writer);
	proto::write_frame(&mut *guard, ty, id, payload)?;
	guard.flush()
}

fn write_json_frame<W: Write>(writer: &mut W, ty: u8, id: u32, value: &Value) -> io::Result<()> {
	let payload = serde_json::to_vec(value)
		.map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
	proto::write_frame(writer, ty, id, &payload)
}

fn write_pty_attach_frames<W: Write>(
	writer: &mut W,
	id: u32,
	meta: &Value,
	replay: &[u8],
	exit_code: Option<i32>,
) -> io::Result<()> {
	write_json_frame(writer, proto::FRAME_RESP, id, meta)?;
	if !replay.is_empty() {
		proto::write_frame(writer, proto::FRAME_STDOUT, id, replay)?;
	}
	if let Some(code) = exit_code {
		write_json_frame(writer, proto::FRAME_EXIT, id, &json!({ "code": code }))?;
	}
	writer.flush()
}

fn publish_pty_output<W: Write>(
	sessions: &PtySessions,
	writer: &SharedWriter<W>,
	epoch: &Arc<Mutex<u64>>,
	session_id: &str,
	output: &[u8],
) -> bool {
	let binding = {
		let mut all = lock(sessions);
		let Some(session) = all.get_mut(session_id) else {
			return false;
		};
		session.scrollback.push(output);
		session.binding
	};
	if let Some(binding) = binding
		&& binding.epoch == *lock(epoch)
		&& send_frame(writer, proto::FRAME_STDOUT, binding.frame_id, output).is_err()
	{
		// The host connection died mid-write; unbind so the next attach on a
		// fresh epoch rebinds cleanly.
		if let Some(session) = lock(sessions).get_mut(session_id)
			&& session.binding == Some(binding)
		{
			session.binding = None;
		}
	}
	true
}

pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
	match mutex.lock() {
		Ok(guard) => guard,
		Err(poisoned) => poisoned.into_inner(),
	}
}

/// A new PTY pair `(master, slave)`, both close-on-exec.
fn openpty(mut size: Option<libc::winsize>) -> io::Result<(OwnedFd, OwnedFd)> {
	let mut master = -1;
	let mut slave = -1;
	let size = size
		.as_mut()
		.map_or(std::ptr::null_mut(), std::ptr::from_mut);
	// SAFETY: `openpty` initializes the two out-pointers on success and only
	// reads `size`, which is null or points at a live winsize; name and termios
	// are optional and null.
	let rc = unsafe {
		libc::openpty(&mut master, &mut slave, std::ptr::null_mut(), std::ptr::null_mut(), size)
	};
	if rc < 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: both descriptors are new and owned by nothing else.
	let pair = unsafe { (OwnedFd::from_raw_fd(master), OwnedFd::from_raw_fd(slave)) };
	set_cloexec(pair.0.as_raw_fd())?;
	set_cloexec(pair.1.as_raw_fd())?;
	Ok(pair)
}

fn set_cloexec(fd: libc::c_int) -> io::Result<()> {
	// SAFETY: `fd` is an open descriptor; F_GETFD reads descriptor flags and
	// does not dereference any pointers.
	let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
	if flags < 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: `fd` is an open descriptor; F_SETFD only updates descriptor
	// flags. FD_CLOEXEC prevents pty fds leaking into unrelated execs.
	let rc = unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) };
	if rc < 0 {
		Err(io::Error::last_os_error())
	} else {
		Ok(())
	}
}

fn signal_process_group(pid: i32, signal: i32) -> io::Result<()> {
	// SAFETY: `kill` with a negative pid targets the process group created
	// for this exec session by `setsid`; no pointers are involved.
	let rc = unsafe { libc::kill(-pid, signal) };
	if rc < 0 {
		Err(io::Error::last_os_error())
	} else {
		Ok(())
	}
}

pub fn string_field(value: &Value, field: &str) -> Result<String, String> {
	value
		.get(field)
		.and_then(Value::as_str)
		.map(ToOwned::to_owned)
		.ok_or_else(|| format!("{field} must be a string"))
}

pub fn string_array(value: &Value, field: &str) -> Result<Vec<String>, String> {
	let Some(items) = value.get(field).and_then(Value::as_array) else {
		return Err(format!("{field} must be an array of strings"));
	};
	items
		.iter()
		.map(|item| {
			item
				.as_str()
				.map(ToOwned::to_owned)
				.ok_or_else(|| format!("{field} must be an array of strings"))
		})
		.collect()
}

fn env_object(value: &Value) -> Result<Vec<(String, String)>, String> {
	let Some(object) = value.as_object() else {
		return Err("env must be an object".to_string());
	};
	object
		.iter()
		.map(|(key, value)| {
			value
				.as_str()
				.map(|value| (key.clone(), value.to_string()))
				.ok_or_else(|| "env values must be strings".to_string())
		})
		.collect()
}

fn pty_meta(session_id: &str, session: &PtySessionState) -> Value {
	json!({
		"session_id": session_id,
		"running": session.exit.is_none(),
		"exit_code": session.exit.as_ref().map(|exit| exit.0),
		"cols": session.cols,
		"rows": session.rows,
		"exec": session.exec.as_deref(),
		"created_at_unix_millis": session.created_at,
		"attached_count": u8::from(session.binding.is_some()),
	})
}

fn read_bounded<R: Read>(mut reader: R, limit: usize) -> Vec<u8> {
	let mut output = Vec::new();
	let mut buffer = vec![0u8; STREAM_CHUNK];
	loop {
		match reader.read(&mut buffer) {
			Ok(0) | Err(_) => return output,
			Ok(count) => {
				let remaining = limit.saturating_sub(output.len());
				output.extend_from_slice(&buffer[..count.min(remaining)]);
			},
		}
	}
}
fn file_type(metadata: &fs::Metadata) -> &'static str {
	let ty = metadata.file_type();
	if ty.is_file() {
		"file"
	} else if ty.is_dir() {
		"dir"
	} else if ty.is_symlink() {
		"symlink"
	} else {
		"other"
	}
}

#[cfg(test)]
mod tests {
	use std::{
		os::{fd::OwnedFd, unix::net::UnixStream},
		sync::{Barrier, TryLockError},
	};

	use super::*;

	fn pty_agent(exit_code: Option<i32>) -> (Arc<Agent<File>>, PtySessions, UnixStream) {
		let (writer, reader) = UnixStream::pair().unwrap();
		let writer = File::from(OwnedFd::from(writer));
		let sessions = Arc::new(Mutex::new(HashMap::new()));
		let mut scrollback = proto::Scrollback::new(proto::PTY_SCROLLBACK_LIMIT);
		scrollback.push(b"replay");
		lock(&sessions).insert("session".to_owned(), PtySessionState {
			pid: 1,
			master: File::open("/dev/null").unwrap(),
			cols: 80,
			rows: 24,
			exec: None,
			env: Vec::new(),
			created_at: 1,
			binding: None,
			scrollback,
			exit: exit_code.map(|code| (code, SystemTime::now())),
		});
		let writer = Arc::new(Mutex::new(writer));
		let agent = Arc::new(Agent {
			tunnels: Tunnels::new(writer.clone() as Arc<dyn FrameSink>),
			writer,
			sessions: Arc::new(Mutex::new(HashMap::new())),
			pty_sessions: Arc::clone(&sessions),
			pending_writes: Arc::new(Mutex::new(HashMap::new())),
			epoch: Arc::new(Mutex::new(7)),
		});
		(agent, sessions, reader)
	}

	#[test]
	fn pty_attach_replays_before_retained_exit() {
		let (agent, sessions, mut reader) = pty_agent(Some(23));

		agent.pty_attach(41, &json!({ "session_id": "session" }));

		let meta = proto::read_frame(&mut reader).unwrap().unwrap();
		let replay = proto::read_frame(&mut reader).unwrap().unwrap();
		let exit = proto::read_frame(&mut reader).unwrap().unwrap();
		assert_eq!(meta.ty, proto::FRAME_RESP);
		assert_eq!(replay, Frame {
			ty:      proto::FRAME_STDOUT,
			id:      41,
			payload: b"replay".to_vec(),
		});
		assert_eq!(exit.ty, proto::FRAME_EXIT);
		assert_eq!(serde_json::from_slice::<Value>(&exit.payload).unwrap(), json!({ "code": 23 }));
		assert!(lock(&sessions)["session"].binding.is_none());
	}

	#[test]
	fn pty_attach_blocks_live_output_until_replay_is_published() {
		let (agent, sessions, mut reader) = pty_agent(None);
		let writer_guard = lock(&agent.writer);
		let barrier = Arc::new(Barrier::new(2));
		let attaching = {
			let agent = Arc::clone(&agent);
			let barrier = Arc::clone(&barrier);
			thread::spawn(move || {
				barrier.wait();
				agent.pty_attach(42, &json!({ "session_id": "session" }));
			})
		};
		barrier.wait();
		thread::sleep(Duration::from_millis(20));
		assert!(matches!(sessions.try_lock(), Err(TryLockError::WouldBlock)));

		let publishing = {
			let sessions = Arc::clone(&sessions);
			let writer = Arc::clone(&agent.writer);
			let epoch = Arc::clone(&agent.epoch);
			thread::spawn(move || {
				assert!(publish_pty_output(&sessions, &writer, &epoch, "session", b"live"));
			})
		};
		drop(writer_guard);
		attaching.join().unwrap();
		publishing.join().unwrap();

		let meta = proto::read_frame(&mut reader).unwrap().unwrap();
		let replay = proto::read_frame(&mut reader).unwrap().unwrap();
		let live = proto::read_frame(&mut reader).unwrap().unwrap();
		assert_eq!(meta.ty, proto::FRAME_RESP);
		assert_eq!(replay, Frame {
			ty:      proto::FRAME_STDOUT,
			id:      42,
			payload: b"replay".to_vec(),
		});
		assert_eq!(live, Frame {
			ty:      proto::FRAME_STDOUT,
			id:      42,
			payload: b"live".to_vec(),
		});
	}
}
