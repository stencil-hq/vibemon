//! `vmon vmm --macos-guest …`: the process around one macOS guest.

use std::{
	fs, io,
	path::{Path, PathBuf},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread::{self, JoinHandle},
	time::{Duration, Instant},
};

use clap::Parser;
use flume::{Receiver, RecvTimeoutError};
use serde_json::{Value, json};
use tracing::{info, warn};
use vmon_agent::proto::AGENT_VSOCK_PORT;

use super::{
	bridge::Bridge,
	machine::{GuestStop, Machine, PermissionDenied, Share, Spec},
	net,
};
use crate::{
	config::{LogFormat, parse_log_format},
	control::{self, ApiError, ControlCmd, ControlKind, ControlReply, ControlServer, RunState},
	metrics,
	result::{Result, err},
	virtio::net::user::{SharedFilter, UserNet, filter::Policy},
	vmm::{
		AgentSocket, VmmExit, bind_agent_socket, checked_deadline, deadline_to_unix,
		launch_owner_uid, load_net_filter, open_status_file, run_state_name, snapshot_name_to_path,
		write_final_status,
	},
};

/// Files of a saved guest (`snapshot`, `--restore`). The framework's state file
/// is written last: a directory without it is not a snapshot.
const STATE_FILE: &str = "state.vzvmsave";
const NET_STATE_FILE: &str = "net.state";

/// MAC address of every guest. Each one is alone behind its own user-mode NAT,
/// and a saved guest resumes only with the address it had.
const GUEST_MAC: [u8; 6] = [0x02, 0x76, 0x6d, 0x00, 0x00, 0x01];

/// How often a quiet control loop checks the deadline and the guest.
const TICK: Duration = Duration::from_millis(200);

/// Soft descriptor limit the VMM runs with.
const NOFILE: libc::rlim_t = 4096;

#[derive(Parser)]
#[command(name = "vmon vmm --macos-guest")]
struct Args {
	/// Virtual CPUs
	#[arg(long)]
	cpus:            usize,
	/// Guest memory in MiB
	#[arg(long)]
	mem:             u64,
	/// Writable raw disk image with the macOS installation
	#[arg(long)]
	disk:            PathBuf,
	/// Auxiliary storage (boot loader state) belonging to the disk
	#[arg(long)]
	aux:             PathBuf,
	/// Platform identity JSON (`hardwareModel`, `machineId`); a missing machine
	/// ID is created and saved
	#[arg(long)]
	identity:        PathBuf,
	/// Control socket
	#[arg(long)]
	api_sock:        PathBuf,
	/// Guest agent socket
	#[arg(long)]
	agent_sock:      PathBuf,
	/// Directory that `snapshot` writes named snapshots into
	#[arg(long)]
	snapshot_root:   Option<PathBuf>,
	/// Share a host directory with the guest: `tag:dir[:ro]` (repeatable)
	#[arg(long = "volume", value_parser = parse_share)]
	volumes:         Vec<Share>,
	/// Resume from this snapshot instead of booting
	#[arg(long)]
	restore:         Option<PathBuf>,
	/// Egress policy document; without one no guest starts
	#[arg(long)]
	user_net_policy: PathBuf,
	/// Stop the guest after this many seconds
	#[arg(long)]
	timeout_secs:    Option<u64>,
	/// Log output format
	#[arg(long, value_parser = parse_log_format, default_value = "text")]
	log_format:      LogFormat,
	/// Log filter
	#[arg(long, default_value = "info")]
	log_level:       String,
}

fn parse_share(value: &str) -> std::result::Result<Share, String> {
	let (value, read_only) = value
		.strip_suffix(":ro")
		.map_or((value, false), |value| (value, true));
	match value.split_once(':') {
		Some((tag, dir)) if !tag.is_empty() && dir.starts_with('/') => {
			Ok(Share { tag: tag.to_owned(), dir: dir.into(), read_only })
		},
		_ => Err("expected tag:/absolute/dir[:ro]".to_owned()),
	}
}

/// Raises the soft descriptor limit to [`NOFILE`]: every guest connection
/// through the NAT holds one, and launchd's default of 256 is soon used up.
fn raise_nofile_limit() -> Result<()> {
	let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
	// SAFETY: `limit` points to a valid `rlimit` for libc to fill.
	if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
		return Err(err(format!("getrlimit(RLIMIT_NOFILE): {}", std::io::Error::last_os_error())));
	}
	let target = NOFILE.min(limit.rlim_max);
	if limit.rlim_cur < target {
		limit.rlim_cur = target;
		// SAFETY: `limit` points to a valid `rlimit`; libc copies it.
		if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
			return Err(err(format!("setrlimit(RLIMIT_NOFILE): {}", std::io::Error::last_os_error())));
		}
	}
	Ok(())
}

/// Boots or resumes one macOS guest and serves it until it ends.
pub fn run_cli(args: Vec<String>) -> Result<()> {
	let argv = std::iter::once("vmon vmm --macos-guest".to_owned()).chain(args);
	let args = Args::try_parse_from(argv).map_err(|e| err(e.to_string()))?;
	crate::init_logging(&args.log_level, args.log_format)?;
	raise_nofile_limit()?;

	let launch_uid = launch_owner_uid()?;
	let control = control::bind(args.api_sock.clone(), None, launch_uid)
		.map_err(|e| err(format!("binding control socket {}: {e}", args.api_sock.display())))?;
	let cleanup = control.cleanup_token();
	let mut status = open_status_file(Some(&args.api_sock));
	let result = bind_agent_socket(Some(args.agent_sock.clone()), false, launch_uid)
		.map(|agent| agent.expect("a path was given"))
		.and_then(|agent| {
			let result = serve(&args, control, &agent);
			agent.cleanup();
			result
		});
	cleanup.cleanup();
	let exit = result.as_ref().map_or(VmmExit::Killed, |exit| *exit);
	write_final_status(status.as_mut(), Some(&args.api_sock), exit);
	result.map(drop)
}

/// One running guest as seen by the control socket.
struct Guest<'a> {
	args:     &'a Args,
	machine:  Arc<Machine>,
	net:      Arc<UserNet>,
	filter:   SharedFilter,
	paused:   bool,
	started:  Instant,
	deadline: Option<Instant>,
}

fn serve(args: &Args, control: ControlServer, agent: &AgentSocket) -> Result<VmmExit> {
	let started = Instant::now();
	let deadline = args
		.timeout_secs
		.map(|secs| checked_deadline(started, secs, "--timeout-secs"))
		.transpose()?;
	let filter = load_net_filter(&args.user_net_policy)?;
	let net_state = args
		.restore
		.as_ref()
		.map(|dir| fs::read(dir.join(NET_STATE_FILE)))
		.transpose()
		.map_err(|e| err(format!("reading saved network state: {e}")))?;
	let net = Arc::new(UserNet::new_filtered_with_state(GUEST_MAC, Arc::clone(&filter), net_state)?);

	let stop = Arc::new(AtomicBool::new(false));
	let (wire, net_thread) = net::start(Arc::clone(&net), Arc::clone(&stop))?;
	let machine = Arc::new(Machine::new(Spec {
		cpus:     args.cpus,
		mem_mib:  args.mem,
		disk:     &args.disk,
		aux:      &args.aux,
		identity: &args.identity,
		mac:      GUEST_MAC,
		net:      wire,
		shares:   &args.volumes,
	})?);
	if let Some(dir) = &args.restore {
		machine.restore(&dir.join(STATE_FILE)).map_err(|e| {
			// The node reads the code from this process's last log line.
			if e.is::<PermissionDenied>() {
				err(format!("{}: {e}", PermissionDenied::CODE))
			} else {
				e
			}
		})?;
		machine.resume()?;
		metrics::record_restore_duration(started.elapsed());
	} else {
		machine.start()?;
		metrics::record_boot_duration(started.elapsed());
	}
	info!(restored = args.restore.is_some(), elapsed = ?started.elapsed(), "macOS guest running");

	let bridge = Bridge {
		listener:   agent.listener.try_clone()?,
		launch_uid: agent.launch_uid,
		dial:       {
			let machine = Arc::clone(&machine);
			move || machine.dial(AGENT_VSOCK_PORT)
		},
		stop:       Arc::clone(&stop),
	};
	let bridge = thread::Builder::new()
		.name("vmon-agent-bridge".to_owned())
		.spawn(move || bridge.run())
		.map_err(|e| err(format!("spawning the agent bridge thread: {e}")))?;

	let (tx, commands) = flume::unbounded();
	control.start(tx, None);
	let mut guest =
		Guest { args, machine: Arc::clone(&machine), net, filter, paused: false, started, deadline };
	let exit = guest.control_loop(&commands, &[&bridge, &net_thread]);

	stop.store(true, Ordering::Relaxed);
	let ended = [("agent bridge", bridge.join()), ("guest network", net_thread.join())];
	let stopped = machine.stop();
	for (what, ended) in ended {
		ended
			.map_err(|_| err(format!("the {what} panicked")))?
			.map_err(|e| err(format!("the {what} failed: {e}")))?;
	}
	stopped.map(|()| exit)
}

impl Guest<'_> {
	/// Serves control commands until the guest ends, someone ends it, its
	/// deadline passes, or it loses one of `workers`: a guest without its
	/// network or agent channel must not look like a running one.
	fn control_loop(
		&mut self,
		commands: &Receiver<ControlCmd>,
		workers: &[&JoinHandle<io::Result<()>>],
	) -> VmmExit {
		loop {
			let wait = self
				.deadline
				.map_or(TICK, |deadline| TICK.min(deadline.saturating_duration_since(Instant::now())));
			match commands.recv_timeout(wait) {
				Ok(command) => {
					// `None`: the client gave up waiting, so it must not run.
					if let Some((kind, reply)) = command.start() {
						let quit = matches!(kind, ControlKind::Quit);
						let _ = reply.send(self.handle(kind));
						if quit {
							return VmmExit::Quit;
						}
					}
				},
				Err(RecvTimeoutError::Timeout) => {},
				Err(RecvTimeoutError::Disconnected) => return VmmExit::Killed,
			}
			match self.machine.stops().try_recv() {
				Ok(GuestStop::Shutdown) => return VmmExit::Shutdown,
				Ok(GuestStop::Failed(error)) => {
					warn!("the macOS guest stopped: {error}");
					return VmmExit::Killed;
				},
				Err(_) => {},
			}
			if self
				.deadline
				.is_some_and(|deadline| Instant::now() >= deadline)
			{
				return VmmExit::Timeout;
			}
			if workers.iter().any(|worker| worker.is_finished()) {
				return VmmExit::Killed;
			}
		}
	}

	fn handle(&mut self, kind: ControlKind) -> ControlReply {
		match kind {
			ControlKind::Ping | ControlKind::Quit => Ok(json!({})),
			ControlKind::Info => Ok(self.info()),
			ControlKind::Metrics => Ok(self.metrics()),
			ControlKind::Pause => {
				if !self.paused {
					self.machine.pause().map_err(internal)?;
					self.paused = true;
				}
				Ok(json!({}))
			},
			ControlKind::Resume => {
				if self.paused {
					self.machine.resume().map_err(internal)?;
					self.paused = false;
				}
				Ok(json!({}))
			},
			ControlKind::Snapshot { base: Some(_), .. } => {
				Err(ApiError::bad_request("a macOS guest has no delta snapshots"))
			},
			ControlKind::Snapshot { name, .. } => {
				let dir = snapshot_name_to_path(self.args.snapshot_root.as_deref(), &name)?;
				if !self.paused {
					return Err(ApiError::not_paused("snapshot requires a paused VM"));
				}
				let started = Instant::now();
				self.snapshot(&dir).map_err(|e| {
					if e.is::<PermissionDenied>() {
						ApiError::new(PermissionDenied::CODE, e.to_string())
					} else {
						internal(e)
					}
				})?;
				metrics::record_snapshot(started.elapsed());
				Ok(json!({}))
			},
			ControlKind::DiskSnapshot { .. } => {
				Err(ApiError::bad_request("a macOS guest has no live disk snapshots"))
			},
			ControlKind::Extend { secs } => {
				let deadline = checked_deadline(Instant::now(), secs, "extend params.secs")
					.map_err(|e| ApiError::bad_request(e.to_string()))?;
				self.deadline = Some(deadline);
				Ok(json!({ "deadline_unix": deadline_to_unix(deadline) }))
			},
			ControlKind::RearmOwnerLease { .. } => {
				Err(ApiError::bad_request("a macOS guest has no owner lease"))
			},
			ControlKind::SetNetPolicy { policy } => {
				let policy =
					Policy::from_value(policy).map_err(|e| ApiError::bad_request(e.to_string()))?;
				self.filter.lock().set_policy(policy);
				Ok(json!({}))
			},
		}
	}

	/// Virtio devices of the guest, by the Linux VMM's names for them.
	fn devices(&self) -> Vec<&'static str> {
		let mut devices = vec!["block", "net", "vsock"];
		devices.extend(self.args.volumes.iter().map(|_| "fs"));
		devices
	}

	/// The process counters with the fields of [`Self::info`] on top. The
	/// framework runs the vCPUs, so their counters stay zero.
	fn metrics(&self) -> Value {
		let mut metrics = metrics::snapshot_json();
		if let (Value::Object(metrics), Value::Object(info)) = (&mut metrics, self.info()) {
			metrics.extend(info);
			metrics.insert("device_count".to_owned(), json!(self.devices().len()));
		}
		metrics
	}

	fn info(&self) -> Value {
		let state = if self.paused {
			RunState::Paused
		} else {
			RunState::Running
		};
		json!({
			"cpus": self.args.cpus,
			"mem_mib": self.args.mem,
			"state": run_state_name(state),
			"devices": self.devices(),
			"deadline_unix": self.deadline.map(deadline_to_unix),
			"uptime_ms": self.started.elapsed().as_millis() as u64,
		})
	}

	/// Saves the paused guest into `dir`, durably. The disk is not part of it:
	/// the node keeps the guest's disk beside its snapshot. An older state in
	/// `dir` is deleted first: the guest has written to its disk since, so
	/// resuming that state would corrupt it.
	fn snapshot(&self, dir: &Path) -> Result<()> {
		fs::create_dir_all(dir)?;
		let state = dir.join(STATE_FILE);
		let partial = dir.join("state.partial");
		for stale in [&state, &partial] {
			match fs::remove_file(stale) {
				Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
				_ => {},
			}
		}
		let sync = |path: &Path| fs::File::open(path)?.sync_all();
		let net_state = dir.join(NET_STATE_FILE);
		fs::write(&net_state, self.net.save_state()?)?;
		sync(&net_state)?;
		let save = || -> Result<()> {
			self.machine.save(&partial)?;
			sync(&partial)?;
			fs::rename(&partial, &state)?;
			Ok(())
		};
		// A partial state is as large as the guest's memory: it must not stay.
		save().inspect_err(|_| {
			let _ = fs::remove_file(&partial);
		})?;
		sync(dir)?;
		Ok(())
	}
}

fn internal(error: impl std::fmt::Display) -> ApiError {
	ApiError::internal(error.to_string())
}
