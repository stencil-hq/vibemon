//! VM runtime (ARCHITECTURE.md §8.2).
//!
//! Launches `vmon vmm` children by self-exec, waits for readiness (control
//! `ping`, then GC4 `hello`), and hands out [`Vm`] handles with the control
//! client, the GC4 agent client, and tunnels. Used by the sandbox manager and
//! by template builds.

mod argv;
mod control;

use std::{
	fs,
	io::{self, Read, Seek, SeekFrom},
	os::unix::fs::{DirBuilderExt, PermissionsExt},
	path::{Path, PathBuf},
	pin::Pin,
	process::Stdio,
	sync::{Arc, OnceLock},
	time::Duration,
};

use anyhow::{Context, anyhow, bail};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::{
	net::UnixStream,
	sync::{Semaphore, watch},
	time::Instant,
};
use vmon_cluster::NodeId;

use self::argv::{VmSockets, vmm_argv};
pub use self::control::{ControlClient, VmmError};
use crate::{
	api::GuestInit,
	envd::EnvdClient,
	gc4::{AgentClient, AgentStream, ConnectError},
	macos::{GuestFiles, MacosSlot},
	net::{NetLease, NetManager},
};

/// How long a VMM gets to stop its guest and exit after `quit`, before SIGKILL.
const STOP_GRACE: Duration = Duration::from_secs(5);
/// How long adoption waits for a VMM still writing a snapshot the previous node
/// process asked for.
const ADOPT_BUDGET: Duration = Duration::from_mins(10);

/// The VMM of a macOS guest exited because the framework refused to restore the
/// saved state: macOS hands out its key only while the screen is unlocked.
#[derive(Debug, thiserror::Error)]
#[error("macOS refused to restore the saved guest; the Mac's screen has to be unlocked")]
pub struct RestoreRefused;

/// VMM error code of a save or restore that macOS refused. A refused restore
/// ends the VMM before it can reply, so the code is then in its log.
const MACOS_PERMISSION_DENIED: &str = "macos_permission_denied";

/// How the VM boots.
#[derive(Clone, Debug)]
pub enum Boot {
	/// Direct kernel boot.
	Cold { kernel: PathBuf, initrd: Option<PathBuf>, cmdline: String },
	/// Copy-on-write fork of a snapshot directory (`--fork-from`): a full
	/// snapshot, or a delta whose base is a sibling full snapshot.
	Fork { snapshot: PathBuf },
	/// Restore of a snapshot whose guest RAM is paged in on first touch from
	/// an HTTP page source (`--restore` + `--remote-page-url`, Linux only):
	/// only the snapshot's state file must be local.
	RemotePages { snapshot: PathBuf, pages: RemotePages },
	/// macOS guest (`--macos-guest`, macOS hosts only). It takes no
	/// [`VmSpec::disk`] or GPU.
	Macos(MacosBoot),
}

/// Start of a macOS guest.
#[derive(Clone, Debug)]
pub struct MacosBoot {
	/// The guest's own files.
	pub files:   GuestFiles,
	/// Saved state to resume instead of booting.
	pub restore: Option<PathBuf>,
	/// Held until the VMM process is gone.
	pub slot:    MacosSlot,
}

/// What [`VmRuntime::adopt`] needs for a macOS guest.
#[derive(Debug)]
pub struct AdoptedMacos {
	/// Held until the VMM process is gone; `None` when none was free.
	pub slot: Option<MacosSlot>,
	/// Sets an agent up that restarted unseen ([`Vm::init_on_reconnect`]).
	pub init: GuestInit,
}

/// HTTP page source of a [`Boot::RemotePages`] restore: `GET <url>/<page>`
/// returns the 4 KiB full-image page with that index.
#[derive(Clone, PartialEq, Eq)]
pub struct RemotePages {
	pub url:   String,
	/// Bearer token (passed to the VMM as `VMON_REMOTE_PAGE_TOKEN`).
	pub token: String,
}

impl std::fmt::Debug for RemotePages {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("RemotePages")
			.field("url", &self.url)
			.finish_non_exhaustive()
	}
}

/// Root disk (`/dev/vda`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Disk {
	/// Use the file in place.
	Direct { path: PathBuf, read_only: bool },
	/// Private copy-on-write overlay `path` (must not exist) of the immutable
	/// `base`.
	Overlay { base: PathBuf, path: PathBuf },
	/// Lazily hydrated remote block image (`--rootfs-remote-*`): `overlay`
	/// takes the guest's writes, `cache` the fetched blocks; `index` is the
	/// image's local seek index and `url` its object, pinned to `etag`.
	Remote(RemoteDisk),
}

/// A [`Disk::Remote`] (see `vmm::block_image`).
#[derive(Clone, PartialEq, Eq)]
pub struct RemoteDisk {
	pub overlay: PathBuf,
	pub cache:   PathBuf,
	pub index:   PathBuf,
	/// Object URL; may carry a pre-signed query (not logged).
	pub url:     String,
	/// Quoted strong `ETag` every range response must carry.
	pub etag:    String,
	/// Guest-visible capacity (512-byte multiple).
	pub size:    u64,
}

impl std::fmt::Debug for RemoteDisk {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("RemoteDisk")
			.field("overlay", &self.overlay)
			.field("cache", &self.cache)
			.field("index", &self.index)
			.field("etag", &self.etag)
			.field("size", &self.size)
			.finish_non_exhaustive()
	}
}

/// Host directory shared over virtio-fs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FsShare {
	/// `--fs-tag/--fs-dir` read-only share (at most one per VM).
	ReadOnly { tag: String, dir: PathBuf },
	/// `--volume tag:dir[:ro]` (at most 8 per VM).
	Volume { tag: String, dir: PathBuf, read_only: bool },
}

/// NVIDIA GPU functions passed through to a direct-boot VM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VmGpu {
	/// `/sys/bus/pci/devices/<BDF>` per function (`--vfio-gpu`).
	pub functions: Vec<PathBuf>,
	/// Stable SMBIOS system UUID (`--vm-uuid`, see [`crate::gpu::vm_uuid`]).
	pub vm_uuid:   String,
}

/// Guest NIC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VmNet {
	None,
	/// libslirp user-mode NAT (macOS).
	User,
	/// Host TAP (Linux).
	Tap {
		name: String,
		mac:  String,
	},
}

/// Privilege handling of Linux VMMs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VmmIsolation {
	/// VMM defaults (sandbox on; fine for non-root launches).
	Default,
	/// Root launch dropping to this uid/gid (`--sandbox-uid/--sandbox-gid`).
	DropTo { uid: u32, gid: u32 },
	/// `--no-sandbox` (root launch without a configured sandbox user).
	Disabled,
}

/// Everything needed to start one VMM process.
#[derive(Clone, Debug)]
pub struct VmSpec {
	/// Unique instance name: `[a-z0-9-]`, ≤ 40 bytes; names the run dir.
	pub name:          String,
	pub boot:          Boot,
	/// Ignored on fork (the snapshot fixes it).
	pub vcpus:         u32,
	/// Ignored on fork (the snapshot fixes it).
	pub memory_mb:     u64,
	pub disk:          Option<Disk>,
	pub shares:        Vec<FsShare>,
	pub net:           VmNet,
	/// Enables `snapshot` into `<snapshot_root>/<name>`.
	pub snapshot_root: Option<PathBuf>,
	/// Serial console (VMM stdout), appended. VMM logs go to
	/// `<stem>.vmm.log` beside it.
	pub console_log:   PathBuf,
	/// VMM hard deadline (`--timeout-secs`).
	pub timeout:       Option<Duration>,
	/// Budget for control ping + GC4 hello.
	pub ready_timeout: Duration,
	/// Raw extra `vmon vmm` flags (egress user-net policy).
	pub extra_args:    Vec<String>,
	/// GPU passthrough (cold boots only).
	pub gpu:           Option<VmGpu>,
}

/// How a VMM process ended.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VmExit {
	/// Process exit code (`None` when killed by a signal or unknown).
	pub code:   Option<i32>,
	/// `status.json` reason: `timeout`, `quit`, `shutdown`, `killed`.
	pub reason: Option<String>,
}

/// Construction parameters of [`VmRuntime`].
#[derive(Debug)]
pub struct VmRuntimeConfig {
	/// The `vmon` binary (`current_exe()`), run as `vmon vmm …`.
	pub vmon_bin:         PathBuf,
	/// Parent of the per-VM socket dirs (short path; 0700).
	pub run_dir:          PathBuf,
	/// This node, recorded as the owner of the VMs it launches: other nodes may
	/// share `run_dir`.
	pub node_id:          NodeId,
	/// Concurrent boots allowed.
	pub boot_concurrency: usize,
	pub isolation:        VmmIsolation,
	pub net:              Arc<NetManager>,
}

struct RuntimeInner {
	config: VmRuntimeConfig,
	boot:   Semaphore,
}

/// Launches and adopts VMs. Cheap to clone.
#[derive(Clone)]
pub struct VmRuntime {
	inner: Arc<RuntimeInner>,
}

impl std::fmt::Debug for VmRuntime {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("VmRuntime")
			.field("config", &self.inner.config)
			.finish_non_exhaustive()
	}
}

/// Network attachment for a template-build VM.
#[derive(Debug)]
pub struct BuildNet {
	/// Pass as [`VmSpec::net`].
	pub net:        VmNet,
	/// Pass as [`VmSpec::extra_args`].
	pub extra_args: Vec<String>,
	lease:          NetLease,
}

impl BuildNet {
	/// Pushes the guest's static IPv4 config after boot.
	pub async fn configure(&self, vm: &Vm) -> anyhow::Result<()> {
		vm.agent().net_config(&self.lease.guest_config()).await
	}
}

fn validate_name(name: &str) -> anyhow::Result<()> {
	if name.is_empty()
		|| name.len() > 40
		|| !name
			.bytes()
			.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
	{
		bail!("invalid vm name {name:?}");
	}
	Ok(())
}

/// Creates `dir` (and parents) with mode 0700, tightening an existing dir.
pub(crate) fn private_dir(dir: &Path) -> io::Result<()> {
	fs::DirBuilder::new()
		.recursive(true)
		.mode(0o700)
		.create(dir)?;
	fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
}

/// Last `lines` lines of a log file (for launch errors).
pub(crate) fn log_tail(path: &Path, lines: usize) -> String {
	let Ok(mut file) = fs::File::open(path) else {
		return String::new();
	};
	let len = file.metadata().map_or(0, |m| m.len());
	let _ = file.seek(SeekFrom::Start(len.saturating_sub(16 * 1024)));
	let mut text = String::new();
	let _ = file.read_to_string(&mut text);
	let all: Vec<&str> = text.lines().collect();
	all[all.len().saturating_sub(lines)..].join("\n")
}

fn vmm_log_path(console_log: &Path) -> PathBuf {
	let stem = console_log
		.file_stem()
		.and_then(|s| s.to_str())
		.unwrap_or("console");
	console_log.with_file_name(format!("{stem}.vmm.log"))
}

fn read_status(run_dir: &Path) -> Option<String> {
	let text = fs::read_to_string(run_dir.join("status.json")).ok()?;
	let value: Value = serde_json::from_str(&text).ok()?;
	value
		.get("reason")
		.and_then(Value::as_str)
		.map(str::to_owned)
}

fn pid_alive(pid: u32) -> bool {
	let Ok(pid) = libc::pid_t::try_from(pid) else {
		return false;
	};
	// SAFETY: signal 0 only checks for existence/permission.
	let rc = unsafe { libc::kill(pid, 0) };
	rc == 0 || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn signal(pid: u32, sig: libc::c_int) {
	if let Ok(pid) = libc::pid_t::try_from(pid) {
		// SAFETY: plain kill(2) on a pid we spawned or adopted.
		unsafe { libc::kill(pid, sig) };
	}
}

/// Whether the VMM log, from byte `from` on, says macOS refused a restore.
fn restore_refused(vmm_log: &Path, from: u64) -> bool {
	let mut text = String::new();
	let read = fs::File::open(vmm_log).and_then(|mut file| {
		file.seek(SeekFrom::Start(from))?;
		file.read_to_string(&mut text)
	});
	read.is_ok() && text.contains(MACOS_PERMISSION_DENIED)
}

/// File in a VM's run dir naming the node that launched it.
const OWNER: &str = "owner";

/// Records `node` as the owner of the VM in `run_dir`
/// ([`VmRuntime::end_orphan`]).
pub(crate) fn record_owner(run_dir: &Path, node: NodeId) -> io::Result<()> {
	fs::write(run_dir.join(OWNER), node.to_string())
}

/// The process serving the control socket at `api_sock`, which is that
/// instance's VMM, booted or still booting; `None` when nothing listens.
async fn listener_pid(api_sock: &Path) -> Option<u32> {
	let stream = UnixStream::connect(api_sock).await.ok()?;
	// The peer is certain once it has written (the banner of a booted VMM).
	let _ = tokio::time::timeout(Duration::from_millis(100), stream.readable()).await;
	let pid = u32::try_from(stream.peer_cred().ok()?.pid()?).ok()?;
	// 0 would signal our own process group.
	(pid != 0).then_some(pid)
}

/// SIGKILLs a spawned VMM on drop unless disarmed: a launch abandoned by its
/// caller (a cancelled build drops the future) leaves no [`Vm`] to stop it.
struct KillOnDrop(Option<u32>);

impl Drop for KillOnDrop {
	fn drop(&mut self) {
		if let Some(pid) = self.0 {
			signal(pid, libc::SIGKILL);
		}
	}
}

#[cfg(target_os = "linux")]
fn chown_path(path: &Path, uid: u32, gid: u32) -> io::Result<()> {
	std::os::unix::fs::chown(path, Some(uid), Some(gid))
}

impl VmRuntime {
	/// Creates the runtime; the run dir is created 0700.
	pub fn new(config: VmRuntimeConfig) -> anyhow::Result<Self> {
		private_dir(&config.run_dir)
			.with_context(|| format!("creating run dir {}", config.run_dir.display()))?;
		let boot = Semaphore::new(config.boot_concurrency.max(1));
		Ok(Self { inner: Arc::new(RuntimeInner { config, boot }) })
	}

	/// Network manager shared with the sandbox manager.
	pub fn net(&self) -> &Arc<NetManager> {
		&self.inner.config.net
	}

	/// Socket dir of the VM instance `name`.
	pub fn instance_dir(&self, name: &str) -> PathBuf {
		self.inner.config.run_dir.join(name)
	}

	/// Allocates networking for a template-build VM: unrestricted egress on a
	/// TAP, all but the always-denied ranges on user-mode NAT. `dir` is the
	/// build's directory.
	pub async fn build_network(&self, name: &str, dir: &Path) -> anyhow::Result<BuildNet> {
		validate_name(name)?;
		let net = &self.inner.config.net;
		let extra_args = net.build_filter(&dir.join("net-policy.json"))?;
		let lease = net.acquire_unfiltered().await?;
		Ok(BuildNet { net: lease.vm_net(), extra_args, lease })
	}

	/// Spawns `vmon vmm` for `spec` and waits until both the control socket
	/// and the guest agent answer. On failure the child is killed and the
	/// error carries the console and VMM log tails.
	pub async fn launch(&self, spec: VmSpec) -> anyhow::Result<Vm> {
		validate_name(&spec.name)?;
		let macos_slot = match &spec.boot {
			Boot::Macos(boot) => Some(boot.slot.clone()),
			_ => None,
		};
		let _permit = self
			.inner
			.boot
			.acquire()
			.await
			.map_err(|_| anyhow!("vm runtime is shut down"))?;
		let run_dir = self.instance_dir(&spec.name);
		if run_dir.exists() {
			fs::remove_dir_all(&run_dir)
				.with_context(|| format!("clearing stale run dir {}", run_dir.display()))?;
		}
		private_dir(&run_dir)?;
		record_owner(&run_dir, self.inner.config.node_id)?;
		let api_sock = run_dir.join("api.sock");
		let agent_sock = run_dir.join("agent.sock");
		// The run dir stays root-owned: the VMM binds both sockets and pre-opens
		// `status.json` there before it drops to the sandbox uid, and refuses a
		// socket parent owned by anyone else.
		#[cfg(target_os = "linux")]
		if let VmmIsolation::DropTo { uid, gid } = self.inner.config.isolation {
			match &spec.disk {
				// The dropped VMM opens a writable disk in place (build VMs).
				Some(Disk::Direct { path, read_only: false }) => chown_path(path, uid, gid)?,
				// It creates the private overlay (and a remote disk's cache) beside it.
				Some(Disk::Overlay { path, .. } | Disk::Remote(RemoteDisk { overlay: path, .. })) => {
					if let Some(parent) = path.parent() {
						chown_path(parent, uid, gid)?;
					}
				},
				Some(Disk::Direct { read_only: true, .. }) | None => {},
			}
			if let Some(root) = &spec.snapshot_root {
				chown_path(root, uid, gid)?;
			}
		}
		let args = vmm_argv(
			&spec,
			&VmSockets { api: &api_sock, agent: &agent_sock },
			self.inner.config.isolation,
		);
		if let Some(parent) = spec.console_log.parent() {
			fs::create_dir_all(parent)?;
		}
		let console = fs::OpenOptions::new()
			.create(true)
			.append(true)
			.open(&spec.console_log)?;
		let vmm_log_path = vmm_log_path(&spec.console_log);
		let vmm_log = fs::OpenOptions::new()
			.create(true)
			.append(true)
			.open(&vmm_log_path)?;
		// The log is appended across launches: only this one's part counts.
		let vmm_log_from = vmm_log.metadata()?.len();
		let macos = macos_slot.is_some();
		let restores = matches!(&spec.boot, Boot::Macos(boot) if boot.restore.is_some());
		let started = Instant::now();
		let mut command = tokio::process::Command::new(&self.inner.config.vmon_bin);
		if let Boot::RemotePages { pages, .. } = &spec.boot {
			command.env("VMON_REMOTE_PAGE_TOKEN", &pages.token);
		}
		let mut child = command
			.arg("vmm")
			.args(&args)
			.stdin(Stdio::null())
			.stdout(console)
			.stderr(vmm_log)
			// VMMs outlive a node restart (restart recovery adopts them).
			.process_group(0)
			.kill_on_drop(false)
			.spawn()
			.with_context(|| format!("spawning {} vmm", self.inner.config.vmon_bin.display()))?;
		let pid = child
			.id()
			.ok_or_else(|| anyhow!("vmm exited immediately"))?;
		let (exit_tx, exit_rx) = watch::channel(None);
		let status_dir = run_dir.clone();
		tokio::spawn(async move {
			let status = child.wait().await;
			drop(macos_slot);
			let exit =
				VmExit { code: status.ok().and_then(|s| s.code()), reason: read_status(&status_dir) };
			let _ = exit_tx.send(Some(exit));
		});
		let mut abandoned = KillOnDrop(Some(pid));
		let control = ControlClient::new(api_sock);
		let ready = wait_ready(&control, &agent_sock, &exit_rx, spec.ready_timeout).await;
		match ready {
			Ok(agent) => {
				abandoned.0 = None;
				tracing::debug!(vm = %spec.name, pid, elapsed_ms = started.elapsed().as_millis() as u64, "vm ready");
				Ok(Vm::new(
					spec.name,
					pid,
					run_dir,
					control,
					agent,
					agent_sock,
					exit_rx,
					spec.console_log,
				))
			},
			Err(error) => {
				let mut exit_rx = exit_rx;
				// A macOS VMM that got as far as serving stops its guest itself
				// (see [`Vm::stop_macos`]).
				if macos
					&& exit_rx.borrow().is_none()
					&& control.call("quit", json!({}), STOP_GRACE).await.is_ok()
				{
					let _ = tokio::time::timeout(STOP_GRACE, exit_rx.wait_for(Option::is_some)).await;
				}
				if exit_rx.borrow().is_none() {
					signal(pid, libc::SIGKILL);
					let _ =
						tokio::time::timeout(Duration::from_secs(5), exit_rx.wait_for(Option::is_some))
							.await;
				}
				abandoned.0 = None;
				if restores && restore_refused(&vmm_log_path, vmm_log_from) {
					tracing::warn!(vm = %spec.name, "macOS refused to restore the saved guest");
					return Err(RestoreRefused.into());
				}
				let console = log_tail(&spec.console_log, 20);
				let vmm = log_tail(&vmm_log_path, 10);
				Err(error.context(format!(
					"vm {} failed to start\n--- console ---\n{console}\n--- vmm ---\n{vmm}",
					spec.name
				)))
			},
		}
	}

	/// Re-attaches to a live VMM left by a previous node process (restart
	/// recovery): verifies that `pid` still serves the control socket, resumes
	/// the guest, and reconnects the agent with a fresh epoch. The agent of a
	/// macOS guest is reached by the first [`Vm::agent_connected`] instead.
	pub async fn adopt(
		&self,
		name: &str,
		pid: u32,
		console_log: PathBuf,
		macos: Option<AdoptedMacos>,
	) -> anyhow::Result<Vm> {
		validate_name(name)?;
		let run_dir = self.instance_dir(name);
		let api_sock = run_dir.join("api.sock");
		// The recorded PID is ours only while it serves this instance's socket:
		// after a host reboot it may be any process's.
		if listener_pid(&api_sock).await != Some(pid) {
			bail!("vmm pid {pid} is gone");
		}
		let control = ControlClient::new(api_sock);
		// A node that died mid-pause or mid-snapshot left the vCPUs paused, and
		// the agent of a paused guest never answers: resume (idempotent). A VMM
		// still writing the snapshot answers `busy` until it is done.
		let deadline = Instant::now() + ADOPT_BUDGET;
		while let Err(error) = control
			.call("resume", json!({}), deadline.saturating_duration_since(Instant::now()))
			.await
		{
			if !VmmError::has_code(&error, "busy") || Instant::now() >= deadline {
				return Err(error);
			}
		}
		let agent_sock = run_dir.join("agent.sock");
		// A macOS guest can reboot while its VMM runs on, and is then without an
		// agent for minutes: the VMM alone proves that the guest is there.
		let agent = if macos.is_some() {
			AgentClient::closed()
		} else {
			AgentClient::connect(&agent_sock, Duration::from_secs(10)).await?
		};
		let (macos_slot, init) = macos.map_or((None, None), |macos| (macos.slot, Some(macos.init)));
		let (exit_tx, exit_rx) = watch::channel(None);
		let status_dir = run_dir.clone();
		tokio::spawn(async move {
			while pid_alive(pid) {
				tokio::time::sleep(Duration::from_millis(500)).await;
			}
			drop(macos_slot);
			let _ = exit_tx.send(Some(VmExit { code: None, reason: read_status(&status_dir) }));
		});
		let vm =
			Vm::new(name.to_owned(), pid, run_dir, control, agent, agent_sock, exit_rx, console_log);
		if let Some(init) = init {
			vm.init_on_reconnect(init);
		}
		Ok(vm)
	}

	/// Ends the VMM of instance `name` that a previous process of this node left
	/// running, if one still serves its control socket, and returns once it no
	/// longer does. Another node's VM of that name goes on: a create this node
	/// failed may have succeeded there, as may the resume of a sandbox it still
	/// has paused.
	pub async fn end_orphan(&self, name: &str) {
		let run_dir = self.instance_dir(name);
		let ours = fs::read_to_string(run_dir.join(OWNER))
			.is_ok_and(|owner| owner.parse() == Ok(self.inner.config.node_id));
		if ours && let Some(pid) = listener_pid(&run_dir.join("api.sock")).await {
			self.end(name, pid).await;
		}
	}

	/// [`Self::end_orphan`] of the VMM recorded as `pid`, whether or not its
	/// owner was (older nodes did not); `false` when that is gone.
	pub async fn end_recorded(&self, name: &str, pid: u32) -> bool {
		let serves = listener_pid(&self.instance_dir(name).join("api.sock")).await == Some(pid);
		if serves {
			self.end(name, pid).await;
		}
		serves
	}

	/// Ends the VMM `pid`, which serves instance `name`.
	async fn end(&self, name: &str, pid: u32) {
		let api_sock = self.instance_dir(name).join("api.sock");
		let gone = async || {
			while listener_pid(&api_sock).await == Some(pid) {
				tokio::time::sleep(Duration::from_millis(50)).await;
			}
		};
		// A booted VMM stops its guest on `quit`; one still booting does not
		// serve it in time.
		let quit = async {
			ControlClient::new(api_sock.clone()).quit().await?;
			gone().await;
			anyhow::Ok(())
		};
		let quit = tokio::time::timeout(STOP_GRACE, quit).await;
		if !matches!(quit, Ok(Ok(()))) && listener_pid(&api_sock).await == Some(pid) {
			signal(pid, libc::SIGKILL);
			gone().await;
		}
		tracing::info!(vm = name, pid, "ended the VM of a previous node process");
	}
}

async fn wait_ready(
	control: &ControlClient,
	agent_sock: &Path,
	exit: &watch::Receiver<Option<VmExit>>,
	timeout: Duration,
) -> anyhow::Result<AgentClient> {
	let deadline = Instant::now() + timeout;
	loop {
		let exited = exit.borrow().clone();
		if let Some(exit) = exited {
			bail!("vmm exited during startup (code {:?}, reason {:?})", exit.code, exit.reason);
		}
		if control.path().exists() && control.ping().await.is_ok() {
			break;
		}
		if Instant::now() >= deadline {
			bail!("vmm control socket did not come up within {timeout:?}");
		}
		tokio::time::sleep(Duration::from_millis(2)).await;
	}
	let remaining = deadline
		.saturating_duration_since(Instant::now())
		.max(Duration::from_millis(100));
	let mut exit = exit.clone();
	tokio::select! {
		agent = AgentClient::connect(agent_sock, remaining) => agent,
		_ = exit.wait_for(Option::is_some) => bail!("vmm exited before the guest agent answered"),
	}
}

struct VmInner {
	name:        String,
	pid:         u32,
	run_dir:     PathBuf,
	control:     ControlClient,
	agent:       Mutex<AgentClient>,
	/// Held while a dropped agent connection is replaced.
	replacing:   tokio::sync::Mutex<()>,
	/// Sets up the agent behind a replacement ([`Vm::init_on_reconnect`]).
	init:        OnceLock<GuestInit>,
	agent_sock:  PathBuf,
	exit:        watch::Receiver<Option<VmExit>>,
	console_log: PathBuf,
}

/// Handle to one running VMM. Cheap to clone; dropping it does not stop the VM.
#[derive(Clone)]
pub struct Vm {
	inner:       Arc<VmInner>,
	/// Set on the handle `/init` goes through: the replacement connection that
	/// no other handle sees yet.
	unpublished: Option<AgentClient>,
}

impl std::fmt::Debug for Vm {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("Vm")
			.field("name", &self.inner.name)
			.field("pid", &self.inner.pid)
			.finish_non_exhaustive()
	}
}

impl Vm {
	fn new(
		name: String,
		pid: u32,
		run_dir: PathBuf,
		control: ControlClient,
		agent: AgentClient,
		agent_sock: PathBuf,
		exit: watch::Receiver<Option<VmExit>>,
		console_log: PathBuf,
	) -> Self {
		Self {
			inner:       Arc::new(VmInner {
				name,
				pid,
				run_dir,
				control,
				agent: Mutex::new(agent),
				replacing: tokio::sync::Mutex::default(),
				init: OnceLock::new(),
				agent_sock,
				exit,
				console_log,
			}),
			unpublished: None,
		}
	}

	/// Instance name.
	pub fn name(&self) -> &str {
		&self.inner.name
	}

	/// VMM process id.
	pub fn pid(&self) -> u32 {
		self.inner.pid
	}

	/// Per-VM socket directory.
	pub fn run_dir(&self) -> &Path {
		&self.inner.run_dir
	}

	/// Serial console log path.
	pub fn console_log(&self) -> &Path {
		&self.inner.console_log
	}

	/// Control-socket client.
	pub fn control(&self) -> &ControlClient {
		&self.inner.control
	}

	/// Current GC4 connection.
	pub fn agent(&self) -> AgentClient {
		self.inner.agent.lock().clone()
	}

	/// The current GC4 connection, reconnecting (new epoch) if it dropped.
	pub async fn agent_connected(&self) -> anyhow::Result<AgentClient> {
		if let Some(agent) = &self.unpublished {
			return Ok(agent.clone());
		}
		let current = self.agent();
		if !current.is_closed() {
			return Ok(current);
		}
		let _replacing = self.inner.replacing.lock().await;
		// Another caller may have replaced it while this one waited.
		let current = self.agent();
		if !current.is_closed() {
			return Ok(current);
		}
		let agent = AgentClient::connect(&self.inner.agent_sock, Duration::from_secs(10)).await?;
		if let Some(init) = self.inner.init.get() {
			self.set_up_over(agent.clone(), init).await?;
		}
		*self.inner.agent.lock() = agent.clone();
		Ok(agent)
	}

	/// Sends envd `/init` over `agent` if it needs one. Boxed: it tunnels
	/// through [`Self::agent_connected`].
	fn set_up_over<'a>(
		&self,
		agent: AgentClient,
		init: &'a GuestInit,
	) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>> {
		let vm = Self { inner: Arc::clone(&self.inner), unpublished: Some(agent) };
		Box::pin(async move {
			let envd = EnvdClient::with_token(vm, &init.envd_access_token);
			let set_up = async {
				if envd.needs_init().await? {
					envd.init(init).await?;
				}
				anyhow::Ok(())
			};
			set_up
				.await
				.context("setting up the agent behind a new connection")
		})
	}

	/// Makes every later replacement of the agent connection set the agent up
	/// with `init` before anything else uses it, and fail if that fails. For
	/// macOS guests, which outlive their agent (guest reboot, agent restart); a
	/// new agent has nothing an earlier `/init` gave. One that is still set up
	/// keeps what it has: `init` can lack env vars it was given
	/// ([`VmRuntime::adopt`]).
	pub fn init_on_reconnect(&self, init: GuestInit) {
		let _ = self.inner.init.set(init);
	}

	/// Whether the VMM process has exited.
	pub fn exited(&self) -> Option<VmExit> {
		self.inner.exit.borrow().clone()
	}

	/// Opens a byte stream to guest `127.0.0.1:port`.
	pub async fn tcp_connect(&self, port: u16) -> Result<AgentStream, ConnectError> {
		let agent = self
			.agent_connected()
			.await
			.map_err(|e| ConnectError::Failed(e.to_string()))?;
		agent.tcp_connect(port).await
	}

	/// Pauses vCPUs and devices.
	pub async fn pause(&self) -> anyhow::Result<()> {
		self.inner.control.pause().await
	}

	/// Resumes a paused VM.
	pub async fn resume(&self) -> anyhow::Result<()> {
		self.inner.control.resume().await
	}

	/// Writes a full snapshot to `<snapshot_root>/<name>` (VM must be paused).
	pub async fn snapshot(&self, name: &str) -> anyhow::Result<()> {
		self.inner.control.snapshot(name).await
	}

	/// Writes `<snapshot_root>/<name>` as a delta against the sibling full
	/// snapshot `<snapshot_root>/<base>` (VM must be paused).
	pub async fn snapshot_delta(&self, name: &str, base: &str) -> anyhow::Result<()> {
		self.inner.control.snapshot_delta(name, base).await
	}

	/// Asks the VMM to exit (does not wait).
	pub async fn quit(&self) -> anyhow::Result<()> {
		self.inner.control.quit().await
	}

	/// Waits for the VMM process to exit.
	pub async fn wait(&self) -> VmExit {
		let mut exit = self.inner.exit.clone();
		match exit.wait_for(Option::is_some).await {
			Ok(exit) => exit.clone().unwrap_or_default(),
			Err(_) => VmExit::default(),
		}
	}

	/// `quit`, wait up to `grace`, then SIGKILL.
	pub async fn shutdown(&self, grace: Duration) -> VmExit {
		if self.exited().is_none() {
			if let Err(error) = self.quit().await {
				tracing::debug!(vm = %self.name(), %error, "vmm quit failed; killing");
			}
			if let Ok(exit) = tokio::time::timeout(grace, self.wait()).await {
				return exit;
			}
		}
		self.kill().await
	}

	/// SIGKILLs the VMM without waiting for it to exit (see [`Self::wait`]).
	pub fn terminate(&self) {
		if self.exited().is_none() {
			signal(self.inner.pid, libc::SIGKILL);
		}
	}

	/// SIGKILLs the VMM and waits for it.
	pub async fn kill(&self) -> VmExit {
		self.terminate();
		self.wait().await
	}

	/// Ends a macOS VM. The VMM stops its guest before it exits, so that Apple's
	/// VM process, which holds the guest, is gone once the VMM is reaped and its
	/// slot free. SIGKILL if that takes longer than a few seconds.
	pub async fn stop_macos(&self) -> VmExit {
		match tokio::time::timeout(STOP_GRACE, self.shutdown(STOP_GRACE)).await {
			Ok(exit) => exit,
			Err(_) => self.kill().await,
		}
	}
}

#[cfg(test)]
mod tests {
	use tokio::sync::mpsc;

	use super::*;

	/// Only what this launch logged counts: the file is appended across them.
	#[test]
	fn a_refused_restore_is_read_from_this_launchs_log() {
		let dir = tempfile::tempdir().unwrap();
		let log = dir.path().join("console.vmm.log");
		let refused = "vmon: error: macos_permission_denied: restoring the macOS guest failed\n";
		fs::write(&log, refused).unwrap();
		assert!(restore_refused(&log, 0));
		let earlier = refused.len() as u64;
		let other = "vmon: error: restoring the macOS guest failed: Creating the file failed with \
		             error “Permission denied”. (VZErrorDomain 12)\n";
		fs::write(&log, format!("{refused}{other}")).unwrap();
		assert!(!restore_refused(&log, earlier));
	}

	#[test]
	fn names_are_restricted_to_short_path_safe_tokens() {
		assert!(validate_name("isbx0123456789abcdefgh").is_ok());
		assert!(validate_name("build-1-steps").is_ok());
		for bad in ["", "Up", "a/b", "..", "a b", &"x".repeat(41)] {
			assert!(validate_name(bad).is_err(), "{bad:?} must be rejected");
		}
	}

	#[test]
	fn log_tail_returns_last_lines_only() {
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join("console.log");
		fs::write(
			&path,
			(0..100)
				.map(|i| format!("line {i}"))
				.collect::<Vec<_>>()
				.join("\n"),
		)
		.unwrap();
		assert_eq!(log_tail(&path, 2), "line 98\nline 99");
		assert_eq!(log_tail(&dir.path().join("missing"), 2), "");
		assert_eq!(vmm_log_path(&path), dir.path().join("console.vmm.log"));
	}

	/// A guest agent on `listener` whose envd answers `GET /envs` with the
	/// status `envs` and anything else with 204. Reports the requests envd got.
	async fn stub_guest(
		listener: tokio::net::UnixListener,
		envs: &str,
		requests: mpsc::UnboundedSender<String>,
	) {
		use tokio::io::{AsyncReadExt, AsyncWriteExt};
		use vmon_agent::proto::{self, Op};
		let (mut stream, _) = listener.accept().await.unwrap();
		let mut header = [0u8; proto::HEADER_LEN];
		while stream.read_exact(&mut header).await.is_ok() {
			if header == proto::SYNC {
				continue;
			}
			let len = u32::from_le_bytes(header[..4].try_into().unwrap());
			let mut payload = vec![0; len as usize];
			stream.read_exact(&mut payload).await.unwrap();
			let (ty, reply) = match header[4] {
				proto::FRAME_REQ => {
					let req: Value = serde_json::from_slice(&payload).unwrap();
					let reply = match serde_json::from_value::<Op>(req["op"].clone()).unwrap() {
						Op::Hello => json!({ "ok": true, "epoch": req["epoch"] }),
						Op::TcpConnect => json!({ "ok": true, "window": 65536 }),
						op => panic!("unexpected {op:?}"),
					};
					(proto::FRAME_RESP, reply.to_string())
				},
				proto::FRAME_DATA => {
					let text = String::from_utf8(payload).unwrap();
					// A body that comes after its head is not a request.
					let Some((request, _)) = text.split_once(" HTTP/1.1\r\n") else {
						continue;
					};
					requests.send(request.to_owned()).unwrap();
					let status = if request == "GET /envs" {
						envs
					} else {
						"204 No Content"
					};
					(proto::FRAME_DATA, format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n"))
				},
				_ => continue,
			};
			let mut frame = u32::try_from(reply.len()).unwrap().to_le_bytes().to_vec();
			frame.push(ty);
			frame.extend_from_slice(&header[5..]);
			frame.extend_from_slice(reply.as_bytes());
			stream.write_all(&frame).await.unwrap();
		}
	}

	/// A repeated `/init` would take env vars from an agent that never
	/// restarted, and one that is left out leaves a restarted agent closed.
	#[tokio::test]
	async fn an_agent_is_set_up_again_only_when_it_restarted() {
		for (envs, expected, connected) in [
			("401 Unauthorized", &["GET /envs", "POST /init"][..], true),
			("200 OK", &["GET /envs"], true),
			// Uncertain: decided again on the next use.
			("503 Service Unavailable", &["GET /envs"], false),
		] {
			let dir = tempfile::tempdir().unwrap();
			let agent_sock = dir.path().join("agent.sock");
			let listener = tokio::net::UnixListener::bind(&agent_sock).unwrap();
			let (requests, mut seen) = mpsc::unbounded_channel();
			let guest = tokio::spawn(stub_guest(listener, envs, requests));
			let vm = Vm::new(
				"adopted".into(),
				std::process::id(),
				dir.path().to_owned(),
				ControlClient::new(dir.path().join("api.sock")),
				AgentClient::closed(),
				agent_sock,
				watch::channel(None).1,
				dir.path().join("console.log"),
			);
			vm.init_on_reconnect(GuestInit {
				env_vars:          std::collections::BTreeMap::new(),
				envd_access_token: "token".into(),
				default_user:      None,
				default_workdir:   None,
				sandbox_id:        "isbx".into(),
				template_id:       "tpl".into(),
				ca_bundle:         None,
			});

			assert_eq!(vm.agent_connected().await.is_ok(), connected, "{envs}");
			assert_eq!(vm.agent().is_closed(), !connected, "{envs}");
			guest.abort();
			let _ = guest.await;
			let mut got = Vec::new();
			while let Some(request) = seen.recv().await {
				got.push(request);
			}
			assert_eq!(got, expected, "{envs}");
		}
	}

	#[tokio::test]
	async fn abandoned_launch_kills_the_vmm() {
		let dir = tempfile::tempdir().unwrap();
		// A stand-in VMM that records its pid and never becomes ready.
		let pid_file = dir.path().join("pid");
		let fake = dir.path().join("vmon");
		fs::write(&fake, format!("#!/bin/sh\necho $$ > '{}'\nexec sleep 60\n", pid_file.display()))
			.unwrap();
		fs::set_permissions(&fake, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
		let runtime = VmRuntime::new(VmRuntimeConfig {
			vmon_bin:         fake,
			node_id:          NodeId(1),
			run_dir:          dir.path().join("run"),
			boot_concurrency: 1,
			isolation:        VmmIsolation::Default,
			net:              NetManager::new(crate::net::NetMode::Auto, "172.20.0.0/16", None, &[])
				.unwrap(),
		})
		.unwrap();
		let spec = VmSpec {
			name:          "abandoned".into(),
			boot:          Boot::Cold {
				kernel:  dir.path().join("kernel"),
				initrd:  None,
				cmdline: String::new(),
			},
			vcpus:         1,
			memory_mb:     128,
			disk:          None,
			shares:        Vec::new(),
			net:           VmNet::None,
			snapshot_root: None,
			console_log:   dir.path().join("console.log"),
			timeout:       None,
			ready_timeout: Duration::from_mins(1),
			extra_args:    Vec::new(),
			gpu:           None,
		};
		// The caller gives up while the VMM boots (a cancelled build), which
		// drops the launch future.
		let pid = tokio::select! {
			result = runtime.launch(spec) => panic!("launch returned: {:?}", result.err()),
			pid = async {
				loop {
					if let Some(pid) = fs::read_to_string(&pid_file)
						.ok()
						.and_then(|text| text.trim().parse::<u32>().ok())
					{
						break pid;
					}
					tokio::time::sleep(Duration::from_millis(10)).await;
				}
			} => pid,
		};
		let deadline = Instant::now() + Duration::from_secs(5);
		while pid_alive(pid) && Instant::now() < deadline {
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
		let alive = pid_alive(pid);
		if alive {
			signal(pid, libc::SIGKILL);
		}
		assert!(!alive, "the abandoned VMM is killed");
	}
}
