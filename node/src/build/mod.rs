//! Template builds on the node (ARCHITECTURE.md §8.6) and artifact
//! availability for sandbox creation.
//!
//! [`Builder`] owns the build registry (status, logs, cancellation), the
//! bounded build concurrency, the OCI client, the step cache, and the
//! [`ArtifactStore`]. Builds run in VMs launched through [`VmRuntime`]; see
//! [`pipeline`] for the phases. [`Builder::ensure`] makes a build's artifacts
//! usable locally for the sandbox manager's create (peer fetch + snapshot
//! regeneration).

pub mod cache;
#[cfg(test)]
mod e2e;
pub mod log;
mod macos;
mod pipeline;
pub mod provision;
pub mod routes;
pub mod steps;

use std::{
	collections::HashMap,
	path::{Path, PathBuf},
	pin::Pin,
	sync::{
		Arc,
		atomic::{AtomicU32, Ordering},
	},
	time::Instant,
};

use anyhow::{Context, Result, bail};
use parking_lot::Mutex;
use tokio::sync::{OnceCell, Semaphore};
use tokio_util::sync::CancellationToken;
use vmon_cluster::NodeId;

use self::{cache::StepCache, log::BuildLog};
pub use self::{
	pipeline::{ServiceLog, start_service},
	routes::routes,
};
use crate::{
	api::{ArtifactInfo, BuildReason, BuildState, BuildStatus, GuestOs, StartBuild},
	artifacts::{ArtifactStore, BUILD_LOG, HostIdentity},
	macos::MacosBuilds,
	oci::{OciClient, sha256_digest},
	vm::VmRuntime,
};

/// Static configuration of the node's builder.
#[derive(Clone, Debug)]
pub struct BuildConfig {
	/// Node data dir (`builds/`, `cache/` live below it).
	pub data_dir:        PathBuf,
	pub node_id:         NodeId,
	/// `aarch64` | `x86_64`.
	pub arch:            String,
	/// `kvm` | `hvf` | `whp`.
	pub backend:         String,
	/// Snapshot-compatibility key (`vmon vmm --print-cpu-baseline`).
	pub cpu_baseline:    String,
	/// envd version reported by templates built here.
	pub envd_version:    String,
	/// Guest kernel image.
	pub kernel:          PathBuf,
	/// Static Linux `vmon-agent` for the guest arch.
	pub agent_binary:    PathBuf,
	/// Concurrent Linux builds on this node; macOS builds are limited by the
	/// VM slots instead.
	pub max_parallel:    usize,
	/// Disk the step cache may occupy, in MiB.
	pub step_cache_mb:   u64,
	/// Cluster secret (peer artifact and file-context fetches).
	pub secret:          String,
	pub http:            reqwest::Client,
	/// Docker Hub pull-through mirror API base (`https://mirror.gcr.io`).
	pub registry_mirror: Option<String>,
	/// Operator object store: committed builds are published there and
	/// fetched from there when no peer holds them.
	pub object_store:    Option<vmon_cloud::s3::S3Client>,
	/// Builds of macOS guests.
	pub macos:           MacosBuilds,
}

/// Builds templates and provides artifacts. Cheap to clone.
#[derive(Clone)]
pub struct Builder {
	inner: Arc<Inner>,
}

impl std::fmt::Debug for Builder {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("Builder")
			.field("config", &self.inner.config)
			.finish_non_exhaustive()
	}
}

struct Inner {
	config:      BuildConfig,
	vms:         VmRuntime,
	store:       ArtifactStore,
	oci:         OciClient,
	cache:       StepCache,
	builds:      Mutex<HashMap<String, Arc<BuildHandle>>>,
	permits:     Semaphore,
	running:     AtomicU32,
	guest_agent: OnceCell<GuestAgent>,
	initramfs:   OnceCell<PathBuf>,
}

/// A guest agent binary and its digest. The file may be replaced at any time
/// (an upgrade), so the bytes that were hashed are the ones to install.
struct GuestAgent {
	binary: Vec<u8>,
	digest: String,
}

impl GuestAgent {
	async fn read(path: &Path) -> Result<Self> {
		let binary = tokio::fs::read(path)
			.await
			.with_context(|| format!("reading the guest agent {}", path.display()))?;
		let digest = sha256_digest(&binary);
		Ok(Self { binary, digest })
	}
}

/// A build in the `building` state ([`Builder::building`]).
struct Building<'a>(&'a AtomicU32);

impl Drop for Building<'_> {
	fn drop(&mut self) {
		self.0.fetch_sub(1, Ordering::Relaxed);
	}
}

/// Peers a build fetches from, as cluster URLs: the API handler resolves the
/// request's node ids (`StartBuild::file_sources`, `BuildBase::Build::sources`)
/// through this node's view of the cluster.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sources {
	/// Holders of the uploaded file contexts.
	pub files:  Vec<String>,
	/// Holders of the `fromTemplate` parent build.
	pub parent: Vec<String>,
}

/// One build known to this process.
struct BuildHandle {
	state:    Mutex<HandleState>,
	log:      BuildLog,
	cancel:   CancellationToken,
	/// Cancelled once the build stopped and discarded its partial outputs.
	finished: CancellationToken,
}

struct HandleState {
	status:   BuildState,
	reason:   Option<BuildReason>,
	artifact: Option<ArtifactInfo>,
}

/// A failed build: message plus the upstream step label (`base`, `1`…,
/// `finalize`).
#[derive(Debug)]
pub struct BuildFailure {
	pub message: String,
	pub step:    Option<String>,
}

impl BuildFailure {
	fn new(step: Option<&str>, error: &anyhow::Error) -> Self {
		Self { message: format!("{error:#}"), step: step.map(str::to_owned) }
	}
}

/// Error of [`Builder::start`].
#[derive(Debug, thiserror::Error)]
pub enum StartError {
	#[error("invalid build request: {0}")]
	Invalid(String),
	#[error(transparent)]
	Internal(#[from] anyhow::Error),
}

impl Builder {
	/// Creates the builder; `vms` launches build VMs.
	pub fn new(config: BuildConfig, vms: VmRuntime) -> Result<Self> {
		let host = HostIdentity {
			node_id:      config.node_id,
			arch:         config.arch.clone(),
			backend:      config.backend.clone(),
			cpu_baseline: config.cpu_baseline.clone(),
		};
		let store =
			ArtifactStore::new(&config.data_dir, host, config.secret.clone(), config.http.clone())
				.context("opening artifact store")?
				.with_object_store(config.object_store.clone());
		store.sweep_interrupted();
		let cache_dir = config.data_dir.join("cache");
		let oci = OciClient::new(
			config.http.clone(),
			&cache_dir.join("oci"),
			config.registry_mirror.as_deref(),
		);
		let cache =
			StepCache::new(cache_dir.join("steps"), config.step_cache_mb.saturating_mul(1 << 20))
				.context("opening step cache")?;
		let permits = Semaphore::new(config.max_parallel.max(1));
		Ok(Self {
			inner: Arc::new(Inner {
				config,
				vms,
				store,
				oci,
				cache,
				builds: Mutex::new(HashMap::new()),
				permits,
				running: AtomicU32::new(0),
				guest_agent: OnceCell::new(),
				initramfs: OnceCell::new(),
			}),
		})
	}

	/// Ends the VMs of builds a previous process of this node was running. The
	/// builds died with it, but VMMs outlive the node: they would hold memory,
	/// and a Mac's guest slots, until their deadline. Returns once they are
	/// gone. Only builds in this data directory: other nodes may share the run
	/// directory. Call once, before any build starts.
	pub async fn end_orphaned_vms(&self) {
		let Ok(builds) = std::fs::read_dir(self.inner.config.data_dir.join("builds")) else {
			return;
		};
		for build in builds.filter_map(Result::ok) {
			let Ok(id) = build.file_name().into_string() else {
				continue;
			};
			for phase in pipeline::VM_PHASES {
				let name = pipeline::vm_name(&id, phase);
				self.inner.vms.end_orphan(&name).await;
			}
		}
	}

	/// The local artifact store.
	pub fn artifacts(&self) -> &ArtifactStore {
		&self.inner.store
	}

	/// Builds currently in the `building` state (for `NodeCapacity.builds`).
	pub fn running(&self) -> u32 {
		self.inner.running.load(Ordering::Relaxed)
	}

	/// Moves a build into the `building` state, counted by [`Self::running`]
	/// until the returned guard is dropped.
	fn building(&self, handle: &BuildHandle) -> Building<'_> {
		handle.state.lock().status = BuildState::Building;
		self.inner.running.fetch_add(1, Ordering::Relaxed);
		Building(&self.inner.running)
	}

	/// Accepts a build and runs it in the background (`POST /builds`),
	/// fetching from `sources`. Re-posting a known build ID is idempotent.
	pub fn start(&self, req: StartBuild, sources: Sources) -> Result<(), StartError> {
		validate(&req).map_err(|e| StartError::Invalid(format!("{e:#}")))?;
		let dir = self
			.inner
			.store
			.build_dir(&req.build_id)
			.map_err(|e| StartError::Invalid(e.to_string()))?;
		let handle = {
			let mut builds = self.inner.builds.lock();
			if builds.contains_key(&req.build_id) || self.inner.store.local(&req.build_id).is_some() {
				return Ok(());
			}
			std::fs::create_dir_all(&dir).context("creating build dir")?;
			let handle = Arc::new(BuildHandle {
				state:    Mutex::new(HandleState {
					status:   BuildState::Waiting,
					reason:   None,
					artifact: None,
				}),
				log:      BuildLog::create(&dir.join(BUILD_LOG)),
				cancel:   CancellationToken::new(),
				finished: CancellationToken::new(),
			});
			builds.insert(req.build_id.clone(), handle.clone());
			handle
		};
		let builder = self.clone();
		tokio::spawn(async move { builder.run(req, sources, handle).await });
		Ok(())
	}

	async fn run(self, req: StartBuild, sources: Sources, handle: Arc<BuildHandle>) {
		let _finished = handle.finished.clone().drop_guard();
		let inner = &self.inner;
		let started = Instant::now();
		let (builder, log) = (self.clone(), handle.log.clone());
		// Type-erased: the build futures are deep enough to overflow `Send`
		// inference.
		let build: Pin<Box<dyn Future<Output = Result<ArtifactInfo, BuildFailure>> + Send + '_>> =
			match req.from.guest_os() {
				GuestOs::Linux => Box::pin(async {
					let _permit = inner
						.permits
						.acquire()
						.await
						.map_err(|e| BuildFailure::new(None, &e.into()))?;
					let _building = self.building(&handle);
					pipeline::Job::new(builder, req.clone(), sources, log)
						.run()
						.await
				}),
				// Only the node's VM slots limit macOS builds: each takes one just
				// before its VM boots, and is `building` from then on.
				GuestOs::Macos => {
					Box::pin(macos::run(builder, req.clone(), sources, log, Arc::clone(&handle)))
				},
			};
		let outcome = tokio::select! {
			result = build => result.map_err(Some),
			() = handle.cancel.cancelled() => Err(None),
		};
		let elapsed = started.elapsed();
		let mut state = handle.state.lock();
		match outcome {
			Ok(info) => {
				handle
					.log
					.info(None, format!("Build finished, took {}", pipeline::format_duration(elapsed)));
				state.status = BuildState::Ready;
				state.artifact = Some(info);
			},
			Err(Some(failure)) => {
				handle
					.log
					.error(failure.step.as_deref(), format!("Build failed: {}", failure.message));
				state.status = BuildState::Error;
				state.reason = Some(BuildReason { message: failure.message, step: failure.step });
			},
			Err(None) => {
				handle.log.error(None, "Build failed: build was cancelled");
				state.status = BuildState::Cancelled;
				state.reason =
					Some(BuildReason { message: "build was cancelled".to_owned(), step: None });
			},
		}
		if state.status != BuildState::Ready {
			inner.store.discard_outputs(&req.build_id);
		}
	}

	/// Status with log entries from `logs_offset` (`GET /builds/{id}`).
	/// Builds from before a node restart are answered from disk.
	pub fn status(&self, build_id: &str, logs_offset: u64) -> Option<BuildStatus> {
		let handle = self.inner.builds.lock().get(build_id).cloned();
		if let Some(handle) = handle {
			let (logs, logs_total) = handle.log.since(logs_offset);
			let state = handle.state.lock();
			return Some(BuildStatus {
				build_id: build_id.to_owned(),
				status: state.status,
				logs,
				logs_total,
				reason: state.reason.clone(),
				artifact: state.artifact.clone(),
			});
		}
		let dir = self.inner.store.build_dir(build_id).ok()?;
		let log = BuildLog::load(&dir.join(BUILD_LOG));
		let artifact = self.inner.store.local(build_id);
		if log.is_none() && artifact.is_none() {
			return None;
		}
		let (logs, logs_total) = log.map(|l| l.since(logs_offset)).unwrap_or_default();
		Some(match artifact {
			Some(info) => BuildStatus {
				build_id: build_id.to_owned(),
				status: BuildState::Ready,
				logs,
				logs_total,
				reason: None,
				artifact: Some(info),
			},
			None => BuildStatus {
				build_id: build_id.to_owned(),
				status: BuildState::Error,
				logs,
				logs_total,
				reason: Some(BuildReason {
					message: "build did not complete (node restarted)".to_owned(),
					step:    None,
				}),
				artifact: None,
			},
		})
	}

	/// Deletes a build's local artifacts (`DELETE /artifacts/{id}`, GC). A
	/// build of that ID still running here is cancelled and awaited first, so
	/// it cannot write into the directory once it is gone, and is forgotten
	/// (closing its log) once the directory is deleted; until then it stays
	/// registered, so a start of the same ID cannot write into the directory
	/// being torn down. Returns whether anything existed.
	pub async fn delete_artifacts(&self, build_id: &str) -> Result<bool> {
		let handle = self.inner.builds.lock().get(build_id).cloned();
		if let Some(handle) = &handle {
			handle.cancel.cancel();
			handle.finished.cancelled().await;
		}
		let deleted = self.inner.store.delete(build_id).await;
		if let Some(handle) = handle {
			let mut builds = self.inner.builds.lock();
			if builds
				.get(build_id)
				.is_some_and(|h| Arc::ptr_eq(h, &handle))
			{
				builds.remove(build_id);
			}
		}
		deleted
	}

	/// Cancels a waiting or running build; the build VM is killed. Returns
	/// `false` for unknown builds.
	pub fn cancel(&self, build_id: &str) -> bool {
		let handle = self.inner.builds.lock().get(build_id).cloned();
		handle.is_some_and(|h| {
			h.cancel.cancel();
			true
		})
	}

	/// Makes `build_id` usable for sandbox creation on this node: a local
	/// hit returns immediately; otherwise artifacts are fetched from
	/// `sources`. When no compatible snapshot is available (different
	/// arch/backend/cpu baseline, or filesystem-only build) the template
	/// snapshot is regenerated locally from the rootfs; macOS builds have none
	/// and always cold-boot. Single-flight per build.
	pub async fn ensure(&self, build_id: &str, sources: &[String]) -> Result<ArtifactInfo> {
		let store = &self.inner.store;
		let lock = store.lock(build_id);
		let _guard = lock.lock().await;
		let meta = if let Some(meta) = store.local_meta(build_id) {
			meta
		} else {
			let in_progress = self.inner.builds.lock().get(build_id).is_some_and(|h| {
				matches!(h.state.lock().status, BuildState::Waiting | BuildState::Building)
			});
			if in_progress {
				bail!("build {build_id} is still in progress on this node");
			}
			store.fetch(build_id, sources).await?
		};
		if !meta.info.guest_os.is_linux() || store.host().snapshot_compatible(&meta.info) {
			return Ok(meta.info);
		}
		let log = BuildLog::create(&store.build_dir(build_id)?.join("regenerate.log"));
		pipeline::regenerate_snapshot(self, meta, &log).await
	}

	/// This node's Linux guest agent, as first read by this process.
	async fn guest_agent(&self) -> Result<&GuestAgent> {
		self
			.inner
			.guest_agent
			.get_or_try_init(|| GuestAgent::read(&self.inner.config.agent_binary))
			.await
	}

	async fn initramfs(&self) -> Result<PathBuf> {
		let agent = self.guest_agent().await?;
		let digest = &agent.digest.trim_start_matches("sha256:")[..16];
		let config = &self.inner.config;
		self
			.inner
			.initramfs
			.get_or_try_init(|| async move {
				let path = config
					.data_dir
					.join("cache")
					.join(format!("unpack-initramfs-{digest}.cpio"));
				if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
					let image = crate::initramfs::unpack_initramfs(&agent.binary)?;
					let tmp = path.with_extension("tmp");
					tokio::fs::write(&tmp, image).await?;
					tokio::fs::rename(&tmp, &path).await?;
				}
				Ok::<_, anyhow::Error>(path)
			})
			.await
			.cloned()
	}
}

fn validate(req: &StartBuild) -> Result<()> {
	if req.vcpus == 0 || req.memory_mb < 128 {
		bail!("vcpus must be ≥ 1 and memoryMB ≥ 128");
	}
	if req.disk_mb < 512 {
		bail!("diskMB must be ≥ 512");
	}
	if req.template_id.is_empty()
		|| !req
			.template_id
			.bytes()
			.all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
	{
		bail!("invalid templateID");
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

	use super::*;
	use crate::{
		api::BuildBase,
		net::{NetManager, NetMode},
		vm::{VmRuntimeConfig, VmmIsolation},
	};

	pub(super) fn builder(dir: &Path) -> Builder {
		let agent = dir.join("agent");
		std::fs::write(&agent, b"agent").unwrap();
		let vms = VmRuntime::new(VmRuntimeConfig {
			vmon_bin:         dir.join("vmon"),
			run_dir:          dir.join("run"),
			node_id:          NodeId(1),
			boot_concurrency: 1,
			isolation:        VmmIsolation::Default,
			net:              NetManager::new(NetMode::Auto, "172.20.0.0/16", None, &[]).unwrap(),
		})
		.unwrap();
		Builder::new(
			BuildConfig {
				data_dir:        dir.join("data"),
				node_id:         NodeId(1),
				arch:            "aarch64".into(),
				backend:         "hvf".into(),
				cpu_baseline:    "b".into(),
				envd_version:    "0.6.4".into(),
				kernel:          dir.join("kernel"),
				agent_binary:    agent,
				max_parallel:    1,
				step_cache_mb:   1024,
				secret:          "s".into(),
				http:            reqwest::Client::new(),
				registry_mirror: None,
				object_store:    None,
				macos:           MacosBuilds::default(),
			},
			vms,
		)
		.unwrap()
	}

	/// A `fromTemplate` build (its parent fetched from [`parent_at`]).
	fn request(build_id: &str) -> StartBuild {
		StartBuild {
			build_id:         build_id.into(),
			template_id:      "t".into(),
			team_id:          "team".into(),
			from:             BuildBase::Build {
				build_id: "parent".into(),
				sources:  Vec::new(),
				guest_os: GuestOs::Linux,
			},
			steps:            Vec::new(),
			start_cmd:        None,
			ready_cmd:        None,
			vcpus:            1,
			memory_mb:        512,
			disk_mb:          1024,
			file_sources:     Vec::new(),
			force:            false,
			template_version: crate::api::TemplateVersion::V2_1,
		}
	}

	/// A live VMM named `name` in the run directory of [`builder`], which ends
	/// once asked to quit. Like the real one it answers first, and removes its
	/// socket only a while later, once its guest has stopped.
	pub(super) fn fake_vmm(dir: &Path, name: &str) -> tokio::task::JoinHandle<()> {
		let socket = dir.join("run").join(name).join("api.sock");
		std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
		crate::vm::record_owner(socket.parent().unwrap(), NodeId(1)).unwrap();
		let listener = tokio::net::UnixListener::bind(&socket).unwrap();
		tokio::spawn(async move {
			let mut line = String::new();
			while !line.contains("\"quit\"") {
				let (stream, _) = listener.accept().await.unwrap();
				let mut stream = BufReader::new(stream);
				// A connection that only asked who listens sends nothing.
				let _ = stream.write_all(b"{\"vmm\":\"t\",\"api\":1}\n").await;
				line.clear();
				if stream.read_line(&mut line).await.is_ok_and(|read| read > 0) {
					stream
						.write_all(b"{\"ok\":true,\"result\":{}}\n")
						.await
						.unwrap();
				}
			}
			tokio::time::sleep(Duration::from_millis(200)).await;
			std::fs::remove_file(socket).unwrap();
		})
	}

	#[tokio::test]
	async fn a_restarted_node_ends_its_own_build_vms_and_no_other_nodes() {
		let dir = tempfile::tempdir().unwrap();
		let builder = builder(dir.path());
		let (ours, theirs) =
			("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
		std::fs::create_dir_all(dir.path().join("data/builds").join(ours)).unwrap();
		// Another node of this user, with its own data directory, is building.
		let orphan = fake_vmm(dir.path(), &pipeline::vm_name(ours, "steps"));
		let live = fake_vmm(dir.path(), &pipeline::vm_name(theirs, "steps"));

		builder.end_orphaned_vms().await;
		let socket = dir
			.path()
			.join("run")
			.join(pipeline::vm_name(ours, "steps"))
			.join("api.sock");
		assert!(!socket.exists(), "returned while the VM was still stopping");
		orphan.await.unwrap();
		assert!(!live.is_finished(), "a build of another node was touched");
		live.abort();
	}

	#[tokio::test]
	async fn a_replaced_agent_binary_is_not_used_under_the_old_digest() {
		let dir = tempfile::tempdir().unwrap();
		let builder = builder(dir.path());
		std::fs::create_dir_all(dir.path().join("data/cache")).unwrap();
		let digest = builder.guest_agent().await.unwrap().digest.clone();
		std::fs::write(dir.path().join("agent"), b"upgraded").unwrap();

		let image = std::fs::read(builder.initramfs().await.unwrap()).unwrap();
		let holds = |binary: &[u8]| image.windows(binary.len()).any(|bytes| bytes == binary);
		assert_eq!(digest, sha256_digest(b"agent"));
		assert!(holds(b"agent") && !holds(b"upgraded"));
	}

	/// Sources that fetch the parent build from `url`.
	fn parent_at(url: &str) -> Sources {
		Sources { files: Vec::new(), parent: vec![url.into()] }
	}

	#[tokio::test]
	async fn deleting_artifacts_stops_the_build_first_and_forgets_it() {
		let dir = tempfile::tempdir().unwrap();
		// A peer that never answers keeps the parent fetch, and so the build,
		// running (until the 30 s request timeout).
		let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let source = format!("http://{}", peer.local_addr().unwrap());
		let builder = builder(dir.path());
		builder
			.start(request("running"), parent_at(&source))
			.unwrap();
		builder
			.start(request("queued"), parent_at(&source))
			.unwrap();
		while builder.running() == 0 {
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		for id in ["queued", "running"] {
			let deleted = tokio::time::timeout(Duration::from_secs(10), builder.delete_artifacts(id))
				.await
				.expect("the build is cancelled, not waited out");
			assert!(deleted.unwrap(), "{id} had a build directory");
			assert!(!builder.artifacts().build_dir(id).unwrap().exists());
			assert!(builder.status(id, 0).is_none(), "{id} is forgotten (its log closed)");
		}
		assert_eq!(builder.running(), 0);
	}
}
