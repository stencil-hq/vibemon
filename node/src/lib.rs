//! Vibemon node role: hosts microVMs (ARCHITECTURE.md §8).
//!
//! Runs `vmon vmm` children, builds templates, stores artifacts and volumes,
//! and serves the node API (`/node/v1`) plus guest tunnels on the cluster
//! listener. [`Node`] is the facade `vmon serve --role node` drives.

pub mod api;
pub mod artifacts;
pub mod assets;
pub mod block_image;
pub mod build;
pub mod ci_cache;
pub mod client;
pub mod config;
pub mod egress;
pub mod envd;
pub mod files;
pub mod gc4;
pub mod gpu;
pub mod host;
pub mod initramfs;
pub mod lazy_resume;
pub mod logs;
pub mod macos;
pub mod metrics;
pub mod net;
pub mod oci;
pub mod paused_store;
pub mod s3fs;
pub mod sandbox;
pub mod server;
pub mod vm;
pub mod volumes;

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use parking_lot::Mutex;
use tokio::task::AbortHandle;
use vmon_cluster::{Cluster, NodeCapacity};

pub use crate::config::{CapacityOverrides, NodeConfig};
use crate::{
	build::{BuildConfig, Builder},
	egress::{Egress, EgressConfig},
	files::FileStore,
	net::NetManager,
	sandbox::{ManagerConfig, SandboxManager},
	vm::{VmRuntime, VmRuntimeConfig, VmmIsolation},
	volumes::VolumeStore,
};

/// How often capacity is republished in gossip.
const CAPACITY_INTERVAL: Duration = Duration::from_secs(5);
/// How often metric retention runs.
const GC_INTERVAL: Duration = Duration::from_hours(1);

/// A running node role.
pub struct Node {
	router:       axum::Router,
	sandboxes:    Arc<SandboxManager>,
	net:          Arc<NetManager>,
	object_store: Option<vmon_cloud::s3::S3Client>,
	tasks:        Mutex<Vec<AbortHandle>>,
}

impl Node {
	/// Resolves boot assets, starts egress, the VM runtime, the builder, and
	/// the sandbox manager, adopts VMMs left by a previous process, and starts
	/// capacity publishing into `cluster` metadata.
	pub async fn start(config: NodeConfig, cluster: Cluster) -> anyhow::Result<Self> {
		net::validate_guest_dns(&config.guest_dns, &config.egress_internal_allow)?;
		// Only TAP guests are handed resolvers; slirp guests use 10.0.2.3, which
		// forwards to the host's.
		let guest_dns = if cfg!(target_os = "linux") {
			config.guest_dns.clone()
		} else {
			if !config.guest_dns.is_empty() {
				tracing::warn!("--guest-dns is only supported with TAP networking on Linux");
			}
			Vec::new()
		};
		let nameservers = if guest_dns.is_empty() {
			vec![egress::policy::DEFAULT_NAMESERVER]
		} else {
			guest_dns.clone()
		};
		std::fs::create_dir_all(&config.data_dir)
			.with_context(|| format!("creating {}", config.data_dir.display()))?;
		let http = reqwest::Client::builder()
			.connect_timeout(Duration::from_secs(5))
			.build()
			.context("building HTTP client")?;
		let kernel = assets::resolve_kernel(
			config.kernel.as_deref(),
			&config.vmon_bin,
			&config.data_dir,
			&http,
		)
		.await?;
		let agent = assets::resolve_agent(config.agent.as_deref(), &config.vmon_bin)?;
		let gpus = Arc::new(gpu::GpuPool::host(
			assets::resolve_gpu_driver(config.gpu_driver.as_deref(), &config.vmon_bin, &kernel)?,
			&config.data_dir,
		));
		let cpu_baseline = host::cpu_baseline(&config.vmon_bin).await?;
		let cpu_model = host::cpu_model();
		let arch = assets::host_arch().to_owned();

		let net = NetManager::new(
			config.net_mode,
			&config.net_pool,
			config.vmm_user.map(|(uid, _)| uid),
			&guest_dns,
		)?;
		// SAFETY: geteuid has no preconditions.
		let root = unsafe { libc::geteuid() } == 0;
		let isolation = match (cfg!(target_os = "linux") && root, config.vmm_user) {
			(true, Some((uid, gid))) => VmmIsolation::DropTo { uid, gid },
			(true, None) => VmmIsolation::Disabled,
			(false, _) => VmmIsolation::Default,
		};
		let boot_concurrency = if config.boot_concurrency == 0 {
			4 * host::cpus() as usize
		} else {
			config.boot_concurrency
		};
		anyhow::ensure!(
			config.macos_slots == 0 || cfg!(all(target_os = "macos", target_arch = "aarch64")),
			"--macos-slots requires an Apple Silicon Mac"
		);
		anyhow::ensure!(
			config.macos_slots <= macos::MAX_SLOTS,
			"--macos-slots is at most {}: Apple allows no more macOS guests per Mac",
			macos::MAX_SLOTS
		);
		let macos_slots = macos::MacosSlots::new(config.macos_slots);
		let macos_images = config.macos_images.clone();
		let macos_memory_pause = config.macos_memory_pause;
		let vms = VmRuntime::new(VmRuntimeConfig {
			vmon_bin: config.vmon_bin.clone(),
			run_dir: config.run_dir.clone(),
			node_id: cluster.local_id(),
			boot_concurrency,
			isolation,
			net: Arc::clone(&net),
		})?;
		let egress = Egress::start(EgressConfig {
			data_dir: config.data_dir.clone(),
			internal_allow: config.egress_internal_allow.clone(),
			nameservers,
			proxy_port: 0,
		})
		.await
		.context("starting egress enforcement")?;
		net.set_egress(egress.clone());
		let envd_version = vmon_agent::envd::ENVD_VERSION.to_owned();
		let builder = Builder::new(
			BuildConfig {
				data_dir: config.data_dir.clone(),
				node_id: cluster.local_id(),
				arch: arch.clone(),
				backend: host::backend().to_owned(),
				cpu_baseline: cpu_baseline.clone(),
				envd_version: envd_version.clone(),
				kernel: kernel.clone(),
				agent_binary: agent,
				max_parallel: if config.max_parallel_builds == 0 {
					2
				} else {
					config.max_parallel_builds
				},
				step_cache_mb: if config.step_cache_mb == 0 {
					host::disk_size_mb(&config.data_dir) / 10
				} else {
					config.step_cache_mb
				},
				secret: config.cluster_secret.clone(),
				http,
				registry_mirror: config.registry_mirror.clone(),
				object_store: config.object_store.clone(),
				macos: macos::MacosBuilds {
					slots:  macos_slots.clone(),
					images: macos_images.clone(),
					agent:  assets::resolve_macos_agent(
						config.macos_agent.as_deref(),
						&config.vmon_bin,
					)?,
				},
			},
			vms.clone(),
		)?;
		builder.end_orphaned_vms().await;
		let volumes = VolumeStore::new(config.volumes_root()).context("opening volume root")?;
		let sandboxes = SandboxManager::new(
			ManagerConfig {
				data_dir: config.data_dir.clone(),
				arch: arch.clone(),
				kernel,
				envd_version,
				run_dir: config.run_dir.clone(),
				object_store: config.object_store.clone(),
				lazy_resume: config.lazy_resume,
				s3_mounts_allow_private: config.s3_mounts_allow_private,
				gpus,
				macos_slots: macos_slots.clone(),
				macos_memory_pause,
			},
			vms,
			builder.clone(),
			egress.clone(),
			volumes.clone(),
			Some(cluster.kv.clone()),
		)?;
		sandboxes.recover().await;
		// After recovery re-reserved adopted sandboxes' leases: idle TAPs of a
		// previous process are removed, then one ready TAP per boot slot.
		net.prewarm(boot_concurrency).await;

		let ci_dir = config.data_dir.join("ci-cache");
		// Default budgets: a share of the filesystem, but at most a fifth of
		// what is free (plus what the cache already holds), so a nearly full
		// disk is never filled by caches.
		let cache_budget = |flag_mb: u64, percent: u64, dir: &std::path::Path| -> u64 {
			if flag_mb > 0 {
				return flag_mb.saturating_mul(1 << 20);
			}
			let held = artifacts::disk_usage(dir).unwrap_or(0);
			let share = host::disk_size_mb(&config.data_dir).saturating_mul(1 << 20) / 100 * percent;
			share.min(held + host::disk_free_mb(&config.data_dir).saturating_mul(1 << 20) / 5)
		};
		let ci_cache = ci_cache::start(
			ci_cache::CacheConfig {
				budget:       cache_budget(config.ci_cache_mb, 10, &ci_dir.join("blobs")),
				bazel_budget: cache_budget(config.ci_bazel_cache_mb, 5, &ci_dir.join("bazel")),
				dir:          ci_dir,
				upstream:     url::Url::parse(
					config
						.ci_results_upstream
						.as_deref()
						.unwrap_or(ci_cache::DEFAULT_UPSTREAM),
				)
				.context("parsing --ci-results-upstream")?,
				secret:       config.cluster_secret.clone(),
				http:         reqwest::Client::builder()
					.connect_timeout(Duration::from_secs(5))
					.build()
					.context("building HTTP client")?,
			},
			cluster.clone(),
		)?;
		egress.set_local_service(
			egress::LocalTarget::new(ci_cache::PORT, &config.net_pool)?,
			Arc::new(ci_cache::Listener(Arc::clone(&ci_cache))),
		);

		let peers = server::Peers::new(cluster.clone());
		let api = server::sandbox_routes(Arc::clone(&sandboxes), peers.clone())
			.merge(ci_cache::routes(ci_cache))
			.merge(build::routes(builder.clone(), peers))
			.merge(files::routes(FileStore::new(config.data_dir.join("files"))))
			.merge(volumes::routes(volumes));
		let secret: Arc<[u8]> = Arc::from(config.cluster_secret.as_bytes());
		let router = axum::Router::new()
			.nest(api::PREFIX, api)
			.layer(vmon_cluster::require_secret(secret));

		let mut features = net.features();
		features.extend(egress.features());
		if config.object_store.is_some() {
			features.push(paused_store::FEATURE.to_owned());
		}
		let capacity_task = {
			let sandboxes = Arc::clone(&sandboxes);
			let builder = builder.clone();
			let data_dir = config.data_dir.clone();
			let gpus = Arc::clone(sandboxes.gpus());
			let overrides = config.capacity;
			tokio::spawn(async move {
				let mut ticker = tokio::time::interval(CAPACITY_INTERVAL);
				loop {
					tokio::select! {
						_ = ticker.tick() => {},
						() = macos_slots.changed() => {},
					}
					let usage = sandboxes.usage();
					// Sysfs reads (GPU discovery) stay off the async workers.
					let host_gpus = {
						let gpus = Arc::clone(&gpus);
						tokio::task::spawn_blocking(move || gpus.list())
							.await
							.unwrap_or_default()
					};
					let mut features = features.clone();
					if macos_slots.total() > 0 {
						// Read every time: images are prepared while the node runs.
						let images = macos::image::list(&macos_images);
						features.extend(
							images
								.iter()
								.map(|name| format!("{}{name}", macos::image::FEATURE_PREFIX)),
						);
					}
					let capacity = NodeCapacity {
						arch: arch.clone(),
						backend: host::backend().to_owned(),
						os: host::os().to_owned(),
						cpu_model: cpu_model.clone(),
						cpu_baseline: cpu_baseline.clone(),
						cpus: overrides.cpus.unwrap_or_else(host::cpus),
						memory_mb: overrides.memory_mb.unwrap_or_else(host::memory_mb),
						disk_free_mb: host::disk_free_mb(&data_dir),
						vcpus_used: usage.vcpus,
						memory_used_mb: usage.memory_mb,
						sandboxes: usage.sandboxes,
						builds: builder.running(),
						draining: false,
						features,
						cached_builds: builder.artifacts().cached_builds(),
						gpus: host_gpus,
						macos_slots: macos_slots.total(),
						macos_used: macos_slots.used(),
					};
					cluster.update_meta(|meta| {
						let draining = meta.node.as_ref().is_some_and(|node| node.draining);
						meta.node = Some(NodeCapacity { draining, ..capacity });
					});
				}
			})
			.abort_handle()
		};
		let gc_task = {
			let sandboxes = Arc::clone(&sandboxes);
			tokio::spawn(async move {
				let mut ticker = tokio::time::interval(GC_INTERVAL);
				loop {
					ticker.tick().await;
					let sandboxes = Arc::clone(&sandboxes);
					let _ = tokio::task::spawn_blocking(move || sandboxes.gc()).await;
				}
			})
			.abort_handle()
		};
		Ok(Self {
			router,
			sandboxes,
			net,
			object_store: config.object_store,
			tasks: Mutex::new(vec![capacity_task, gc_task]),
		})
	}

	/// `/node/v1/*` routes behind the cluster-secret check. Mount it on the
	/// cluster listener next to `Cluster::router()`; serve with upgrades
	/// enabled (tunnels use HTTP/1.1 `Upgrade`).
	pub fn router(&self) -> axum::Router {
		self.router.clone()
	}

	/// The operator object store (`--object-store`), if configured.
	pub const fn object_store(&self) -> Option<&vmon_cloud::s3::S3Client> {
		self.object_store.as_ref()
	}

	/// The sandbox manager (in-process callers and tests).
	pub const fn sandboxes(&self) -> &Arc<SandboxManager> {
		&self.sandboxes
	}

	/// Stops background tasks and removes idle pre-created TAPs. Sandbox VMMs
	/// keep running with their TAPs; the next `Node::start` on the same data
	/// dir adopts them.
	pub async fn shutdown(&self) {
		for task in self.tasks.lock().drain(..) {
			task.abort();
		}
		self.sandboxes.hand_over();
		self.net.shutdown().await;
	}
}
