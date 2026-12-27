//! `vmon serve`: starts the cluster layer, then the node and/or driver roles,
//! then the cluster and public listeners (ARCHITECTURE.md §1, §3).

use std::{
	fs,
	net::{IpAddr, Ipv4Addr, SocketAddr},
	path::{Path, PathBuf},
	time::Duration,
};

use anyhow::{Context, bail};
use axum::serve::ListenerExt;
use clap::{Args, ValueEnum};
use tokio::signal::unix::{Signal, SignalKind, signal};
use vmon_cluster::{Cluster, ClusterConfig, MemberMeta, NodeId, RaftStatus, Roles};
use vmon_driver::{Driver, DriverConfig, TeamLimits, ingress::listener::TlsFiles};
use vmon_node::{
	CapacityOverrides, Node, NodeConfig,
	config::{NetMode, default_data_dir, default_run_dir},
};

/// `--net` values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum NetArg {
	/// TAP on Linux, user-mode NAT elsewhere.
	Auto,
	/// Host TAP + NAT (Linux, needs the net-admin capability).
	Tap,
	/// User-mode NAT inside the VMM (macOS; rejected on Linux).
	User,
}

impl From<NetArg> for NetMode {
	fn from(arg: NetArg) -> Self {
		match arg {
			NetArg::Auto => Self::Auto,
			NetArg::Tap => Self::Tap,
			NetArg::User => Self::User,
		}
	}
}

/// Roles a `vmon serve` process can run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Role {
	/// Hosts microVMs.
	Node,
	/// Serves the E2B API and sandbox ingress, schedules work.
	Driver,
}

/// Flags of `vmon serve`. Every flag also reads a `VMON_*` environment
/// variable.
#[derive(Args, Debug)]
pub struct ServeArgs {
	/// Roles to run (comma separated).
	#[arg(long, env = "VMON_ROLE", value_delimiter = ',', default_value = "node,driver")]
	role:     Vec<Role>,
	/// State directory (default: /var/lib/vmon as root on Linux, else ~/.vmon).
	#[arg(long, env = "VMON_HOME")]
	data_dir: Option<PathBuf>,
	/// Directory for per-VM Unix sockets (default: <runtime dir>/vmon or
	/// /tmp/vmon-<uid>).
	#[arg(long, env = "VMON_RUN_DIR")]
	run_dir:  Option<PathBuf>,
	/// Log filter (tracing env-filter syntax).
	#[arg(long, env = "VMON_LOG", default_value = "info,openraft=warn")]
	log:      String,
	/// Emit JSON logs.
	#[arg(long, env = "VMON_LOG_JSON")]
	log_json: bool,

	/// Shared cluster secret; generated and stored in the data dir when unset.
	#[arg(long, env = "VMON_CLUSTER_SECRET", hide_env_values = true)]
	cluster_secret:   Option<String>,
	/// Internal HTTP listener (raft, KV, node API, tunnels).
	#[arg(long, env = "VMON_CLUSTER_LISTEN", default_value = "0.0.0.0:7947")]
	cluster_listen:   SocketAddr,
	/// Redis-protocol (RESP2) listener for the cluster KV; clients `AUTH` with
	/// the cluster secret (off when unset).
	#[arg(long, env = "VMON_KV_RESP_LISTEN")]
	kv_resp_listen:   Option<SocketAddr>,
	/// Gossip listener (UDP probes + TCP push-pull).
	#[arg(long, env = "VMON_GOSSIP_LISTEN", default_value = "0.0.0.0:7946")]
	gossip_listen:    SocketAddr,
	/// IPs peers reach this process at (gossip and cluster listener), in
	/// preference order, comma separated (default: the listeners' IP when
	/// specific, else every eligible interface IP).
	#[arg(long, env = "VMON_ADVERTISE", value_delimiter = ',')]
	advertise:        Vec<IpAddr>,
	/// Gossip seeds (`host:port`, comma separated).
	#[arg(long, env = "VMON_JOIN", value_delimiter = ',')]
	join:             Vec<String>,
	/// Number of drivers that must be visible before the raft cluster
	/// bootstraps.
	#[arg(long, env = "VMON_BOOTSTRAP_EXPECT", default_value_t = 1)]
	bootstrap_expect: usize,
	/// How long a dead driver stays a raft voter before removal (seconds).
	#[arg(long, env = "VMON_RAFT_REAP_AFTER", default_value_t = 600)]
	raft_reap_after:  u64,

	/// Public API + sandbox ingress listener (driver).
	#[arg(long, env = "VMON_LISTEN", default_value = "0.0.0.0:3000")]
	listen:      SocketAddr,
	/// Optional HTTPS listener for the same router (driver).
	#[arg(long, env = "VMON_TLS_LISTEN", requires_all = ["tls_cert", "tls_key"])]
	tls_listen:  Option<SocketAddr>,
	/// PEM certificate chain (wildcard for `*.<domain>` plus `api.<domain>`).
	#[arg(long, env = "VMON_TLS_CERT")]
	tls_cert:    Option<PathBuf>,
	/// PEM private key.
	#[arg(long, env = "VMON_TLS_KEY")]
	tls_key:     Option<PathBuf>,
	/// Sandbox domain: sandboxes are served at `<port>-<id>.<domain>`.
	#[arg(long, env = "VMON_DOMAIN", default_value = "localhost")]
	domain:      String,
	/// Public base URL of this driver (signed upload URLs point here).
	#[arg(long, env = "VMON_PUBLIC_URL")]
	public_url:  Option<String>,
	/// Token accepted in `X-Admin-Token` for admin endpoints.
	#[arg(long, env = "VMON_ADMIN_TOKEN", hide_env_values = true)]
	admin_token: Option<String>,

	/// Guest kernel (default: `vmon-kernel-<arch>` next to vmon, else
	/// `target/kernel/` of a dev tree, else a pinned cloud-hypervisor kernel
	/// downloaded into the data dir that lacks netfilter/IPv6/NFS).
	#[arg(long, env = "VMON_KERNEL")]
	kernel:                  Option<PathBuf>,
	/// Static guest agent binary (default: `vmon-agent-<arch>` next to vmon).
	#[arg(long, env = "VMON_AGENT")]
	agent:                   Option<PathBuf>,
	/// Guest NVIDIA driver bundle for GPU sandboxes (default:
	/// `vmon-nvidia-<arch>/` next to vmon, else `target/kernel/` of a dev tree)
	#[arg(long, env = "VMON_GPU_DRIVER")]
	gpu_driver:              Option<PathBuf>,
	/// Guest networking.
	#[arg(long, env = "VMON_NET", value_enum, default_value_t = NetArg::Auto)]
	net:                     NetArg,
	/// Address pool for Linux TAP leases.
	#[arg(long, env = "VMON_NET_POOL", default_value = "172.20.0.0/16")]
	net_pool:                String,
	/// Concurrent VM boots (0 = 4 × host CPUs).
	#[arg(long, env = "VMON_BOOT_CONCURRENCY", default_value_t = 0)]
	boot_concurrency:        usize,
	/// Concurrent template builds on this node (0 = 2). macOS builds are
	/// limited by `--macos-slots` instead.
	#[arg(long, env = "VMON_MAX_BUILDS", default_value_t = 0)]
	max_builds:              usize,
	/// Disk the build step cache may occupy in MiB; least recently used
	/// layers are evicted beyond it (0 = 10% of the data dir's filesystem).
	#[arg(long, env = "VMON_STEP_CACHE_MB", default_value_t = 0)]
	step_cache_mb:           u64,
	/// Disk the CI cache's local archive copies may occupy in MiB; least
	/// recently used copies are evicted beyond it (0 = 10% of the data dir's
	/// filesystem).
	#[arg(long, env = "VMON_CI_CACHE_MB", default_value_t = 0)]
	ci_cache_mb:             u64,
	/// Disk the node-local Bazel remote cache of CI jobs may occupy in MiB;
	/// least recently used entries are evicted beyond it (0 = 5% of the data
	/// dir's filesystem, at most a fifth of its free space at start).
	#[arg(long, env = "VMON_CI_BAZEL_CACHE_MB", default_value_t = 0)]
	ci_bazel_cache_mb:       u64,
	/// GitHub results service that CI sandboxes' non-cache Twirp calls
	/// (artifacts, …) are forwarded to.
	#[arg(
		long,
		env = "VMON_CI_RESULTS_UPSTREAM",
		default_value = vmon_node::ci_cache::DEFAULT_UPSTREAM
	)]
	ci_results_upstream:     String,
	/// Linux root only: uid:gid that VMM processes drop to (unset = no privilege
	/// drop).
	#[arg(long, env = "VMON_VMM_USER", value_parser = parse_uid_gid)]
	vmm_user:                Option<(u32, u32)>,
	/// CIDRs sandboxes may reach despite the always-denied private ranges (comma
	/// separated).
	#[arg(long, env = "VMON_EGRESS_INTERNAL_ALLOW", value_delimiter = ',')]
	egress_internal_allow:   Vec<String>,
	/// Node role, Linux TAP guests: DNS resolvers handed to guests, comma
	/// separated IPv4 addresses (1 to 3; default `8.8.8.8,1.1.1.1`). A resolver
	/// in an always-denied private range, such as a LAN resolver, must also be
	/// listed in `--egress-internal-allow`, which exempts it on every port.
	#[arg(long, env = "VMON_GUEST_DNS", value_delimiter = ',')]
	guest_dns:               Vec<Ipv4Addr>,
	/// Docker Hub pull-through mirror tried first for anonymous `docker.io`
	/// template base images, e.g. `https://mirror.gcr.io` (falls back to
	/// Docker Hub).
	#[arg(long, env = "VMON_REGISTRY_MIRROR")]
	registry_mirror:         Option<String>,
	/// Operator object store (<s3://bucket/prefix> or
	/// <https://endpoint/bucket/prefix>): portable paused sandboxes and S3
	/// volumes. Credentials/region/endpoint from `VMON_S3_*` or the AWS
	/// environment and workload role.
	#[arg(long, env = "VMON_OBJECT_STORE")]
	object_store:            Option<String>,
	/// Resume paused sandboxes of other nodes lazily from the object store
	/// (rootfs blocks on demand; on Linux guest memory too); `false` always
	/// downloads the whole paused state first.
	#[arg(long, env = "VMON_LAZY_RESUME", default_value_t = true, action = clap::ArgAction::Set)]
	lazy_resume:             bool,
	/// Let `vmonS3Mounts` endpoints resolve to loopback/private/link-local
	/// addresses (off: the node would reach its own network for users).
	#[arg(long, env = "VMON_S3_MOUNTS_ALLOW_PRIVATE")]
	s3_mounts_allow_private: bool,
	/// Volume directory (default: <data-dir>/volumes).
	#[arg(long, env = "VMON_VOLUMES_DIR")]
	volumes_dir:             Option<PathBuf>,
	/// The volume directory is shared storage visible to every node.
	#[arg(long, env = "VMON_SHARED_VOLUMES")]
	shared_volumes:          bool,
	/// vCPUs offered to sandboxes (default: host CPUs).
	#[arg(long, env = "VMON_MAX_VCPUS")]
	max_vcpus:               Option<u32>,
	/// Memory offered to sandboxes in MiB (default: host memory).
	#[arg(long, env = "VMON_MAX_MEMORY_MB")]
	max_memory_mb:           Option<u64>,
	/// Node role on Apple Silicon: macOS sandboxes and builds to run at once
	/// (0-2, Apple's limit per Mac). Counts only vmon's own guests: leave room
	/// for macOS VMs of other tools.
	#[arg(long, env = "VMON_MACOS_SLOTS", default_value_t = 0)]
	macos_slots:             u32,
	/// Directory of macOS images made by `vmon macos-image`; templates start
	/// from one with `fromImage: macos:<name>`. Keep it on the data directory's
	/// volume.
	#[arg(long, env = "VMON_MACOS_IMAGES", default_value = vmon_node::macos::image::DEFAULT_DIR)]
	macos_images:            PathBuf,
	/// Node role on Apple Silicon: let macOS sandboxes pause with memory, which
	/// needs the Mac's screen lock off.
	#[arg(long, env = "VMON_MACOS_MEMORY_PAUSE")]
	macos_memory_pause:      bool,
	/// macOS guest agent (default: `vmon-agent-macos` next to vmon, if any).
	#[arg(long, env = "VMON_MACOS_AGENT")]
	macos_agent:             Option<PathBuf>,
	/// Node role on Linux: reserve this many MiB of 2 MiB hugetlb pages
	/// (`vm.nr_hugepages`) at startup for sandbox RAM restored from snapshots
	/// (create, resume, fork). 0 leaves the host setting alone.
	#[arg(long, env = "VMON_HUGEPAGE_POOL_MB", default_value_t = 0)]
	hugepage_pool_mb:        u64,
	/// Driver role: default template of vmon CI runner sandboxes (`runs-on:
	/// vmon…` jobs without `from=`, except `vmon-macos`).
	#[arg(long, env = "VMON_CI_TEMPLATE", default_value = "ci")]
	ci_template:             String,
	/// Driver role: default template of macOS vmon CI runner sandboxes
	/// (`runs-on: vmon-macos` jobs without `from=`).
	#[arg(long, env = "VMON_CI_MACOS_TEMPLATE", default_value = "ci-macos")]
	ci_macos_template:       String,
	/// Driver role: GitHub REST API base URL of vmon CI (tests point it at a
	/// fake).
	#[arg(long, env = "VMON_CI_GITHUB_API", default_value = "https://api.github.com", hide = true)]
	ci_github_api:           String,
}

fn parse_uid_gid(raw: &str) -> Result<(u32, u32), String> {
	let (uid, gid) = raw.split_once(':').ok_or("expected <uid>:<gid>")?;
	let parse = |part: &str| part.parse::<u32>().map_err(|e| format!("{part:?}: {e}"));
	Ok((parse(uid)?, parse(gid)?))
}

/// How long a start waits for a stopping process on its data directory, which
/// drains its connections for up to 10 s.
const DATA_DIR_WAIT: Duration = Duration::from_secs(15);

/// Claims `data_dir` until the returned file closes. A second process on it
/// would join the cluster under the first one's node ID, and end its VMs as
/// leftovers. The kernel releases the claim when the process exits; the file is
/// close-on-exec, so VMMs never hold it.
///
/// # Errors
/// Another process still holds the claim after `wait`, or the lock file cannot
/// be locked.
async fn claim_data_dir(data_dir: &Path, wait: Duration) -> anyhow::Result<fs::File> {
	let path = data_dir.join("lock");
	let file = fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(&path)
		.with_context(|| format!("opening {}", path.display()))?;
	let deadline = tokio::time::Instant::now() + wait;
	loop {
		match file.try_lock() {
			Ok(()) => return Ok(file),
			Err(fs::TryLockError::WouldBlock) if tokio::time::Instant::now() < deadline => {
				tokio::time::sleep(Duration::from_millis(100)).await;
			},
			Err(fs::TryLockError::WouldBlock) => bail!(
				"another vmon process uses the data directory {} (it holds {}); stop it, or give this \
				 one its own --data-dir",
				data_dir.display(),
				path.display()
			),
			Err(fs::TryLockError::Error(error)) => {
				return Err(error).with_context(|| format!("locking {}", path.display()));
			},
		}
	}
}

/// Runs `vmon serve` until SIGINT/SIGTERM.
pub async fn run(args: ServeArgs) -> anyhow::Result<()> {
	let mut signals = Signals::install()?;
	init_tracing(&args.log, args.log_json)?;
	let roles =
		Roles { node: args.role.contains(&Role::Node), driver: args.role.contains(&Role::Driver) };
	if !roles.node && !roles.driver {
		bail!("--role must include node and/or driver");
	}

	// VMMs take only absolute paths.
	let data_dir = std::path::absolute(args.data_dir.clone().unwrap_or_else(default_data_dir))
		.context("resolving --data-dir")?;
	fs::create_dir_all(&data_dir).with_context(|| format!("creating {}", data_dir.display()))?;
	// Never closed: work that outlives this function still uses the directory.
	std::mem::forget(claim_data_dir(&data_dir, DATA_DIR_WAIT).await?);
	let id = load_or_create_node_id(&data_dir)?;
	let secret = match &args.cluster_secret {
		Some(secret) => secret.clone(),
		None => load_or_create_secret(&data_dir)?,
	};

	let advertise = advertise(&args)?;
	let public_url = args.public_url.clone().unwrap_or_else(|| {
		if args.tls_listen.is_some() {
			return format!("https://api.{}", args.domain);
		}
		let ip = advertise
			.as_ref()
			.map_or_else(|| vmon_cluster::addrs::advertisable(args.listen.ip())[0], |ips| ips[0]);
		format!("http://{}", SocketAddr::new(ip, args.listen.port()))
	});

	let meta = MemberMeta {
		roles,
		hostname: hostname(),
		cluster_port: args.cluster_listen.port(),
		public_url: roles.driver.then(|| public_url.clone()),
		version: env!("CARGO_PKG_VERSION").to_owned(),
		started_at_ms: now_ms(),
		node: None,
		raft: roles.driver.then(RaftStatus::default),
	};
	let cluster = Cluster::start(
		ClusterConfig {
			id,
			data_dir: data_dir.clone(),
			roles,
			gossip_bind: args.gossip_listen,
			advertise,
			cluster_port: args.cluster_listen.port(),
			join: args.join.clone(),
			secret: secret.as_bytes().to_vec(),
			bootstrap_expect: args.bootstrap_expect,
			raft_reap_after: Duration::from_secs(args.raft_reap_after),
		},
		meta,
	)
	.await
	.context("starting cluster layer")?;
	let advertised: Vec<IpAddr> = cluster
		.gossip
		.member(id)
		.map(|member| member.addrs.iter().map(SocketAddr::ip).collect())
		.unwrap_or_default();
	tracing::info!(%id, ?advertised, ?roles, "cluster layer started");

	let object_store = match args
		.object_store
		.as_deref()
		.filter(|url| !url.trim().is_empty())
	{
		Some(url) => {
			let client = vmon_cloud::s3::S3Client::from_env(url)
				.await
				.with_context(|| format!("configuring --object-store {url}"))?;
			tracing::info!(store = client.location().url(), "object store configured");
			Some(client)
		},
		None => None,
	};
	let node = if roles.node {
		#[cfg(target_os = "linux")]
		if args.hugepage_pool_mb > 0 {
			reserve_hugepages(args.hugepage_pool_mb / 2);
		}
		#[cfg(not(target_os = "linux"))]
		if args.hugepage_pool_mb > 0 {
			tracing::warn!("--hugepage-pool-mb is only supported on Linux");
		}
		let config = NodeConfig {
			data_dir:                data_dir.clone(),
			run_dir:                 std::path::absolute(
				args.run_dir.clone().unwrap_or_else(default_run_dir),
			)
			.context("resolving --run-dir")?,
			kernel:                  args.kernel.clone(),
			agent:                   args.agent.clone(),
			gpu_driver:              args.gpu_driver.clone(),
			vmon_bin:                std::env::current_exe().context("locating the vmon binary")?,
			boot_concurrency:        args.boot_concurrency,
			max_parallel_builds:     args.max_builds,
			step_cache_mb:           args.step_cache_mb,
			ci_cache_mb:             args.ci_cache_mb,
			ci_bazel_cache_mb:       args.ci_bazel_cache_mb,
			ci_results_upstream:     Some(args.ci_results_upstream.clone()),
			net_mode:                args.net.into(),
			net_pool:                args.net_pool.clone(),
			volumes_dir:             args.volumes_dir.clone(),
			shared_volumes:          args.shared_volumes,
			capacity:                CapacityOverrides {
				cpus:      args.max_vcpus,
				memory_mb: args.max_memory_mb,
			},
			macos_slots:             args.macos_slots,
			macos_images:            args.macos_images.clone(),
			macos_memory_pause:      args.macos_memory_pause,
			macos_agent:             args.macos_agent.clone(),
			cluster_secret:          secret.clone(),
			vmm_user:                args.vmm_user,
			egress_internal_allow:   args.egress_internal_allow.clone(),
			guest_dns:               args.guest_dns.clone(),
			registry_mirror:         args.registry_mirror.clone(),
			object_store:            object_store.clone(),
			lazy_resume:             args.lazy_resume,
			s3_mounts_allow_private: args.s3_mounts_allow_private,
		};
		Some(
			Node::start(config, cluster.clone())
				.await
				.context("starting node role")?,
		)
	} else {
		None
	};

	let driver = if roles.driver {
		let config = DriverConfig {
			domain: args.domain.clone(),
			public_url,
			admin_token: args.admin_token.clone(),
			cluster_secret: secret.clone(),
			data_dir: data_dir.clone(),
			default_limits: TeamLimits::default(),
			shared_volumes: args.shared_volumes,
			object_store,
			ci_template: args.ci_template.clone(),
			ci_macos_template: args.ci_macos_template.clone(),
			ci_github_api: args.ci_github_api.clone(),
		};
		Some(Driver::start(config, cluster.clone()))
	} else {
		None
	};

	let mut cluster_router = cluster.router();
	if let Some(node) = &node {
		cluster_router = cluster_router.merge(node.router());
	}
	if let Some(driver) = &driver {
		cluster_router = cluster_router.merge(driver.cluster_router());
	}
	let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
	let mut servers = tokio::task::JoinSet::new();
	servers.spawn(serve_plain(args.cluster_listen, cluster_router, shutdown_rx.clone()));
	if let Some(addr) = args.kv_resp_listen {
		servers.spawn(serve_resp(addr, cluster.clone(), shutdown_rx.clone()));
		tracing::info!(kv_resp_listen = %addr, "serving the cluster KV over the Redis protocol");
	}
	if node.is_some() {
		tracing::info!(cluster_listen = %args.cluster_listen, "node role serving the node API");
	}
	if let Some(driver) = &driver {
		let router = driver.public_router();
		servers.spawn(vmon_driver::ingress::listener::serve(
			args.listen,
			None,
			router.clone(),
			wait_shutdown(shutdown_rx.clone()),
		));
		if let (Some(addr), Some(cert), Some(key)) = (args.tls_listen, &args.tls_cert, &args.tls_key)
		{
			let tls = TlsFiles { cert: cert.clone(), key: key.clone() };
			servers.spawn(vmon_driver::ingress::listener::serve(
				addr,
				Some(tls),
				router,
				wait_shutdown(shutdown_rx.clone()),
			));
		}
		tracing::info!(listen = %args.listen, domain = %args.domain, "driver serving the E2B API");
	}

	tokio::select! {
		() = signals.recv() => tracing::info!("shutdown requested"),
		Some(result) = servers.join_next() => {
			result.context("listener task panicked")?.context("listener failed")?;
		},
	}
	let _ = shutdown_tx.send(true);
	if let Some(node) = node {
		node.shutdown().await;
	}
	cluster.shutdown().await;
	while servers.join_next().await.is_some() {}
	if let Some(driver) = &driver {
		driver.shutdown().await;
	}
	Ok(())
}

/// Sets the 2 MiB hugetlb pool (`vm.nr_hugepages`) to `pages`; restored
/// sandbox RAM uses it (ARCHITECTURE.md §8) and falls back to 4 KiB pages once
/// it is exhausted. Needs root and free contiguous memory, so the kernel may
/// grant fewer pages; the outcome is logged.
#[cfg(target_os = "linux")]
fn reserve_hugepages(pages: u64) {
	const KNOB: &str = "/proc/sys/vm/nr_hugepages";
	if let Err(error) = fs::write(KNOB, pages.to_string()) {
		tracing::warn!(%error, pages, "cannot reserve 2 MiB pages for sandbox RAM");
		return;
	}
	let granted = fs::read_to_string(KNOB)
		.ok()
		.and_then(|value| value.trim().parse::<u64>().ok())
		.unwrap_or(0);
	if granted < pages {
		tracing::warn!(requested = pages, granted, "kernel granted fewer 2 MiB pages");
	} else {
		tracing::info!(pages, "reserved 2 MiB pages for sandbox RAM");
	}
}

async fn serve_plain(
	addr: SocketAddr,
	router: axum::Router,
	shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
	let listener = tokio::net::TcpListener::bind(addr)
		.await
		.with_context(|| format!("binding {addr}"))?
		// Responses go out in several writes (headers, body chunks); without
		// NODELAY each multi-write response stalls on Nagle + delayed ACK (~40 ms).
		.tap_io(|tcp| {
			let _ = tcp.set_nodelay(true);
		});
	axum::serve(listener, router)
		.with_graceful_shutdown(wait_shutdown(shutdown))
		.await?;
	Ok(())
}

async fn serve_resp(
	addr: SocketAddr,
	cluster: Cluster,
	shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
	let listener = tokio::net::TcpListener::bind(addr)
		.await
		.with_context(|| format!("binding {addr}"))?;
	cluster.serve_resp(listener, wait_shutdown(shutdown)).await;
	Ok(())
}

async fn wait_shutdown(mut shutdown: tokio::sync::watch::Receiver<bool>) {
	while !*shutdown.borrow() {
		if shutdown.changed().await.is_err() {
			return;
		}
	}
}

/// SIGINT/SIGTERM listeners, registered before startup so a signal that
/// arrives while roles are starting triggers a clean shutdown instead of the
/// default kill.
struct Signals {
	interrupt: Signal,
	terminate: Signal,
}

impl Signals {
	fn install() -> anyhow::Result<Self> {
		Ok(Self {
			interrupt: signal(SignalKind::interrupt()).context("installing SIGINT handler")?,
			terminate: signal(SignalKind::terminate()).context("installing SIGTERM handler")?,
		})
	}

	async fn recv(&mut self) {
		tokio::select! {
			_ = self.interrupt.recv() => {},
			_ = self.terminate.recv() => {},
		}
	}
}

fn init_tracing(filter: &str, json: bool) -> anyhow::Result<()> {
	let filter = tracing_subscriber::EnvFilter::try_new(filter).context("invalid --log filter")?;
	let builder = tracing_subscriber::fmt()
		.with_env_filter(filter)
		.with_writer(std::io::stderr);
	let result = if json {
		builder.json().try_init()
	} else {
		builder.try_init()
	};
	result.map_err(|e| anyhow::anyhow!("initializing logging: {e}"))
}

fn load_or_create_node_id(data_dir: &Path) -> anyhow::Result<NodeId> {
	let path = data_dir.join("node-id");
	match fs::read_to_string(&path) {
		Ok(raw) => raw
			.trim()
			.parse()
			.with_context(|| format!("parsing {}", path.display())),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			let id = NodeId::random();
			write_private(&path, &id.to_string())?;
			Ok(id)
		},
		Err(error) => Err(error).with_context(|| format!("reading {}", path.display())),
	}
}

fn load_or_create_secret(data_dir: &Path) -> anyhow::Result<String> {
	let path = data_dir.join("cluster-secret");
	match fs::read_to_string(&path) {
		Ok(raw) => Ok(raw.trim().to_owned()),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			let secret = hex::encode(rand::random::<[u8; 32]>());
			write_private(&path, &secret)?;
			tracing::warn!(path = %path.display(), "generated a cluster secret; share it (VMON_CLUSTER_SECRET) with every process of this cluster");
			Ok(secret)
		},
		Err(error) => Err(error).with_context(|| format!("reading {}", path.display())),
	}
}

fn write_private(path: &Path, contents: &str) -> anyhow::Result<()> {
	use std::{io::Write, os::unix::fs::OpenOptionsExt};
	let mut file = fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.mode(0o600)
		.open(path)
		.with_context(|| format!("creating {}", path.display()))?;
	file.write_all(contents.as_bytes())?;
	file.sync_all()?;
	Ok(())
}

/// `--advertise`, else the listeners' IP when they bind a specific one; `None`
/// lets the cluster layer advertise every eligible interface IP.
fn advertise(args: &ServeArgs) -> anyhow::Result<Option<Vec<IpAddr>>> {
	if !args.advertise.is_empty() {
		return Ok(Some(args.advertise.clone()));
	}
	let specific = |addr: SocketAddr| Some(addr.ip()).filter(|ip| !ip.is_unspecified());
	match (specific(args.cluster_listen), specific(args.gossip_listen)) {
		(Some(cluster), Some(gossip)) if cluster != gossip => bail!(
			"--cluster-listen ({cluster}) and --gossip-listen ({gossip}) bind different IPs; set \
			 --advertise"
		),
		(Some(ip), _) | (None, Some(ip)) => Ok(Some(vec![ip])),
		(None, None) => Ok(None),
	}
}

/// This machine's host name; empty when unavailable.
fn hostname() -> String {
	let mut buf = [0u8; 256];
	// SAFETY: `buf` is writable for `buf.len()` bytes; gethostname writes at
	// most that many and does not retain the pointer.
	let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
	if rc != 0 {
		return String::new();
	}
	let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
	String::from_utf8_lossy(&buf[..len]).into_owned()
}

fn now_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map_or(0, |elapsed| elapsed.as_millis() as u64)
}

#[cfg(test)]
mod tests {
	use clap::Parser;

	use super::*;

	#[derive(Parser)]
	struct Cli {
		#[command(flatten)]
		serve: ServeArgs,
	}

	fn parse(dns: &str) -> Result<Vec<Ipv4Addr>, clap::Error> {
		Cli::try_parse_from(["vmon", "--guest-dns", dns]).map(|cli| cli.serve.guest_dns)
	}

	#[test]
	fn guest_dns_parses_a_comma_separated_ipv4_list() {
		assert_eq!(parse("10.0.20.1,1.1.1.1").unwrap(), [
			Ipv4Addr::new(10, 0, 20, 1),
			Ipv4Addr::new(1, 1, 1, 1)
		]);
	}

	#[tokio::test]
	async fn a_data_dir_serves_one_process_and_its_restart() {
		let dir = std::env::temp_dir().join(format!("vmon-claim-{}", std::process::id()));
		fs::create_dir_all(&dir).unwrap();
		let first = claim_data_dir(&dir, Duration::ZERO).await.unwrap();
		let refused = claim_data_dir(&dir, Duration::ZERO).await.unwrap_err();
		assert!(refused.to_string().contains("another vmon process"), "{refused:#}");
		let (restarted, ()) =
			tokio::join!(claim_data_dir(&dir, Duration::from_secs(10)), async { drop(first) });
		fs::remove_dir_all(&dir).unwrap();
		restarted.expect("the claim of the process that ended is free");
	}

	#[test]
	fn guest_dns_rejects_non_ipv4_values() {
		for bad in ["dns.example.com", "10.0.20", "10.0.20.1:53", "2001:4860:4860::8888", "::1"] {
			assert!(parse(bad).is_err(), "{bad}");
		}
	}
}
