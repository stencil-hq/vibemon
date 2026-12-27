//! Build artifact store (ARCHITECTURE.md §8.1, §8.5, §8.6).
//!
//! Layout per build: `builds/<buildId>/{rootfs.ext4, snapshot/…, meta.json,
//! manifest.json, build.log}`. `meta.json` ([`ArtifactMeta`]) marks a
//! complete artifact; `manifest.json` caches the data extents and extent
//! digest of every served file ([`sparse`]) so peers can fetch and verify
//! without rehashing multi-GiB images on each request. Peer fetches transfer
//! only data extents (zstd-compressed between nodes that support it), stage
//! into a hidden directory, and are installed with one rename. An overlay
//! build's raw base already held here is hard-linked instead of transferred.

pub mod copy;
pub mod published;
pub mod sparse;

use std::{
	collections::{HashMap, HashSet},
	os::unix::fs::MetadataExt,
	path::{Component, Path, PathBuf},
	sync::Arc,
	time::{Instant, SystemTime},
};

use anyhow::{Context, Result, anyhow, bail};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use vmon_cluster::NodeId;

use crate::{
	api::{ArtifactFile, ArtifactInfo, ArtifactManifest},
	client::NodeClient,
	macos::{AUX, GuestFiles, IDENTITY},
};

/// Root filesystem image of a build.
pub const ROOTFS: &str = "rootfs.ext4";
/// VMM snapshot name (directory) inside the build directory.
pub const SNAPSHOT: &str = "snapshot";
/// Marker + metadata of a complete artifact.
pub const META: &str = "meta.json";
/// Cached manifest (file list with digests).
pub const MANIFEST: &str = "manifest.json";
/// Build log (JSON lines of `BuildLogEntry`).
pub const BUILD_LOG: &str = "build.log";
/// Throwaway disk a running macOS build checks its start command on.
pub const CHECK: &str = "check";

/// Free disk a prefetch leaves at least, beyond the bytes it transfers.
const PREFETCH_HEADROOM: u64 = 10 << 30;

/// Everything recorded about a local artifact: the shared [`ArtifactInfo`]
/// plus what is needed to cold-boot it or regenerate its snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactMeta {
	pub info:          ArtifactInfo,
	pub template_id:   String,
	/// Kernel `init=` for booting the rootfs (`/usr/sbin/init` or
	/// `/usr/bin/envd`).
	pub boot_init:     String,
	pub start_cmd:     Option<String>,
	pub ready_cmd:     Option<String>,
	/// `sha256:` digest of the guest agent installed as `/usr/bin/envd`.
	#[serde(default)]
	pub agent_digest:  String,
	pub created_at_ms: u64,
}

/// Host facts that decide whether a snapshot can be reused here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostIdentity {
	pub node_id:      NodeId,
	pub arch:         String,
	pub backend:      String,
	pub cpu_baseline: String,
}

impl HostIdentity {
	/// Whether a snapshot captured with `info` restores on this host.
	pub fn snapshot_compatible(&self, info: &ArtifactInfo) -> bool {
		info.has_snapshot
			&& info.arch == self.arch
			&& info.backend == self.backend
			&& info.cpu_baseline == self.cpu_baseline
	}
}

/// Kernel command line for booting a template rootfs with `init`
/// (shared by builds and sandbox cold boots).
pub fn kernel_cmdline(arch: &str, init: &str) -> String {
	format!("{} init={init}", base_cmdline(arch))
}

/// Arguments of every guest boot.
///
/// `aarch64`: the early console. `x86_64`: the vmon kernel's built-in KVM
/// (nested virtualization, `/dev/kvm`) enables VMX/SVM only while the guest
/// runs VMs instead of at boot, so template and pause snapshots capture it
/// off; the VMM refuses snapshots while it is on.
pub fn base_cmdline(arch: &str) -> String {
	let arch_args = if arch == "aarch64" {
		" earlycon=uart8250,mmio,0x9000000"
	} else {
		" kvm.enable_virt_at_load=0"
	};
	format!("console=ttyS0 reboot=t panic=-1{arch_args}")
}

/// Local artifact store under `<data>/builds`.
#[derive(Clone, Debug)]
pub struct ArtifactStore {
	inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
	builds:         PathBuf,
	host:           HostIdentity,
	secret:         String,
	http:           reqwest::Client,
	locks:          parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
	/// Per-build serialization of manifest hashing.
	manifest_locks: parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
	/// Operator object store: committed builds are published to
	/// `builds/<id>/`, and fetches fall back to it when no peer serves them.
	object_store:   Option<vmon_cloud::s3::S3Client>,
	/// Builds with a queued or running prefetch.
	prefetching:    parking_lot::Mutex<HashSet<String>>,
	/// One prefetch at a time: background copies neither compete for the
	/// links nor pass the disk check on the same free space.
	prefetch_slot:  tokio::sync::Semaphore,
	/// Raw images (by `(device, inode)`) found to hold manifest files of
	/// these digests by reading them: copies differ in hole layout between
	/// nodes, so their own manifest digests rarely match a peer's.
	verified_bases: parking_lot::Mutex<HashMap<(u64, u64), Vec<String>>>,
}

/// A local raw image that may hold an overlay build's base.
struct BaseCandidate {
	path:  PathBuf,
	/// Its local manifest entry (or an earlier comparison) already proves it.
	known: bool,
	inode: (u64, u64),
}

impl ArtifactStore {
	/// Opens (creating) `<data_dir>/builds`; `secret` authenticates peer
	/// fetches.
	pub fn new(
		data_dir: &Path,
		host: HostIdentity,
		secret: String,
		http: reqwest::Client,
	) -> std::io::Result<Self> {
		let builds = data_dir.join("builds");
		std::fs::create_dir_all(&builds)?;
		Ok(Self {
			inner: Arc::new(Inner {
				builds,
				host,
				secret,
				http,
				locks: parking_lot::Mutex::new(HashMap::new()),
				manifest_locks: parking_lot::Mutex::new(HashMap::new()),
				object_store: None,
				prefetching: parking_lot::Mutex::new(HashSet::new()),
				prefetch_slot: tokio::sync::Semaphore::new(1),
				verified_bases: parking_lot::Mutex::new(HashMap::new()),
			}),
		})
	}

	/// Attaches the operator object store (call before sharing the store).
	#[must_use]
	pub fn with_object_store(mut self, object_store: Option<vmon_cloud::s3::S3Client>) -> Self {
		Arc::get_mut(&mut self.inner)
			.expect("with_object_store before the store is shared")
			.object_store = object_store;
		self
	}

	/// This node's snapshot-compatibility identity.
	pub fn host(&self) -> &HostIdentity {
		&self.inner.host
	}

	/// Directory of `build_id` (validated: no path separators or dots).
	pub fn build_dir(&self, build_id: &str) -> Result<PathBuf> {
		validate_id(build_id)?;
		Ok(self.inner.builds.join(build_id))
	}

	/// `builds/<id>/rootfs.ext4`.
	pub fn rootfs_path(&self, build_id: &str) -> Result<PathBuf> {
		Ok(self.build_dir(build_id)?.join(ROOTFS))
	}

	/// `builds/<id>/snapshot` (VMM `--snapshot-root builds/<id>`, name
	/// `snapshot`).
	pub fn snapshot_dir(&self, build_id: &str) -> Result<PathBuf> {
		Ok(self.build_dir(build_id)?.join(SNAPSHOT))
	}

	/// Per-build async lock serializing fetch, regeneration, and deletion.
	pub fn lock(&self, build_id: &str) -> Arc<tokio::sync::Mutex<()>> {
		self
			.inner
			.locks
			.lock()
			.entry(build_id.to_owned())
			.or_default()
			.clone()
	}

	/// Metadata of a complete local artifact.
	pub fn local_meta(&self, build_id: &str) -> Option<ArtifactMeta> {
		let dir = self.build_dir(build_id).ok()?;
		let meta: ArtifactMeta = serde_json::from_slice(&std::fs::read(dir.join(META)).ok()?).ok()?;
		if !dir.join(ROOTFS).is_file() {
			return None;
		}
		if meta.info.has_snapshot && !dir.join(SNAPSHOT).join("current-generation").is_file() {
			return None;
		}
		Some(meta)
	}

	/// `ArtifactInfo` of a complete local artifact.
	pub fn local(&self, build_id: &str) -> Option<ArtifactInfo> {
		self.local_meta(build_id).map(|m| m.info)
	}

	/// Kernel `init=` for cold-booting a local artifact.
	pub fn boot_init(&self, build_id: &str) -> Option<String> {
		self.local_meta(build_id).map(|m| m.boot_init)
	}

	/// Build IDs with complete local artifacts, most recently finished first.
	pub fn cached_builds(&self) -> Vec<String> {
		let Ok(entries) = std::fs::read_dir(&self.inner.builds) else {
			return Vec::new();
		};
		let mut builds: Vec<(SystemTime, String)> = entries
			.filter_map(Result::ok)
			.filter_map(|entry| {
				let name = entry.file_name().into_string().ok()?;
				if name.starts_with('.') {
					return None;
				}
				let modified = std::fs::metadata(entry.path().join(META))
					.and_then(|m| m.modified())
					.ok()?;
				Some((modified, name))
			})
			.collect();
		builds.sort_unstable_by_key(|(modified, _)| std::cmp::Reverse(*modified));
		builds.into_iter().map(|(_, id)| id).collect()
	}

	/// Writes `meta.json` and a freshly hashed `manifest.json`, making the
	/// artifact complete. Returns the recorded info (with `bytes` and
	/// `base_bytes` filled in).
	pub async fn commit(&self, build_id: &str, meta: ArtifactMeta) -> Result<ArtifactInfo> {
		self.commit_files(build_id, meta, None).await
	}

	/// [`Self::commit`]. `verified` are the manifest entries of the files of a
	/// build just fetched: its manifest is written from them, so that only
	/// `meta.json`, which this node rewrites, is hashed again.
	async fn commit_files(
		&self,
		build_id: &str,
		mut meta: ArtifactMeta,
		verified: Option<Vec<ArtifactFile>>,
	) -> Result<ArtifactInfo> {
		let dir = self.build_dir(build_id)?;
		(meta.info.bytes, meta.info.base_bytes) = tokio::task::spawn_blocking({
			let dir = dir.clone();
			move || {
				let base =
					std::fs::metadata(copy::disk_base(&dir.join(ROOTFS))).map_or(0, |m| allocated(&m));
				anyhow::Ok((disk_usage(&dir)?, base))
			}
		})
		.await??;
		let _ = tokio::fs::remove_file(dir.join(MANIFEST)).await;
		write_json_atomic(&dir.join(META), &meta).await?;
		if let Some(mut files) = verified {
			let described = tokio::task::spawn_blocking({
				let dir = dir.clone();
				move || sparse::describe(&dir, META)
			})
			.await??;
			files.retain(|file| file.path != META);
			files.push(described);
			files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
			let manifest = ArtifactManifest { info: meta.info.clone(), files };
			write_json_atomic(&dir.join(MANIFEST), &manifest).await?;
		}
		if !meta.info.guest_os.is_linux() {
			// Tens of GiB, and most clusters have one Mac: hashed only when a
			// peer asks, and never published to the object store.
			return Ok(meta.info);
		}
		// Hash in the background so the build finishes without waiting; the
		// first manifest request joins the same computation.
		let store = self.clone();
		let id = build_id.to_owned();
		tokio::spawn(async move {
			if let Err(error) = store.manifest(&id).await {
				tracing::warn!(
					build_id = id,
					error = format!("{error:#}"),
					"artifact manifest hashing failed"
				);
				return;
			}
			// Make the build survive the loss of every node holding it.
			if let Err(error) = store.publish(&id).await {
				tracing::warn!(
					build_id = id,
					error = format!("{error:#}"),
					"publishing artifacts to the object store failed"
				);
			}
		});
		Ok(meta.info)
	}

	/// The manifest served to peers (`GET /artifacts/{id}/manifest`),
	/// hashing the served files on first use.
	pub async fn manifest(&self, build_id: &str) -> Result<Option<ArtifactManifest>> {
		if self.local_meta(build_id).is_none() {
			return Ok(None);
		}
		// Detached: hashing a multi-GiB image outlasts a peer's 30 s request
		// timeout, and dropping the request must not throw the work away, or
		// no peer could ever fetch a build whose manifest isn't cached yet.
		// The next request reads the manifest this task writes.
		let store = self.clone();
		let id = build_id.to_owned();
		tokio::spawn(async move { store.compute_manifest(&id).await })
			.await
			.context("hashing the artifact manifest")?
	}

	/// [`Self::manifest`]'s cached-or-hashed manifest, under the build's
	/// manifest lock.
	async fn compute_manifest(&self, build_id: &str) -> Result<Option<ArtifactManifest>> {
		let Some(meta) = self.local_meta(build_id) else {
			return Ok(None);
		};
		let dir = self.build_dir(build_id)?;
		let lock = self
			.inner
			.manifest_locks
			.lock()
			.entry(build_id.to_owned())
			.or_default()
			.clone();
		let _guard = lock.lock().await;
		if let Ok(bytes) = tokio::fs::read(dir.join(MANIFEST)).await
			&& let Ok(manifest) = serde_json::from_slice::<ArtifactManifest>(&bytes)
			&& manifest.info == meta.info
		{
			return Ok(Some(manifest));
		}
		let files = tokio::task::spawn_blocking({
			let dir = dir.clone();
			move || hash_tree(&dir)
		})
		.await??;
		let manifest = ArtifactManifest { info: meta.info, files };
		write_json_atomic(&dir.join(MANIFEST), &manifest).await?;
		Ok(Some(manifest))
	}

	/// Resolves a served file and its manifest entry: only paths listed in
	/// the manifest are exposed.
	pub async fn served_file(
		&self,
		build_id: &str,
		rel: &str,
	) -> Result<Option<(PathBuf, ArtifactFile)>> {
		let Some(manifest) = self.manifest(build_id).await? else {
			return Ok(None);
		};
		let Some(file) = manifest.files.into_iter().find(|f| f.path == rel) else {
			return Ok(None);
		};
		Ok(Some((self.build_dir(build_id)?.join(safe_relative(rel)?), file)))
	}

	/// Removes a build's artifacts (GC). Returns whether anything existed.
	pub async fn delete(&self, build_id: &str) -> Result<bool> {
		let lock = self.lock(build_id);
		let _guard = lock.lock().await;
		let dir = self.build_dir(build_id)?;
		if !tokio::fs::try_exists(&dir).await.unwrap_or(false) {
			return Ok(false);
		}
		let trash = self
			.inner
			.builds
			.join(format!(".trash-{build_id}-{:08x}", rand::random::<u32>()));
		tokio::fs::rename(&dir, &trash)
			.await
			.with_context(|| format!("removing {}", dir.display()))?;
		tokio::fs::remove_dir_all(&trash).await?;
		Ok(true)
	}

	/// Removes the outputs of a build that did not complete: rootfs (with
	/// its overlay base or macOS files), snapshot, meta, manifest, and a
	/// macOS build's throwaway disk. Logs stay.
	pub fn discard_outputs(&self, build_id: &str) {
		let Ok(dir) = self.build_dir(build_id) else {
			return;
		};
		let _ = GuestFiles::new(&dir, dir.join(ROOTFS)).remove();
		for file in [META, MANIFEST] {
			let _ = std::fs::remove_file(dir.join(file));
		}
		let _ = std::fs::remove_dir_all(dir.join(SNAPSHOT));
		let _ = std::fs::remove_dir_all(dir.join(CHECK));
	}

	/// Reclaims what a previous process left unfinished. Call once at
	/// startup, before builds, fetches, or deletions run: hidden `.trash-*`
	/// and `.incoming-*` directories of interrupted deletions and peer
	/// fetches, and the outputs of builds without `meta.json` (builds cut off
	/// by the restart; their logs stay for `GET /builds/{id}`).
	pub fn sweep_interrupted(&self) {
		let entries = match std::fs::read_dir(&self.inner.builds) {
			Ok(entries) => entries,
			Err(error) => {
				tracing::warn!(%error, "listing builds for cleanup");
				return;
			},
		};
		for entry in entries.filter_map(Result::ok) {
			let Ok(name) = entry.file_name().into_string() else {
				continue;
			};
			let path = entry.path();
			if name.starts_with('.') {
				if let Err(error) = std::fs::remove_dir_all(&path) {
					tracing::warn!(%error, path = %path.display(), "removing an interrupted artifact operation");
				}
			} else if !path.join(META).exists()
				&& (path.join(ROOTFS).exists() || path.join(SNAPSHOT).exists())
			{
				tracing::info!(build = name, "discarding outputs of an interrupted build");
				self.discard_outputs(&name);
			}
		}
	}

	/// Installs a snapshot-as-template build captured from a running sandbox:
	/// moves `snapshot_dir` and `files` (same filesystem) into
	/// `builds/<build_id>/` and commits `meta` (node identity fields are set
	/// from this host, `has_snapshot` follows whether a snapshot was given,
	/// `created_at_ms` is now).
	pub async fn install_snapshot_build(
		&self,
		build_id: &str,
		snapshot_dir: Option<&Path>,
		files: GuestFiles,
		meta: ArtifactMeta,
	) -> Result<ArtifactInfo> {
		let lock = self.lock(build_id);
		let _guard = lock.lock().await;
		let dir = self.build_dir(build_id)?;
		if tokio::fs::try_exists(&dir.join(META))
			.await
			.unwrap_or(false)
		{
			bail!("build {build_id} already has artifacts");
		}
		tokio::fs::create_dir_all(&dir).await?;
		let to = GuestFiles::new(&dir, dir.join(ROOTFS));
		let guest_os = meta.info.guest_os;
		tokio::task::spawn_blocking(move || {
			files
				.move_to(&to, guest_os)
				.with_context(|| format!("moving {}", files.disk.display()))
		})
		.await?
		.with_context(|| format!("installing {build_id}"))?;
		if let Some(snapshot) = snapshot_dir {
			tokio::fs::rename(snapshot, dir.join(SNAPSHOT))
				.await
				.with_context(|| format!("moving {} into {build_id}", snapshot.display()))?;
		}
		let host = &self.inner.host;
		let meta = ArtifactMeta {
			info: ArtifactInfo {
				build_id: build_id.to_owned(),
				node_id: host.node_id,
				arch: host.arch.clone(),
				backend: host.backend.clone(),
				cpu_baseline: host.cpu_baseline.clone(),
				has_snapshot: snapshot_dir.is_some(),
				..meta.info
			},
			created_at_ms: now_ms(),
			..meta
		};
		self.commit(build_id, meta).await
	}

	/// Fetches a build's artifacts from the first reachable peer in
	/// `sources`, verifying every file against the peer's manifest, and
	/// installs them atomically. The snapshot is only transferred when it is
	/// compatible with this host; otherwise the installed meta has
	/// `has_snapshot = false` and the caller regenerates it.
	pub async fn fetch(&self, build_id: &str, sources: &[String]) -> Result<ArtifactMeta> {
		let mut errors = Vec::new();
		for source in sources {
			match self.fetch_from(build_id, source).await {
				Ok(meta) => return Ok(meta),
				Err(error) => {
					tracing::warn!(
						build_id,
						source,
						error = format!("{error:#}"),
						"artifact fetch failed"
					);
					errors.push(format!("{source}: {error:#}"));
				},
			}
		}
		if let Some(s3) = &self.inner.object_store {
			match self.fetch_published(build_id, s3).await {
				Ok(meta) => return Ok(meta),
				Err(error) => errors.push(format!("object store: {error:#}")),
			}
		}
		if errors.is_empty() {
			bail!("build {build_id} is not available locally and no artifact sources were given");
		}
		Err(anyhow!("fetching artifacts of {build_id} failed: {}", errors.join("; ")))
	}

	/// Node API client for the peer at `cluster_url`, authenticated and
	/// pooled like artifact fetches.
	pub(crate) fn peer(&self, cluster_url: &str) -> Result<NodeClient, crate::client::NodeError> {
		NodeClient::new(cluster_url, &self.inner.secret, self.inner.http.clone())
	}

	async fn fetch_from(&self, build_id: &str, source: &str) -> Result<ArtifactMeta> {
		let client = self.peer(source)?;
		let manifest = client.artifact_manifest(build_id).await?;
		self
			.install_fetched(build_id, &manifest, |path| {
				let (client, path) = (client.clone(), path.to_owned());
				async move {
					let response = client.artifact_extents(build_id, &path).await?;
					let encoding = response
						.headers()
						.get(http::header::CONTENT_ENCODING)
						.map(|value| value.to_str().unwrap_or("?").to_ascii_lowercase());
					let body: published::ByteStream =
						Box::pin(response.bytes_stream().map_err(anyhow::Error::from));
					Ok(match encoding.as_deref() {
						None | Some("identity") => body,
						Some("zstd") => Box::pin(sparse::zstd_decode(body)),
						Some(other) => {
							bail!("peer sent {path} with unsupported Content-Encoding {other}")
						},
					})
				}
			})
			.await
	}

	/// Copies `build_id` here in the background unless it is held or already
	/// queued: one prefetch at a time, each skipped when the files to
	/// transfer (from the first source serving the manifest) would leave less
	/// than [`PREFETCH_HEADROOM`] of free disk; then `ensure(build_id,
	/// sources)` does the copy (taking the per-build lock, so a create of the
	/// build waits for it). Returns the task, or `None` when skipped at once.
	pub fn prefetch<F, Fut>(
		&self,
		build_id: &str,
		sources: Vec<String>,
		ensure: F,
	) -> Result<Option<tokio::task::JoinHandle<()>>>
	where
		F: FnOnce(String, Vec<String>) -> Fut + Send + 'static,
		Fut: Future<Output = Result<()>> + Send,
	{
		validate_id(build_id)?;
		if self.local_meta(build_id).is_some() {
			tracing::debug!(build_id, "prefetch skipped: artifacts held");
			return Ok(None);
		}
		if !self.inner.prefetching.lock().insert(build_id.to_owned()) {
			tracing::debug!(build_id, "prefetch skipped: already queued");
			return Ok(None);
		}
		let (store, id) = (self.clone(), build_id.to_owned());
		Ok(Some(tokio::spawn(async move {
			let result = async {
				let _slot = store.inner.prefetch_slot.acquire().await?;
				if store.local_meta(&id).is_some() {
					return Ok(None);
				}
				let need = store.prefetch_bytes(&id, &sources).await?;
				let free = crate::host::disk_free_mb(&store.inner.builds).saturating_mul(1 << 20);
				if free < need.saturating_add(PREFETCH_HEADROOM) {
					tracing::warn!(
						build_id = id,
						need,
						free,
						headroom = PREFETCH_HEADROOM,
						"prefetch skipped: not enough free disk"
					);
					return Ok(None);
				}
				tracing::info!(build_id = id, need, ?sources, "prefetching artifacts");
				let started = Instant::now();
				ensure(id.clone(), sources).await?;
				anyhow::Ok(Some((need, started.elapsed())))
			}
			.await;
			store.inner.prefetching.lock().remove(&id);
			match result {
				Ok(Some((need, elapsed))) => tracing::info!(
					build_id = id,
					need,
					secs = elapsed.as_secs_f64(),
					"prefetched artifacts"
				),
				Ok(None) => {},
				Err(error) => tracing::warn!(
					build_id = id,
					error = format!("{error:#}"),
					"prefetching artifacts failed"
				),
			}
		})))
	}

	/// Data bytes a fetch of `build_id` would transfer, from the first source
	/// serving its manifest (an overlay base held here does not count).
	async fn prefetch_bytes(&self, build_id: &str, sources: &[String]) -> Result<u64> {
		let mut errors = Vec::new();
		for source in sources {
			let manifest = match self.peer(source)?.artifact_manifest(build_id).await {
				Ok(manifest) => manifest,
				Err(error) => {
					errors.push(format!("{source}: {error}"));
					continue;
				},
			};
			let with_snapshot = self.inner.host.snapshot_compatible(&manifest.info);
			let base = copy::disk_base(Path::new(ROOTFS));
			let mut need = 0u64;
			for file in select_fetch_files(&manifest, with_snapshot)? {
				if Path::new(&file.path) == base
					&& !self
						.base_candidates(&file, &manifest.info, build_id)
						.is_empty()
				{
					continue;
				}
				need = need.saturating_add(file.extents.iter().map(|e| e[1]).sum());
			}
			return Ok(need);
		}
		bail!("no source served the manifest of {build_id}: {}", errors.join("; "))
	}

	/// Local raw images that may hold `wanted` (the overlay base of
	/// `info`'s build): exactly matching manifest entries first, then the
	/// raw image of `info.base_build_id` (a raw build of that id, or the base
	/// of a build stacked on it), deduplicated by inode.
	fn base_candidates(
		&self,
		wanted: &ArtifactFile,
		info: &ArtifactInfo,
		exclude: &str,
	) -> Vec<BaseCandidate> {
		let base = copy::disk_base(Path::new(ROOTFS));
		let mut found = Vec::new();
		for id in self.cached_builds() {
			if id == exclude {
				continue;
			}
			let Some(meta) = self.local_meta(&id) else {
				continue;
			};
			let dir = self.inner.builds.join(&id);
			// The build's raw image and the build it belongs to.
			let (rel, raw_of) = if dir.join(&base).is_file() {
				(base.clone(), meta.info.base_build_id.as_deref())
			} else {
				(PathBuf::from(ROOTFS), Some(id.as_str()))
			};
			let path = dir.join(&rel);
			let Ok(file_meta) = std::fs::metadata(&path) else {
				continue;
			};
			if file_meta.len() != wanted.size {
				continue;
			}
			let inode = (file_meta.dev(), file_meta.ino());
			let known = self
				.inner
				.verified_bases
				.lock()
				.get(&inode)
				.is_some_and(|digests| digests.contains(&wanted.sha256))
				|| std::fs::read(dir.join(MANIFEST))
					.ok()
					.and_then(|bytes| serde_json::from_slice::<ArtifactManifest>(&bytes).ok())
					.is_some_and(|manifest| {
						manifest.files.iter().any(|f| {
							Path::new(&f.path) == rel
								&& (f.size, &f.sha256, &f.extents)
									== (wanted.size, &wanted.sha256, &wanted.extents)
						})
					});
			let hinted = raw_of.is_some() && raw_of == info.base_build_id.as_deref();
			if known || hinted {
				found.push(BaseCandidate { path, known, inode });
			}
		}
		found.sort_by_key(|c| !c.known);
		let mut seen = HashSet::new();
		found.retain(|c| seen.insert(c.inode));
		found
	}

	/// Hard-links a local raw image holding `wanted` (`info`'s overlay base)
	/// to `dest`. A candidate not proven by a manifest entry is compared
	/// byte for byte after linking (the link pins it).
	async fn link_local_base(
		&self,
		wanted: &ArtifactFile,
		info: &ArtifactInfo,
		dest: &Path,
	) -> bool {
		let candidates = tokio::task::spawn_blocking({
			let (store, wanted, info) = (self.clone(), wanted.clone(), info.clone());
			move || store.base_candidates(&wanted, &info, &info.build_id)
		})
		.await
		.unwrap_or_default();
		for candidate in candidates {
			if let Err(error) = tokio::fs::hard_link(&candidate.path, dest).await {
				tracing::warn!(path = %candidate.path.display(), %error, "linking a local overlay base failed");
				continue;
			}
			let started = Instant::now();
			let matches = candidate.known
				|| tokio::task::spawn_blocking({
					let (dest, wanted) = (dest.to_owned(), wanted.clone());
					move || sparse::matches(&dest, &wanted)
				})
				.await
				.is_ok_and(|r| r.unwrap_or(false));
			if matches {
				if !candidate.known {
					let mut verified = self.inner.verified_bases.lock();
					verified
						.entry(candidate.inode)
						.or_default()
						.push(wanted.sha256.clone());
				}
				tracing::info!(
					build_id = info.build_id,
					base = %candidate.path.display(),
					compared_secs = started.elapsed().as_secs_f64(),
					"reusing a local overlay base"
				);
				return true;
			}
			let _ = tokio::fs::remove_file(dest).await;
		}
		false
	}

	/// Downloads the files of `manifest` (snapshot only when compatible here)
	/// through `open`, verifies them, and installs and commits the build.
	async fn install_fetched<F, Fut>(
		&self,
		build_id: &str,
		manifest: &ArtifactManifest,
		open: F,
	) -> Result<ArtifactMeta>
	where
		F: Fn(&str) -> Fut,
		Fut: Future<Output = Result<published::ByteStream>>,
	{
		let with_snapshot = self.inner.host.snapshot_compatible(&manifest.info);
		let wanted = select_fetch_files(manifest, with_snapshot)?;
		let staging = self
			.inner
			.builds
			.join(format!(".incoming-{build_id}-{:08x}", rand::random::<u32>()));
		let result = async {
			for file in &wanted {
				let dest = staging.join(safe_relative(&file.path)?);
				if let Some(parent) = dest.parent() {
					tokio::fs::create_dir_all(parent).await?;
				}
				if Path::new(&file.path) == copy::disk_base(Path::new(ROOTFS))
					&& self.link_local_base(file, &manifest.info, &dest).await
				{
					continue;
				}
				let stream = open(&file.path).await?;
				sparse::write_extents(stream, file, &dest)
					.await
					.with_context(|| format!("fetching {}", file.path))?;
			}
			let mut meta: ArtifactMeta =
				serde_json::from_slice(&tokio::fs::read(staging.join(META)).await?)
					.context("peer meta.json")?;
			if meta.info.build_id != build_id {
				bail!("peer meta.json describes build {}", meta.info.build_id);
			}
			meta.info.node_id = self.inner.host.node_id;
			meta.info.has_snapshot = with_snapshot;
			let dir = self.build_dir(build_id)?;
			if tokio::fs::try_exists(&dir).await.unwrap_or(false) {
				let stale = self
					.inner
					.builds
					.join(format!(".trash-{build_id}-{:08x}", rand::random::<u32>()));
				tokio::fs::rename(&dir, &stale).await?;
				let _ = tokio::fs::remove_dir_all(&stale).await;
			}
			tokio::fs::rename(&staging, &dir).await?;
			Ok(meta)
		}
		.await;
		if result.is_err() {
			let _ = tokio::fs::remove_dir_all(&staging).await;
		}
		let meta = result?;
		self
			.commit_files(build_id, meta.clone(), Some(wanted))
			.await?;
		Ok(meta)
	}
}

/// Files to fetch from a peer manifest: the rootfs, its macOS files and meta
/// always, the snapshot only when reusable here. Rejects manifests missing any.
fn select_fetch_files(
	manifest: &ArtifactManifest,
	with_snapshot: bool,
) -> Result<Vec<ArtifactFile>> {
	let macos: &[&str] = if manifest.info.guest_os.is_linux() {
		&[]
	} else {
		&[AUX, IDENTITY]
	};
	for required in [ROOTFS, META].iter().chain(macos) {
		if !manifest.files.iter().any(|f| f.path == *required) {
			bail!("peer manifest lacks {required}");
		}
	}
	let snapshot_prefix = format!("{SNAPSHOT}/");
	if with_snapshot
		&& !manifest
			.files
			.iter()
			.any(|f| f.path == format!("{SNAPSHOT}/current-generation"))
	{
		bail!("peer manifest claims a snapshot but lacks {SNAPSHOT}/current-generation");
	}
	manifest
		.files
		.iter()
		.filter(|f| with_snapshot || !f.path.starts_with(&snapshot_prefix))
		.map(|f| {
			safe_relative(&f.path)?;
			if f.sha256.len() != 64 || !f.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
				bail!("peer manifest has an invalid digest for {}", f.path);
			}
			sparse::validate(f)?;
			Ok(f.clone())
		})
		.collect()
}

/// Rejects anything but plain relative paths (`a/b`), preventing traversal.
fn safe_relative(rel: &str) -> Result<PathBuf> {
	let path = Path::new(rel);
	if rel.is_empty() || !path.components().all(|c| matches!(c, Component::Normal(_))) {
		bail!("invalid artifact path {rel:?}");
	}
	Ok(path.to_path_buf())
}

fn validate_id(id: &str) -> Result<()> {
	if id.is_empty()
		|| id.len() > 64
		|| !id
			.bytes()
			.all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
	{
		bail!("invalid build id {id:?}");
	}
	Ok(())
}

/// Hashes every served file of a build directory: `rootfs.ext4` (plus its
/// raw base `rootfs.ext4.base` when it is a block overlay, or the files beside
/// a macOS disk), `meta.json`, and everything below `snapshot/`, sorted by
/// path.
fn hash_tree(dir: &Path) -> Result<Vec<ArtifactFile>> {
	let mut files = Vec::new();
	for name in [ROOTFS, META] {
		files.push(sparse::describe(dir, name)?);
	}
	let base = copy::disk_base(Path::new(ROOTFS));
	for name in [base.to_string_lossy().as_ref(), AUX, IDENTITY] {
		if dir.join(name).is_file() {
			files.push(sparse::describe(dir, name)?);
		}
	}
	let snapshot = dir.join(SNAPSHOT);
	if snapshot.is_dir() {
		let mut stack = vec![snapshot];
		while let Some(current) = stack.pop() {
			for entry in std::fs::read_dir(&current)? {
				let entry = entry?;
				let file_type = entry.file_type()?;
				let name = entry.file_name();
				if name.to_string_lossy().ends_with(".tmp") {
					continue;
				}
				if file_type.is_dir() {
					stack.push(entry.path());
				} else if file_type.is_file() {
					let rel = entry
						.path()
						.strip_prefix(dir)
						.map_err(|e| anyhow!("{e}"))?
						.to_string_lossy()
						.replace('\\', "/");
					files.push(sparse::describe(dir, &rel)?);
				}
			}
		}
	}
	files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
	Ok(files)
}

/// Allocated bytes of a directory tree (sparse files count what they use).
pub(crate) fn disk_usage(dir: &Path) -> Result<u64> {
	let mut total = 0u64;
	let mut stack = vec![dir.to_path_buf()];
	while let Some(current) = stack.pop() {
		for entry in std::fs::read_dir(&current)? {
			let entry = entry?;
			let meta = entry.metadata()?;
			if meta.is_dir() {
				stack.push(entry.path());
			} else {
				total += allocated(&meta);
			}
		}
	}
	Ok(total)
}

#[cfg(unix)]
fn allocated(meta: &std::fs::Metadata) -> u64 {
	use std::os::unix::fs::MetadataExt;
	meta.blocks() * 512
}

#[cfg(not(unix))]
fn allocated(meta: &std::fs::Metadata) -> u64 {
	meta.len()
}

/// Writes JSON via a temp file + rename.
pub async fn write_json_atomic<T: Serialize + Sync + ?Sized>(path: &Path, value: &T) -> Result<()> {
	let tmp = path.with_extension(format!("tmp-{:08x}", rand::random::<u32>()));
	let bytes = serde_json::to_vec_pretty(value)?;
	tokio::fs::write(&tmp, bytes)
		.await
		.with_context(|| format!("writing {}", tmp.display()))?;
	tokio::fs::rename(&tmp, path)
		.await
		.with_context(|| format!("installing {}", path.display()))?;
	Ok(())
}

/// Wall-clock milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
	SystemTime::now()
		.duration_since(SystemTime::UNIX_EPOCH)
		.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
	use std::collections::BTreeMap;

	use super::*;

	fn host() -> HostIdentity {
		HostIdentity {
			node_id:      NodeId(7),
			arch:         "aarch64".into(),
			backend:      "hvf".into(),
			cpu_baseline: "m4".into(),
		}
	}

	fn info(id: &str) -> ArtifactInfo {
		ArtifactInfo {
			build_id:        id.into(),
			node_id:         NodeId(1),
			arch:            "aarch64".into(),
			guest_os:        crate::api::GuestOs::Linux,
			backend:         "hvf".into(),
			cpu_baseline:    "m4".into(),
			has_snapshot:    true,
			bytes:           0,
			base_build_id:   None,
			base_bytes:      0,
			envd_version:    "0.6.4".into(),
			vcpus:           2,
			memory_mb:       512,
			disk_mb:         1024,
			default_user:    "user".into(),
			default_workdir: None,
			env:             BTreeMap::new(),
		}
	}

	fn meta(id: &str) -> ArtifactMeta {
		ArtifactMeta {
			info:          info(id),
			template_id:   "t".into(),
			boot_init:     "/usr/sbin/init".into(),
			start_cmd:     None,
			ready_cmd:     None,
			agent_digest:  String::new(),
			created_at_ms: 1,
		}
	}

	/// A host on `backend` (otherwise like [`host`]).
	pub(super) fn host_with(backend: &str) -> HostIdentity {
		HostIdentity { backend: backend.into(), ..host() }
	}

	/// A store holding the committed build `id` (sparse rootfs + snapshot).
	pub(super) async fn committed_build(
		id: &str,
		host: HostIdentity,
		object_store: Option<vmon_cloud::s3::S3Client>,
	) -> (tempfile::TempDir, ArtifactStore) {
		let dir = tempfile::tempdir().unwrap();
		let store = ArtifactStore::new(dir.path(), host, "s".into(), reqwest::Client::new())
			.unwrap()
			.with_object_store(object_store);
		let build = store.build_dir(id).unwrap();
		std::fs::create_dir_all(build.join(SNAPSHOT)).unwrap();
		let rootfs = std::fs::File::create(build.join(ROOTFS)).unwrap();
		rootfs.set_len(16 << 20).unwrap();
		std::os::unix::fs::FileExt::write_all_at(&rootfs, &[7; 4096], 8 << 20).unwrap();
		std::fs::write(build.join("snapshot/current-generation"), "1").unwrap();
		std::fs::write(build.join("snapshot/memory.1.bin"), vec![3; 8192]).unwrap();
		write_json_atomic(&build.join(META), &meta(id))
			.await
			.unwrap();
		store.manifest(id).await.unwrap().unwrap();
		(dir, store)
	}

	fn file(path: &str) -> ArtifactFile {
		ArtifactFile {
			path:    path.into(),
			size:    1,
			sha256:  "a".repeat(64),
			extents: vec![[0, 1]],
		}
	}

	#[test]
	fn snapshot_reuse_requires_matching_arch_backend_and_baseline() {
		let host = host();
		assert!(host.snapshot_compatible(&info("b")));
		for mutate in [
			(|i: &mut ArtifactInfo| i.arch = "x86_64".into()) as fn(&mut ArtifactInfo),
			|i| i.backend = "kvm".into(),
			|i| i.cpu_baseline = "m1".into(),
			|i| i.has_snapshot = false,
		] {
			let mut other = info("b");
			mutate(&mut other);
			assert!(!host.snapshot_compatible(&other));
		}
	}

	#[test]
	fn fetch_selection_skips_incompatible_snapshot_and_rejects_bad_manifests() {
		let manifest = ArtifactManifest {
			info:  info("b"),
			files: vec![
				file(META),
				file(ROOTFS),
				file("snapshot/current-generation"),
				file("snapshot/memory.1.bin"),
			],
		};
		assert_eq!(select_fetch_files(&manifest, true).unwrap().len(), 4);
		let without: Vec<String> = select_fetch_files(&manifest, false)
			.unwrap()
			.into_iter()
			.map(|f| f.path)
			.collect();
		assert_eq!(without, [META, ROOTFS]);

		let mut traversal = manifest.clone();
		traversal.files.push(file("../../etc/passwd"));
		assert!(select_fetch_files(&traversal, false).is_err());
		let mut bad_digest = manifest.clone();
		bad_digest.files[0].sha256 = "zz".into();
		assert!(select_fetch_files(&bad_digest, false).is_err());
		let mut bad_extents = manifest;
		bad_extents.files[0].extents = vec![[0, 2]];
		assert!(select_fetch_files(&bad_extents, false).is_err(), "extent past the size");
		let no_rootfs = ArtifactManifest { info: info("b"), files: vec![file(META)] };
		assert!(select_fetch_files(&no_rootfs, false).is_err());
		let no_generation =
			ArtifactManifest { info: info("b"), files: vec![file(META), file(ROOTFS)] };
		assert!(select_fetch_files(&no_generation, true).is_err());
	}

	#[tokio::test]
	async fn commit_hashes_served_files_and_manifest_exposes_only_them() {
		let data = tempfile::tempdir().unwrap();
		let store =
			ArtifactStore::new(data.path(), host(), "s".into(), reqwest::Client::new()).unwrap();
		let dir = store.build_dir("b1").unwrap();
		std::fs::create_dir_all(dir.join(SNAPSHOT)).unwrap();
		std::fs::write(dir.join(ROOTFS), b"rootfs").unwrap();
		std::fs::write(dir.join(SNAPSHOT).join("current-generation"), b"1").unwrap();
		std::fs::write(dir.join(BUILD_LOG), b"{}").unwrap();
		assert!(store.local("b1").is_none(), "no meta yet = incomplete");

		store.commit("b1", meta("b1")).await.unwrap();
		let manifest = store.manifest("b1").await.unwrap().unwrap();
		let paths: Vec<&str> = manifest.files.iter().map(|f| f.path.as_str()).collect();
		assert_eq!(paths, [META, ROOTFS, "snapshot/current-generation"]);
		let rootfs = manifest.files.iter().find(|f| f.path == ROOTFS).unwrap();
		let mut expected = sparse::ExtentHasher::default();
		expected.extent([0, 6]);
		expected.update(b"rootfs");
		assert_eq!(rootfs.sha256, expected.finish(6));
		assert_eq!((rootfs.size, rootfs.extents.as_slice()), (6, [[0, 6]].as_slice()));
		assert!(store.served_file("b1", BUILD_LOG).await.unwrap().is_none());
		assert!(store.served_file("b1", ROOTFS).await.unwrap().is_some());
		assert_eq!(store.cached_builds(), ["b1"]);
		assert_eq!(store.boot_init("b1").as_deref(), Some("/usr/sbin/init"));

		// A snapshot-claiming meta without the generation file is not complete.
		std::fs::remove_file(dir.join(SNAPSHOT).join("current-generation")).unwrap();
		assert!(store.local("b1").is_none());
		assert!(store.delete("b1").await.unwrap());
		assert!(!dir.exists());
		assert!(!store.delete("b1").await.unwrap());
	}

	#[tokio::test]
	async fn a_macos_build_is_served_and_fetched_with_all_its_files() {
		let data = tempfile::tempdir().unwrap();
		let store =
			ArtifactStore::new(data.path(), host(), "s".into(), reqwest::Client::new()).unwrap();
		let dir = store.build_dir("m1").unwrap();
		std::fs::create_dir_all(&dir).unwrap();
		for file in [ROOTFS, AUX, IDENTITY] {
			std::fs::write(dir.join(file), file).unwrap();
		}
		let mut macos = meta("m1");
		macos.info.guest_os = crate::api::GuestOs::Macos;
		macos.info.has_snapshot = false;
		store.commit("m1", macos).await.unwrap();

		let mut manifest = store.manifest("m1").await.unwrap().unwrap();
		let fetched = select_fetch_files(&manifest, false).unwrap();
		let paths: Vec<&str> = fetched.iter().map(|f| f.path.as_str()).collect();
		assert_eq!(paths, [AUX, IDENTITY, META, ROOTFS]);
		// Without its boot storage the disk cannot start: not a copy.
		manifest.files.retain(|f| f.path != AUX);
		select_fetch_files(&manifest, false).unwrap_err();
	}

	#[tokio::test]
	async fn a_manifest_request_dropped_mid_hash_still_caches_it() {
		let data = tempfile::tempdir().unwrap();
		let store =
			ArtifactStore::new(data.path(), host(), "s".into(), reqwest::Client::new()).unwrap();
		let dir = store.build_dir("b1").unwrap();
		std::fs::create_dir_all(dir.join(SNAPSHOT)).unwrap();
		// Enough that hashing it outlasts the one poll below.
		std::fs::write(dir.join(ROOTFS), vec![1u8; 32 << 20]).unwrap();
		std::fs::write(dir.join(SNAPSHOT).join("current-generation"), b"1").unwrap();
		store.commit("b1", meta("b1")).await.unwrap();
		store.manifest("b1").await.unwrap().unwrap();
		std::fs::remove_file(dir.join(MANIFEST)).unwrap();

		// One poll starts the hashing, then the request is dropped, as a
		// peer's timed-out request is.
		let dropped = tokio::time::timeout(std::time::Duration::ZERO, store.manifest("b1")).await;
		assert!(dropped.is_err(), "the request was not dropped mid-hash");
		let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
		while !dir.join(MANIFEST).exists() {
			assert!(tokio::time::Instant::now() < deadline, "the dropped hashing was discarded");
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	}

	#[tokio::test]
	async fn startup_sweep_discards_interrupted_builds_and_operations() {
		let (data, store) = committed_build("done", host(), None).await;
		let builds = data.path().join("builds");
		let names = |dir: &Path| {
			let mut names: Vec<String> = std::fs::read_dir(dir)
				.unwrap()
				.map(|e| e.unwrap().file_name().into_string().unwrap())
				.collect();
			names.sort();
			names
		};
		// A build cut off by a restart: partial disk pair, snapshot, log.
		let cut = store.build_dir("cut").unwrap();
		std::fs::create_dir_all(cut.join(SNAPSHOT)).unwrap();
		std::fs::write(cut.join(ROOTFS), b"overlay").unwrap();
		std::fs::write(copy::disk_base(&cut.join(ROOTFS)), b"base").unwrap();
		std::fs::write(cut.join(SNAPSHOT).join("memory.1.bin"), b"ram").unwrap();
		std::fs::write(cut.join(BUILD_LOG), b"{}").unwrap();
		// Interrupted deletion and peer fetch.
		for leftover in [".trash-old-0123abcd", ".incoming-new-89abcdef"] {
			std::fs::create_dir_all(builds.join(leftover)).unwrap();
			std::fs::write(builds.join(leftover).join(ROOTFS), b"x").unwrap();
		}

		store.sweep_interrupted();
		assert_eq!(names(&builds), ["cut", "done"]);
		assert_eq!(names(&cut), [BUILD_LOG], "only the log of the cut-off build stays");
		assert!(store.local("done").is_some(), "complete builds are untouched");
	}

	/// How a fake peer serves files.
	#[derive(Clone, Copy, Default, PartialEq, Eq)]
	enum Peer {
		/// Like this version: zstd when asked.
		#[default]
		Current,
		/// Predates compression: ignores `Accept-Encoding`.
		Old,
		/// [`Peer::Old`] that corrupts `rootfs.ext4`.
		TamperPlain,
		/// [`Peer::Current`] that corrupts the compressed `rootfs.ext4`.
		TamperCompressed,
		/// Claims a `rootfs.ext4` of 4 EiB of data.
		HugeManifest,
	}

	/// A node API fake serving a store's artifacts through the real file
	/// responses, recording what it sends.
	struct FakePeer {
		url:       String,
		/// Body bytes sent per file path.
		served:    Arc<parking_lot::Mutex<HashMap<String, u64>>>,
		/// `Content-Encoding` of every file response (`""` for none).
		encodings: Arc<parking_lot::Mutex<Vec<String>>>,
	}

	async fn serve_peer(store: ArtifactStore, mode: Peer) -> FakePeer {
		use axum::{
			Json, Router, body::Body, extract::Path as UrlPath, http::HeaderMap, response::Response,
			routing::get,
		};
		let served: Arc<parking_lot::Mutex<HashMap<String, u64>>> = Arc::default();
		let encodings: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
		let manifest_store = store.clone();
		let files = {
			let (served, encodings) = (Arc::clone(&served), Arc::clone(&encodings));
			move |UrlPath((id, path)): UrlPath<(String, String)>, mut headers: HeaderMap| {
				let (store, served, encodings) = (store.clone(), served.clone(), encodings.clone());
				async move {
					if matches!(mode, Peer::Old | Peer::TamperPlain) {
						headers.remove(http::header::ACCEPT_ENCODING);
					}
					let (file, entry) = store.served_file(&id, &path).await.unwrap().unwrap();
					let response =
						crate::build::routes::file_response(file, entry, true, &headers).await;
					let (parts, body) = response.into_parts();
					let mut bytes = axum::body::to_bytes(body, usize::MAX)
						.await
						.unwrap()
						.to_vec();
					let encoding = parts
						.headers
						.get(http::header::CONTENT_ENCODING)
						.map_or("", |v| v.to_str().unwrap())
						.to_owned();
					if matches!(mode, Peer::TamperPlain | Peer::TamperCompressed) && path == ROOTFS {
						let middle = bytes.len() / 2;
						bytes[middle] ^= 0xff;
					}
					*served.lock().entry(path).or_default() += bytes.len() as u64;
					encodings.lock().push(encoding);
					Response::from_parts(parts, Body::from(bytes))
				}
			}
		};
		let app = Router::new()
			.route(
				"/node/v1/artifacts/{id}/manifest",
				get(move |UrlPath(id): UrlPath<String>| {
					let store = manifest_store.clone();
					async move {
						let mut manifest = store.manifest(&id).await.unwrap().unwrap();
						if mode == Peer::HugeManifest {
							let rootfs = manifest
								.files
								.iter_mut()
								.find(|f| f.path == ROOTFS)
								.unwrap();
							(rootfs.size, rootfs.extents) = (1 << 62, vec![[0, 1 << 62]]);
						}
						Json(manifest)
					}
				}),
			)
			.route("/node/v1/artifacts/{id}/files/{*path}", get(files));
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url = format!("http://{}", listener.local_addr().unwrap());
		tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
		FakePeer { url, served, encodings }
	}

	async fn peer_with_build(id: &str) -> (tempfile::TempDir, ArtifactStore) {
		let data = tempfile::tempdir().unwrap();
		let peer = ArtifactStore::new(
			data.path(),
			HostIdentity { node_id: NodeId(1), ..host() },
			"s".into(),
			reqwest::Client::new(),
		)
		.unwrap();
		let dir = peer.build_dir(id).unwrap();
		std::fs::create_dir_all(dir.join(SNAPSHOT)).unwrap();
		std::fs::write(dir.join(ROOTFS), b"rootfs-bytes".repeat(1000)).unwrap();
		std::fs::write(dir.join(SNAPSHOT).join("current-generation"), b"1").unwrap();
		std::fs::write(dir.join(SNAPSHOT).join("memory.1.bin"), b"memory").unwrap();
		peer.commit(id, meta(id)).await.unwrap();
		(data, peer)
	}

	fn empty_store() -> (tempfile::TempDir, ArtifactStore) {
		let dir = tempfile::tempdir().unwrap();
		let store =
			ArtifactStore::new(dir.path(), host(), "s".into(), reqwest::Client::new()).unwrap();
		(dir, store)
	}

	/// Nothing but complete builds in the store (no staging leftovers).
	fn assert_no_staging(data: &Path) {
		let hidden: Vec<_> = std::fs::read_dir(data.join("builds"))
			.unwrap()
			.map(|e| e.unwrap().file_name().into_string().unwrap())
			.filter(|name| name.starts_with('.'))
			.collect();
		assert!(hidden.is_empty(), "staging dirs cleaned up: {hidden:?}");
	}

	/// A macOS disk is hashed only on request, so the manifest a fetch leaves
	/// behind is what spares the next peer request a full pass over it. The next
	/// peer must be able to fetch the build with it.
	#[tokio::test]
	async fn a_fetched_build_has_its_manifest_without_being_hashed_again() {
		let data = tempfile::tempdir().unwrap();
		let peer = ArtifactStore::new(
			data.path(),
			HostIdentity { node_id: NodeId(1), ..host() },
			"s".into(),
			reqwest::Client::new(),
		)
		.unwrap();
		let dir = peer.build_dir("m1").unwrap();
		std::fs::create_dir_all(&dir).unwrap();
		// A disk with holes around its data.
		let disk = std::fs::File::create(dir.join(ROOTFS)).unwrap();
		disk.set_len(16 << 20).unwrap();
		std::os::unix::fs::FileExt::write_all_at(&disk, &[7; 4096], 8 << 20).unwrap();
		for file in [AUX, IDENTITY] {
			std::fs::write(dir.join(file), file).unwrap();
		}
		let mut macos = meta("m1");
		macos.info.guest_os = crate::api::GuestOs::Macos;
		macos.info.has_snapshot = false;
		peer.commit("m1", macos).await.unwrap();
		let url = serve_peer(peer, Peer::Current).await.url;

		let (_local_dir, local) = empty_store();
		local.fetch("m1", &[url]).await.unwrap();
		let cached = local.build_dir("m1").unwrap().join(MANIFEST);
		let written: ArtifactManifest =
			serde_json::from_slice(&std::fs::read(&cached).expect("written by the fetch")).unwrap();
		assert_eq!(written.info.node_id, NodeId(7), "describes this node's copy");

		// The next peer verifies every file it fetches from this copy against it.
		let url = serve_peer(local, Peer::Current).await.url;
		let (_next_dir, next) = empty_store();
		next.fetch("m1", &[url]).await.unwrap();
		let disk = std::fs::read(next.build_dir("m1").unwrap().join(ROOTFS)).unwrap();
		assert_eq!(disk.len(), 16 << 20);
		assert!(disk[8 << 20..][..4096].iter().all(|&byte| byte == 7));
	}

	#[tokio::test]
	async fn peer_fetch_verifies_installs_and_skips_incompatible_snapshots() {
		let (_peer_dir, peer) = peer_with_build("b1").await;
		let url = serve_peer(peer, Peer::Current).await.url;

		let (_local_dir, local) = empty_store();
		let fetched = local
			.fetch("b1", &["http://127.0.0.1:1".into(), url.clone()])
			.await
			.unwrap();
		assert!(fetched.info.has_snapshot, "same arch/backend/baseline: snapshot reused");
		assert_eq!(fetched.info.node_id, NodeId(7), "installed info names this node");
		assert_eq!(
			std::fs::read(local.rootfs_path("b1").unwrap()).unwrap(),
			b"rootfs-bytes".repeat(1000)
		);
		assert!(local.local("b1").is_some());

		let other_dir = tempfile::tempdir().unwrap();
		let other_host = HostIdentity { cpu_baseline: "m1".into(), ..host() };
		let other =
			ArtifactStore::new(other_dir.path(), other_host, "s".into(), reqwest::Client::new())
				.unwrap();
		let fetched = other.fetch("b1", &[url]).await.unwrap();
		assert!(!fetched.info.has_snapshot, "incompatible snapshot is not transferred");
		assert!(!other.snapshot_dir("b1").unwrap().exists());
		assert!(other.local("b1").is_some(), "rootfs-only artifact is complete");
	}

	#[tokio::test]
	async fn fetch_negotiates_zstd_and_still_reads_old_peers() {
		let (_peer_dir, peer) = peer_with_build("b1").await;
		let rootfs = b"rootfs-bytes".repeat(1000);
		for (mode, encoding) in [(Peer::Current, "zstd"), (Peer::Old, "")] {
			let fake = serve_peer(peer.clone(), mode).await;
			let (_local_dir, local) = empty_store();
			local.fetch("b1", &[fake.url]).await.unwrap();
			assert_eq!(std::fs::read(local.rootfs_path("b1").unwrap()).unwrap(), rootfs);
			let encodings = fake.encodings.lock().clone();
			assert_eq!(encodings.len(), 4, "meta, rootfs, snapshot files");
			assert!(encodings.iter().all(|e| e == encoding), "{encodings:?}");
			let sent = fake.served.lock()[ROOTFS];
			if mode == Peer::Current {
				assert!(sent * 10 < rootfs.len() as u64, "compressed on the wire: {sent}");
			} else {
				assert_eq!(sent, rootfs.len() as u64, "old peer sends the extents as they are");
			}
		}
	}

	#[tokio::test]
	async fn tampered_peer_file_is_rejected_and_nothing_is_installed() {
		let (_peer_dir, peer) = peer_with_build("b2").await;
		for (mode, error_text) in
			[(Peer::TamperPlain, "digest mismatch"), (Peer::TamperCompressed, "rootfs.ext4")]
		{
			let url = serve_peer(peer.clone(), mode).await.url;
			let (local_dir, local) = empty_store();
			let error = local.fetch("b2", &[url]).await.unwrap_err();
			assert!(format!("{error:#}").contains(error_text), "{error:#}");
			assert!(!local.build_dir("b2").unwrap().exists());
			assert_no_staging(local_dir.path());
		}
	}

	/// A 32 MiB raw image with data at 0 and 16 MiB; `dense` allocates the
	/// zeros between (another hole layout, same content).
	fn write_raw_image(path: &Path, dense: bool, marker: u8) {
		let file = std::fs::File::create(path).unwrap();
		file.set_len(32 << 20).unwrap();
		if dense {
			std::os::unix::fs::FileExt::write_all_at(&file, &vec![0; 16 << 20], 0).unwrap();
		}
		std::os::unix::fs::FileExt::write_all_at(&file, &[marker; 4096], 0).unwrap();
		std::os::unix::fs::FileExt::write_all_at(&file, &[9; 4096], 16 << 20).unwrap();
	}

	/// A store holding the committed raw build `id` (no snapshot).
	async fn raw_build(store: &ArtifactStore, id: &str, dense: bool, marker: u8) {
		let dir = store.build_dir(id).unwrap();
		std::fs::create_dir_all(&dir).unwrap();
		write_raw_image(&dir.join(ROOTFS), dense, marker);
		let meta =
			ArtifactMeta { info: ArtifactInfo { has_snapshot: false, ..info(id) }, ..meta(id) };
		store.commit(id, meta).await.unwrap();
	}

	#[tokio::test]
	async fn overlay_fetch_links_a_held_base_instead_of_downloading_it() {
		// The peer holds raw build `r` and overlay build `b` stacked on it.
		let (_peer_dir, peer) = empty_store();
		raw_build(&peer, "r", true, 7).await;
		let b = peer.build_dir("b").unwrap();
		std::fs::create_dir_all(&b).unwrap();
		std::fs::write(b.join(ROOTFS), b"overlay-bytes").unwrap();
		std::fs::hard_link(peer.rootfs_path("r").unwrap(), copy::disk_base(&b.join(ROOTFS))).unwrap();
		let stacked =
			ArtifactInfo { has_snapshot: false, base_build_id: Some("r".into()), ..info("b") };
		peer
			.commit("b", ArtifactMeta { info: stacked, ..meta("b") })
			.await
			.unwrap();
		let base = copy::disk_base(Path::new(ROOTFS))
			.to_string_lossy()
			.into_owned();

		// Same content as the peer's `r`, another hole layout: found through
		// `base_build_id` and compared byte for byte.
		let fake = serve_peer(peer.clone(), Peer::Current).await;
		let (_local_dir, local) = empty_store();
		raw_build(&local, "r", false, 7).await;
		local
			.fetch("b", std::slice::from_ref(&fake.url))
			.await
			.unwrap();
		let served = fake.served.lock().clone();
		assert!(!served.contains_key(&base), "base not requested: {served:?}");
		assert!(served[ROOTFS] > 0, "the overlay travels");
		let ino =
			|path: PathBuf| std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(path).unwrap());
		assert_eq!(
			ino(copy::disk_base(&local.rootfs_path("b").unwrap())),
			ino(local.rootfs_path("r").unwrap()),
			"the held image is hard-linked"
		);
		let installed = local.local("b").unwrap();
		assert_eq!(installed.base_build_id.as_deref(), Some("r"));
		assert!(installed.base_bytes > 0 && installed.base_bytes <= installed.bytes);

		// A held `r` with other content is not used: the base is downloaded.
		let fake = serve_peer(peer.clone(), Peer::Current).await;
		let (_other_dir, other) = empty_store();
		raw_build(&other, "r", false, 8).await;
		other
			.fetch("b", std::slice::from_ref(&fake.url))
			.await
			.unwrap();
		assert!(fake.served.lock()[&base] > 0, "mismatching base downloaded");
		assert_eq!(
			std::fs::read(copy::disk_base(&other.rootfs_path("b").unwrap())).unwrap(),
			std::fs::read(peer.rootfs_path("r").unwrap()).unwrap()
		);
	}

	#[tokio::test]
	async fn prefetch_runs_once_and_skips_held_builds() {
		let (_peer_dir, peer) = peer_with_build("b1").await;
		let url = serve_peer(peer, Peer::Current).await.url;
		let (_local_dir, local) = empty_store();
		let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let gate = Arc::new(tokio::sync::Notify::new());
		let ensure = |calls: Arc<std::sync::atomic::AtomicUsize>, gate: Arc<tokio::sync::Notify>| {
			let local = local.clone();
			move |id: String, sources: Vec<String>| async move {
				calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				gate.notified().await;
				local.fetch(&id, &sources).await.map(drop)
			}
		};
		let first = local
			.prefetch("b1", vec![url.clone()], ensure(calls.clone(), gate.clone()))
			.unwrap()
			.expect("queued");
		let duplicate = local
			.prefetch("b1", vec![url.clone()], ensure(calls.clone(), gate.clone()))
			.unwrap();
		assert!(duplicate.is_none(), "a second request while one runs is a no-op");
		gate.notify_one();
		first.await.unwrap();
		assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
		assert!(local.local("b1").is_some(), "prefetched");
		let held = local
			.prefetch("b1", vec![url], ensure(calls.clone(), gate))
			.unwrap();
		assert!(held.is_none(), "held builds are not fetched again");
		assert!(
			local
				.prefetch("../x", Vec::new(), |_, _| async { Ok(()) })
				.is_err()
		);
	}

	#[tokio::test]
	async fn prefetch_skips_builds_that_do_not_fit_on_disk() {
		let (_peer_dir, peer) = peer_with_build("b1").await;
		let fake = serve_peer(peer, Peer::HugeManifest).await;
		let (_local_dir, local) = empty_store();
		let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let ensure = |calls: Arc<std::sync::atomic::AtomicUsize>| {
			move |_: String, _: Vec<String>| async move {
				calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				Ok(())
			}
		};
		let task = local
			.prefetch("b1", vec![fake.url.clone()], ensure(calls.clone()))
			.unwrap()
			.expect("queued");
		task.await.unwrap();
		assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0, "skipped before fetching");
		assert!(fake.served.lock().is_empty(), "no file requested");
		assert!(local.local("b1").is_none());
		let again = local.prefetch("b1", vec![fake.url], ensure(calls)).unwrap();
		assert!(again.is_some(), "a skipped prefetch can be requested again");
		again.unwrap().await.unwrap();
	}

	#[test]
	fn ids_and_paths_cannot_escape() {
		let data = tempfile::tempdir().unwrap();
		let store =
			ArtifactStore::new(data.path(), host(), "s".into(), reqwest::Client::new()).unwrap();
		for bad in ["", "..", "a/b", ".hidden", "a b"] {
			assert!(store.build_dir(bad).is_err(), "{bad:?}");
		}
		for bad in ["", "/etc/passwd", "a/../b", "./a"] {
			assert!(safe_relative(bad).is_err(), "{bad:?}");
		}
		assert!(safe_relative("snapshot/memory.1.bin").is_ok());
	}

	#[test]
	fn cmdline_adds_the_arch_arguments() {
		assert_eq!(
			kernel_cmdline("x86_64", "/usr/bin/envd"),
			"console=ttyS0 reboot=t panic=-1 kvm.enable_virt_at_load=0 init=/usr/bin/envd"
		);
		assert_eq!(
			kernel_cmdline("aarch64", "/usr/sbin/init"),
			"console=ttyS0 reboot=t panic=-1 earlycon=uart8250,mmio,0x9000000 init=/usr/sbin/init"
		);
	}
}
