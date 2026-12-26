//! Artifact location records in KV (`art/<buildID>/<nodeID>`, plus
//! `artbase/<baseBuildID>/<nodeID>/<buildID>` for overlay builds), what a
//! node lacking a build would copy, background prefetches of large builds,
//! and garbage collection of deleted templates' artifacts on their nodes.

use std::{
	collections::{HashMap, HashSet},
	hash::BuildHasher,
};

use vmon_cluster::{MemberMeta, NodeId, gossip::MemberState};
use vmon_node::{
	api::{ArtifactInfo, SandboxRoute},
	client::NodeError,
};

use super::{ArtifactSource, art_key, art_prefix};
use crate::{
	error::ApiResult,
	scheduler::{self, FetchCost, NodeStatus},
	state::AppState,
};

/// Builds whose artifacts are collected per GC pass.
const GC_BATCH: u32 = 50;

/// KV key recording that `node_id` holds overlay build `build_id`, and with
/// it the raw image of `base_build_id`.
fn art_base_key(base_build_id: &str, node_id: NodeId, build_id: &str) -> String {
	format!("artbase/{base_build_id}/{node_id}/{build_id}")
}

/// Records that `info.node_id` holds `info.build_id`'s artifacts.
pub async fn record_artifact(state: &AppState, info: &ArtifactInfo) -> ApiResult<()> {
	let value =
		serde_json::to_vec(info).map_err(|e| crate::error::ApiError::internal(e.to_string()))?;
	if let Some(base) = &info.base_build_id {
		state
			.cluster
			.kv
			.put(&art_base_key(base, info.node_id, &info.build_id), Vec::new(), None)
			.await?;
	}
	state
		.cluster
		.kv
		.put(&art_key(&info.build_id, info.node_id), value, None)
		.await?;
	Ok(())
}

/// Drops the record that `node_id` holds `build_id` (built over
/// `base_build_id`, if an overlay).
async fn forget_artifact(
	state: &AppState,
	build_id: &str,
	node_id: NodeId,
	base_build_id: Option<&str>,
) -> anyhow::Result<()> {
	if let Some(base) = base_build_id {
		state
			.cluster
			.kv
			.delete(&art_base_key(base, node_id, build_id))
			.await?;
	}
	state.cluster.kv.delete(&art_key(build_id, node_id)).await?;
	Ok(())
}

/// Nodes gossiping `build_id` among their local artifacts
/// (`NodeCapacity::cached_builds`): this covers copies prefetched since the
/// last recorded holder.
pub fn cached_holders(members: &[(NodeId, MemberMeta)], build_id: &str) -> Vec<NodeId> {
	members
		.iter()
		.filter(|(_, meta)| {
			meta
				.node
				.as_ref()
				.is_some_and(|cap| cap.cached_builds.iter().any(|id| id == build_id))
		})
		.map(|(id, _)| *id)
		.collect()
}

/// Alive node members holding a copy of `build_id`: the recorded holders, then
/// the nodes that only gossip one (prefetched).
pub async fn holder_nodes(
	state: &AppState,
	build_id: &str,
	members: &[(NodeId, MemberMeta)],
) -> ApiResult<Vec<NodeId>> {
	let records = artifact_records(state, build_id).await?;
	let mut holders: Vec<NodeId> = join_alive(records, members)
		.into_iter()
		.map(|source| source.node_id)
		.collect();
	for node in cached_holders(members, build_id) {
		if !holders.contains(&node) {
			holders.push(node);
		}
	}
	Ok(holders)
}

/// What a node lacking the build described by `info` copies.
///
/// Everything, or only the overlay on nodes that hold its raw base image (the
/// base build itself, recorded or gossiped, or another overlay over it). Base
/// holders are looked up only when the build is large enough for placement
/// to care.
pub async fn fetch_cost(
	state: &AppState,
	info: &ArtifactInfo,
	members: &[(NodeId, MemberMeta)],
) -> ApiResult<FetchCost> {
	let mut cost = FetchCost { bytes: info.bytes, ..FetchCost::default() };
	let Some(base) = info.base_build_id.as_deref() else {
		return Ok(cost);
	};
	if info.bytes <= scheduler::LARGE_FETCH_BYTES {
		return Ok(cost);
	}
	cost.overlay_bytes = info.bytes.saturating_sub(info.base_bytes);
	let mut holders: HashSet<NodeId> = cached_holders(members, base).into_iter().collect();
	holders.extend(
		artifact_records(state, base)
			.await?
			.iter()
			.map(|r| r.node_id),
	);
	let prefix = format!("artbase/{base}/");
	for entry in state.cluster.kv.list(&prefix).await? {
		let node = entry.key[prefix.len()..].split('/').next();
		holders.extend(node.and_then(|id| id.parse::<NodeId>().ok()));
	}
	cost.base_holders = holders.into_iter().collect();
	Ok(cost)
}

/// Asks the nodes [`scheduler::prefetch_targets`] picks to copy a large build.
///
/// They copy it from `holders` in the background, asked at most once per
/// node and build per [`scheduler::PREFETCH_REPEAT`]. Returns at once: the
/// requests run on their own task, and only their outcome is logged. Nodes
/// predating prefetch answer 404 and are skipped.
pub fn request_prefetches<S: BuildHasher>(
	state: &AppState,
	info: &ArtifactInfo,
	holders: &[NodeId],
	fetch: &FetchCost,
	members: &[(NodeId, MemberMeta)],
	statuses: &HashMap<NodeId, NodeStatus, S>,
) {
	let sources: Vec<String> = holders
		.iter()
		.filter_map(|id| state.cluster.cluster_url(*id))
		.collect();
	if sources.is_empty() {
		return;
	}
	let targets: Vec<NodeId> =
		scheduler::prefetch_targets(members, statuses, &info.arch, info.guest_os, holders, fetch)
			.into_iter()
			.filter(|node| state.scheduler.claim_prefetch(&info.build_id, *node))
			.collect();
	if targets.is_empty() {
		return;
	}
	let (state, build_id) = (state.clone(), info.build_id.clone());
	let bytes: Vec<u64> = targets.iter().map(|node| fetch.for_node(*node)).collect();
	tokio::spawn(async move {
		for (node, bytes) in targets.into_iter().zip(bytes) {
			let outcome = match state.node(node) {
				Ok(client) => client.prefetch_artifact(&build_id, &sources).await,
				Err(error) => {
					tracing::warn!(error = %error.message, %node, build = %build_id, "artifact prefetch not requested");
					continue;
				},
			};
			match outcome {
				Ok(()) => {
					tracing::info!(%node, build = %build_id, bytes, "artifact prefetch requested");
				},
				Err(NodeError::Api { status: 404, .. }) => {
					tracing::debug!(%node, build = %build_id, "node predates artifact prefetch");
				},
				Err(error) => {
					tracing::warn!(%error, %node, build = %build_id, "artifact prefetch request failed");
				},
			}
		}
	});
}

/// [`request_prefetches`] for a build that just became ready on its builder
/// (`info`), off the caller's task.
pub(super) fn spawn_prefetch_new_build(state: &AppState, info: &ArtifactInfo) {
	if info.bytes <= scheduler::LARGE_FETCH_BYTES {
		return;
	}
	let (state, info) = (state.clone(), info.clone());
	tokio::spawn(async move {
		if let Err(error) = prefetch_new_build(&state, &info).await {
			tracing::warn!(error = %error.message, build = %info.build_id, "artifact prefetch planning failed");
		}
	});
}

/// Its recorded and gossiped holders are the sources.
async fn prefetch_new_build(state: &AppState, info: &ArtifactInfo) -> ApiResult<()> {
	let members = state.node_members();
	let holders = holder_nodes(state, &info.build_id, &members).await?;
	let fetch = fetch_cost(state, info, &members).await?;
	let statuses = scheduler::load_statuses(&state.cluster.kv).await?;
	request_prefetches(state, info, &holders, &fetch, &members, &statuses);
	Ok(())
}

/// Records `node` as a holder of `build_id`.
///
/// Reads the node's own manifest. Called after a sandbox create placed on a
/// node that fetched the artifacts from a peer, so placement and later
/// fetches keep finding copies once the original builder is gone.
pub async fn record_holder(state: &AppState, node: NodeId, build_id: &str) -> ApiResult<()> {
	let manifest = state.node(node)?.artifact_manifest(build_id).await?;
	if manifest.info.node_id != node || manifest.info.build_id != build_id {
		return Err(crate::error::ApiError::internal(format!(
			"node {node} described build {} on node {}",
			manifest.info.build_id, manifest.info.node_id
		)));
	}
	record_artifact(state, &manifest.info).await
}

/// Every recorded holder of a build's artifacts (any liveness).
pub(super) async fn artifact_records(
	state: &AppState,
	build_id: &str,
) -> ApiResult<Vec<ArtifactInfo>> {
	let entries = state.cluster.kv.list(&art_prefix(build_id)).await?;
	Ok(entries
		.into_iter()
		.filter_map(|entry| match serde_json::from_slice::<ArtifactInfo>(&entry.value) {
			Ok(info) => Some(info),
			Err(error) => {
				tracing::warn!(key = %entry.key, %error, "undecodable artifact record");
				None
			},
		})
		.collect())
}

/// Whether the build is published in the operator object store, where any
/// node can fetch it without a live holder.
pub async fn published(state: &AppState, build_id: &str) -> bool {
	let Some(s3) = &state.config.object_store else {
		return false;
	};
	let key = vmon_node::artifacts::published::object_key(build_id, vmon_node::artifacts::MANIFEST);
	match s3.exists(&key).await {
		Ok(found) => found,
		Err(error) => {
			tracing::warn!(build = build_id, %error, "checking the published build failed");
			false
		},
	}
}

/// Alive node members holding a build's artifacts.
pub async fn artifact_sources(state: &AppState, build_id: &str) -> ApiResult<Vec<ArtifactSource>> {
	let records = artifact_records(state, build_id).await?;
	Ok(join_alive(records, &state.node_members()))
}

/// Keeps the records whose node is an alive member.
pub(super) fn join_alive(
	records: Vec<ArtifactInfo>,
	alive: &[(NodeId, MemberMeta)],
) -> Vec<ArtifactSource> {
	records
		.into_iter()
		.filter(|info| alive.iter().any(|(id, _)| *id == info.node_id))
		.map(|info| ArtifactSource { node_id: info.node_id, info })
		.collect()
}

/// One GC pass (raft leader only): deletes the artifacts of finished builds
/// of deleted templates from every holder, unless a live route or a paused
/// sandbox still references the build.
pub(super) async fn collect_garbage(state: &AppState) -> anyhow::Result<()> {
	let candidates = state.store.builds_pending_gc(GC_BATCH).await?;
	if candidates.is_empty() {
		return Ok(());
	}
	// A sandbox always has a route or a paused row (pause writes the row before
	// dropping the route, resume admits the route before updating the row), but
	// both are read at different instants: reading paused rows on both sides of
	// the route listing also catches a sandbox pausing or resuming meanwhile.
	// A failed read aborts the pass before anything is deleted.
	let mut in_use: HashSet<String> = state
		.store
		.builds_of_paused_sandboxes()
		.await?
		.into_iter()
		.collect();
	in_use.extend(
		state
			.cluster
			.kv
			.list("sbx/")
			.await?
			.iter()
			.filter_map(|entry| serde_json::from_slice::<SandboxRoute>(&entry.value).ok())
			.map(|route| route.build_id),
	);
	in_use.extend(state.store.builds_of_paused_sandboxes().await?);
	let mut members: HashMap<NodeId, (MemberState, String)> = HashMap::new();
	let mut metas = Vec::new();
	for (member, meta) in state.cluster.members() {
		if meta.roles.node {
			members.insert(member.id, (member.state, meta.cluster_url(&member)));
			metas.push((member.id, meta));
		}
	}
	for build in candidates {
		if in_use.contains(&build.id) {
			continue;
		}
		let records = artifact_records(state, &build.id)
			.await
			.map_err(|e| anyhow::anyhow!(e.message))?;
		let base = records
			.iter()
			.find_map(|info| info.base_build_id.clone())
			.or_else(|| {
				build
					.artifact
					.as_ref()
					.and_then(|a| a.base_build_id.clone())
			});
		let base = base.as_deref();
		let mut holders: Vec<NodeId> = records.into_iter().map(|info| info.node_id).collect();
		// The builder, and copies that were prefetched but never recorded.
		let builder = build.node_id.as_deref().and_then(|id| id.parse().ok());
		for node in builder.into_iter().chain(cached_holders(&metas, &build.id)) {
			if !holders.contains(&node) {
				holders.push(node);
			}
		}
		let mut complete = true;
		for node_id in holders {
			match members.get(&node_id) {
				Some((MemberState::Alive, url)) => match state.node_at(url) {
					Ok(client) => match client.delete_artifact(&build.id).await {
						Ok(()) => forget_artifact(state, &build.id, node_id, base).await?,
						Err(error) if error.is_not_found() => {
							forget_artifact(state, &build.id, node_id, base).await?;
						},
						Err(error) => {
							tracing::warn!(build = %build.id, node = %node_id, %error, "artifact gc failed");
							complete = false;
						},
					},
					Err(_) => complete = false,
				},
				// Suspect or Dead members may come back with the files: retry later.
				Some(_) => complete = false,
				// Reaped from the member table: the node is gone for good.
				None => forget_artifact(state, &build.id, node_id, base).await?,
			}
		}
		if let Some(s3) = &state.config.object_store {
			match vmon_node::artifacts::published::delete_published(s3, &build.id).await {
				Ok(_) => {},
				Err(error) => {
					tracing::warn!(build = %build.id, error = format!("{error:#}"), "published artifact gc failed");
					complete = false;
				},
			}
		}
		if complete {
			state.store.mark_artifacts_collected(&build.id).await?;
			tracing::info!(build = %build.id, "collected artifacts of deleted template build");
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use std::collections::BTreeMap;

	use vmon_cluster::Roles;

	use super::*;

	fn info(build: &str, node: u64) -> ArtifactInfo {
		ArtifactInfo {
			build_id:        build.into(),
			node_id:         NodeId(node),
			arch:            "aarch64".into(),
			guest_os:        vmon_node::api::GuestOs::Linux,
			backend:         "hvf".into(),
			cpu_baseline:    "b".into(),
			has_snapshot:    true,
			bytes:           1,
			base_build_id:   None,
			base_bytes:      0,
			envd_version:    "0.6.4".into(),
			vcpus:           2,
			memory_mb:       1024,
			disk_mb:         2048,
			default_user:    "user".into(),
			default_workdir: None,
			env:             BTreeMap::new(),
		}
	}

	fn meta() -> MemberMeta {
		MemberMeta { roles: Roles { node: true, driver: false }, ..MemberMeta::default() }
	}

	#[test]
	fn sources_keep_only_alive_holders() {
		let alive = vec![(NodeId(1), meta()), (NodeId(3), meta())];
		let sources = join_alive(vec![info("b", 1), info("b", 2), info("b", 3)], &alive);
		let ids: Vec<_> = sources.iter().map(|s| s.node_id).collect();
		assert_eq!(ids, [NodeId(1), NodeId(3)]);
	}
}
