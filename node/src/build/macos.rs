//! Template builds for macOS guests (ARCHITECTURE.md §8.10).
//!
//! One VM on a clone of the base's disk runs every step, checks the start and
//! ready commands, and shuts down. What the Linux pipeline does around that has
//! no counterpart here: the base image was prepared by the operator, a disk
//! clone is instant so no layers are cached, and there is no memory snapshot.

use std::{
	collections::BTreeSet,
	path::{Path, PathBuf},
	time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};

use super::{
	BuildFailure, Builder, Sources,
	log::BuildLog,
	pipeline::{
		Action, BASE, CONTEXT_TAG, FINALIZE, ServiceLog, VM_DEADLINE, VmGuard, ensure_file_context,
		execute, fail, format_duration, parent_meta, poweroff, root_script, start_service,
		sync_clock, vm_name,
	},
	steps::{self, BuildContext, Step},
};
use crate::{
	api::{ArtifactInfo, BuildBase, GuestOs, StartBuild},
	artifacts::{ArtifactMeta, now_ms},
	gc4::{AgentClient, MountRequest},
	macos::{
		GuestFiles, MacosSlot,
		image::{self, Image},
	},
	oci::sha256_digest,
	vm::{Boot, FsShare, VmSpec},
};

/// Least memory macOS starts with.
const MIN_MEMORY_MB: u64 = 4096;
const READY: Duration = Duration::from_mins(3);
/// macOS stops its services one by one before it powers off.
const POWEROFF_GRACE: Duration = Duration::from_mins(2);

/// What a build starts from.
struct Base {
	files:        GuestFiles,
	ctx:          BuildContext,
	start_cmd:    Option<String>,
	ready_cmd:    Option<String>,
	/// Digest of the guest agent on its disk.
	agent_digest: String,
}

fn is_set(cmd: Option<&String>) -> bool {
	cmd.is_some_and(|cmd| !cmd.trim().is_empty())
}

/// Runs one macOS template build.
pub(super) async fn run(
	builder: Builder,
	req: StartBuild,
	sources: Sources,
	log: BuildLog,
) -> Result<ArtifactInfo, BuildFailure> {
	let store = &builder.inner.store;
	let cfg = &builder.inner.config;
	let started = Instant::now();
	log.info(None, format!("Building macOS template {}/{}", req.template_id, req.build_id));
	let total = req.steps.len();
	let mut plan = Vec::with_capacity(total);
	for (index, step) in req.steps.iter().enumerate() {
		let label = (index + 1).to_string();
		let parsed = Step::parse(step).map_err(fail(&label))?;
		let text = format!("[builder {label}/{total}] {}", steps::describe(step));
		plan.push((label, text, Action::Step(parsed, step.files_hash.clone())));
	}
	if req.memory_mb < MIN_MEMORY_MB {
		return Err(fail(BASE)(anyhow!(
			"macOS needs at least {MIN_MEMORY_MB} MiB of memory, this template asks for {}",
			req.memory_mb
		)));
	}

	let base = resolve_base(&builder, &req, &sources, &log)
		.await
		.map_err(fail(BASE))?;
	let build_dir = store.build_dir(&req.build_id).map_err(fail(BASE))?;
	let rootfs = store.rootfs_path(&req.build_id).map_err(fail(BASE))?;
	let files = GuestFiles::new(&build_dir, rootfs);
	clone_base(&builder, &req, &base.files, &files)
		.await
		.context("cloning the base's disk")
		.map_err(fail(BASE))?;
	let mut ctx = base.ctx;
	let mut agent_digest = base.agent_digest;
	let agent_update = newer_agent(cfg.macos.agent.as_deref(), &agent_digest)
		.await
		.map_err(fail(BASE))?;
	// Neither command set: inherit the parent's pair, as upstream does.
	let (start_cmd, ready_cmd) = if req.start_cmd.is_none() && req.ready_cmd.is_none() {
		(base.start_cmd, base.ready_cmd)
	} else {
		(req.start_cmd.clone(), req.ready_cmd.clone())
	};

	let has_service = is_set(start_cmd.as_ref()) || is_set(ready_cmd.as_ref());
	if !plan.is_empty() || agent_update.is_some() || has_service {
		let contexts = cfg
			.data_dir
			.join("cache")
			.join("context")
			.join(&req.template_id);
		let hashes: BTreeSet<&str> = plan
			.iter()
			.filter_map(|(_, _, action)| match action {
				Action::Step(Step::Copy(_), Some(hash)) => Some(hash.as_str()),
				_ => None,
			})
			.collect();
		for hash in &hashes {
			ensure_file_context(&builder, &req, &sources.files, &contexts, hash)
				.await
				.map_err(fail(BASE))?;
		}
		let shares = if hashes.is_empty() {
			Vec::new()
		} else {
			vec![FsShare::ReadOnly { tag: CONTEXT_TAG.to_owned(), dir: contexts }]
		};
		let shared = !shares.is_empty();
		log.info(Some(BASE), "Waiting for a macOS guest slot");
		let slot = cfg.macos.slots.take().await.map_err(fail(BASE))?;
		let boot_started = Instant::now();
		let guard = boot(&builder, &req, &files, &build_dir, shares, slot)
			.await
			.map_err(fail(BASE))?;
		log.info(Some(BASE), format!("macOS booted in {}", format_duration(boot_started.elapsed())));
		let agent = guard.vm().agent();
		if shared {
			agent
				.mount(&MountRequest {
					source:    CONTEXT_TAG.to_owned(),
					path:      ctx.context_mount().to_owned(),
					fstype:    "virtiofs".to_owned(),
					read_only: true,
				})
				.await
				.context("mounting the uploaded files")
				.map_err(fail(BASE))?;
		}
		if let Some((binary, digest)) = agent_update {
			update_agent(&agent, &binary).await.map_err(fail(BASE))?;
			agent_digest = digest;
		}
		for (label, text, action) in &plan {
			log.info(Some(label), text.clone());
			let step_started = Instant::now();
			execute(&agent, action, &mut ctx, &log, label)
				.await
				.map_err(fail(label))?;
			log.push(
				"debug",
				Some(label),
				format!("Step took {}", format_duration(step_started.elapsed())),
			);
		}
		log.info(Some(FINALIZE), "[finalize] Finalizing template build");
		// Every sandbox starts the service itself; this only proves it works.
		let service = start_service(
			&agent,
			&ctx,
			start_cmd.as_deref(),
			ready_cmd.as_deref(),
			&ServiceLog::Build(log.clone()),
		)
		.await
		.map_err(fail(FINALIZE))?;
		if let Some(task) = service {
			task.abort();
		}
		agent.fs_sync().await.map_err(fail(FINALIZE))?;
		poweroff(&agent).await;
		guard
			.wait_poweroff(POWEROFF_GRACE)
			.await
			.map_err(fail(FINALIZE))?;
	}

	let disk_mb = tokio::fs::metadata(&files.disk)
		.await
		.map(|meta| meta.len() >> 20)
		.map_err(|e| fail(FINALIZE)(e.into()))?;
	let info = store
		.commit(&req.build_id, ArtifactMeta {
			info: ArtifactInfo {
				build_id: req.build_id.clone(),
				node_id: cfg.node_id,
				arch: cfg.arch.clone(),
				guest_os: GuestOs::Macos,
				backend: cfg.backend.clone(),
				cpu_baseline: cfg.cpu_baseline.clone(),
				has_snapshot: false,
				bytes: 0,
				base_build_id: None,
				base_bytes: 0,
				envd_version: cfg.envd_version.clone(),
				vcpus: req.vcpus,
				memory_mb: req.memory_mb,
				disk_mb,
				default_user: ctx.user,
				default_workdir: ctx.workdir,
				env: ctx.env,
			},
			template_id: req.template_id.clone(),
			boot_init: String::new(),
			start_cmd,
			ready_cmd,
			agent_digest,
			created_at_ms: now_ms(),
		})
		.await
		.map_err(fail(FINALIZE))?;
	log.push("debug", None, format!("Total build time {}", format_duration(started.elapsed())));
	Ok(info)
}

async fn resolve_base(
	builder: &Builder,
	req: &StartBuild,
	sources: &Sources,
	log: &BuildLog,
) -> Result<Base> {
	let store = &builder.inner.store;
	match &req.from {
		BuildBase::MacosImage { name } => {
			log.info(Some(BASE), format!("[base] FROM {}{name}", image::PREFIX));
			ensure!(image::is_valid_name(name), "invalid macOS image name {name:?}");
			let image = Image::open(&builder.inner.config.macos.images.join(name))?;
			Ok(Base {
				files:        image.files,
				ctx:          BuildContext {
					user: image.user,
					guest_os: GuestOs::Macos,
					has_bash: true,
					..BuildContext::default()
				},
				start_cmd:    None,
				ready_cmd:    None,
				agent_digest: image.agent_digest,
			})
		},
		BuildBase::Build { build_id, .. } => {
			log.info(Some(BASE), format!("[base] FROM TEMPLATE {build_id}"));
			let meta = parent_meta(store, build_id, &sources.parent).await?;
			ensure!(!meta.info.guest_os.is_linux(), "template build {build_id} is a Linux build");
			Ok(Base {
				files:        GuestFiles::new(
					&store.build_dir(build_id)?,
					store.rootfs_path(build_id)?,
				),
				ctx:          BuildContext::for_artifact(&meta),
				start_cmd:    meta.start_cmd,
				ready_cmd:    meta.ready_cmd,
				agent_digest: meta.agent_digest,
			})
		},
		BuildBase::Image { image, .. } => bail!(
			"{image} is a Linux image; a macOS template starts from {}<name> or another macOS \
			 template",
			image::PREFIX
		),
	}
}

/// Clones the base's files, holding a parent build's lock against its deletion.
async fn clone_base(
	builder: &Builder,
	req: &StartBuild,
	base: &GuestFiles,
	files: &GuestFiles,
) -> Result<()> {
	let lock = match &req.from {
		BuildBase::Build { build_id, .. } => Some(builder.inner.store.lock(build_id)),
		_ => None,
	};
	let _guard = match &lock {
		Some(lock) => Some(lock.lock().await),
		None => None,
	};
	let (base, files) = (base.clone(), files.clone());
	tokio::task::spawn_blocking(move || base.clone_to(&files, true)).await??;
	Ok(())
}

/// This node's macOS guest agent and its digest, unless the base has it.
async fn newer_agent(agent: Option<&Path>, current: &str) -> Result<Option<(Vec<u8>, String)>> {
	let Some(path) = agent else { return Ok(None) };
	let binary = tokio::fs::read(path)
		.await
		.with_context(|| format!("reading the macOS guest agent {}", path.display()))?;
	let digest = sha256_digest(&binary);
	Ok((digest != current).then_some((binary, digest)))
}

/// Replaces the agent on the guest's disk; the running one stays until the next
/// boot.
async fn update_agent(agent: &AgentClient, binary: &[u8]) -> Result<()> {
	let path = image::AGENT_PATH;
	let staged = format!("{path}.new");
	agent.fs_write(&staged, 0o755, binary).await?;
	let script = format!("chown root:wheel {staged} && mv -f {staged} {path}");
	let (_, stderr, code) = agent.exec(&root_script(&script)).await?.output().await?;
	ensure!(
		code == 0,
		"updating the guest agent failed: {}",
		String::from_utf8_lossy(&stderr).trim()
	);
	Ok(())
}

async fn boot(
	builder: &Builder,
	req: &StartBuild,
	files: &GuestFiles,
	build_dir: &Path,
	shares: Vec<FsShare>,
	slot: MacosSlot,
) -> Result<VmGuard> {
	let vms = &builder.inner.vms;
	let name = vm_name(&req.build_id, "steps");
	let net = vms.build_network(&name).await?;
	let console_log: PathBuf = build_dir.join("console-steps.log");
	let vm = vms
		.launch(VmSpec {
			name,
			boot: Boot::Macos(files.clone().boot(None)),
			vcpus: req.vcpus,
			memory_mb: req.memory_mb,
			disk: None,
			shares,
			net: net.net.clone(),
			snapshot_root: None,
			console_log,
			timeout: Some(VM_DEADLINE),
			ready_timeout: READY,
			extra_args: Vec::new(),
			gpu: None,
		})
		.await?;
	let guard = VmGuard { vm: Some(vm), net: Some(net), macos_slot: Some(slot) };
	if let Some(net) = &guard.net {
		net.configure(guard.vm())
			.await
			.context("configuring guest network")?;
	}
	sync_clock(&guard.vm().agent()).await?;
	Ok(guard)
}
