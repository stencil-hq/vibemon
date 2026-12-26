//! Template builds for macOS guests (ARCHITECTURE.md §8.10).
//!
//! One VM on a clone of the base's disk runs every step and shuts down. A
//! second one, on a throwaway clone of the result, checks the start and ready
//! commands, so that nothing they write ends up in the template. What the Linux
//! pipeline does around that has no counterpart here: the base image was
//! prepared by the operator, a disk clone is instant so no layers are cached,
//! and there is no memory snapshot.

use std::{
	path::Path,
	sync::Arc,
	time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, ensure};

use super::{
	BuildFailure, BuildHandle, Builder, Sources,
	log::BuildLog,
	pipeline::{
		Action, BASE, FINALIZE, ServiceLog, boot_steps, execute, fail, fetch_contexts,
		format_duration, install_agent, parent_meta, poweroff, start_service,
	},
	steps::{self, BuildContext, Step},
};
use crate::{
	api::{ArtifactInfo, BuildBase, GuestOs, StartBuild},
	artifacts::{ArtifactMeta, CHECK, ROOTFS, now_ms},
	macos::{
		GuestFiles,
		image::{self, Image},
	},
	oci::sha256_digest,
	vm::{Boot, MacosBoot},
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

/// Runs one macOS template build. Its VMs run in one slot of the node, taken
/// once everything they need is local.
pub(super) async fn run(
	builder: Builder,
	req: StartBuild,
	sources: Sources,
	log: BuildLog,
	handle: Arc<BuildHandle>,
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
	// The disk keeps the image's size, whatever the build asks for.
	let disk_mb = tokio::fs::metadata(&base.files.disk)
		.await
		.map(|meta| meta.len() >> 20)
		.map_err(|e| fail(BASE)(e.into()))?;
	if disk_mb > req.disk_mb {
		return Err(fail(BASE)(anyhow!(
			"the base's disk has {disk_mb} MiB, more than the team's limit of {} MiB",
			req.disk_mb
		)));
	}
	let build_dir = store.build_dir(&req.build_id).map_err(fail(BASE))?;
	let rootfs = store.rootfs_path(&req.build_id).map_err(fail(BASE))?;
	let files = GuestFiles::new(&build_dir, rootfs);
	// Before waiting for a slot: a parent build may be deleted meanwhile.
	clone_base(&builder, &req, &base.files, &files)
		.await
		.context("cloning the base's disk")
		.map_err(fail(BASE))?;
	let mut ctx = base.ctx;
	let mut agent_digest = base.agent_digest;
	let newer_agent = newer_agent(cfg.macos.agent.as_deref(), &agent_digest)
		.await
		.map_err(fail(BASE))?;
	// Neither command set: inherit the parent's pair, as upstream does.
	let (start_cmd, ready_cmd) = if req.start_cmd.is_none() && req.ready_cmd.is_none() {
		(base.start_cmd, base.ready_cmd)
	} else {
		(req.start_cmd.clone(), req.ready_cmd.clone())
	};

	let has_service = is_set(start_cmd.as_ref()) || is_set(ready_cmd.as_ref());
	let writes_disk = !plan.is_empty() || newer_agent.is_some();
	let steps: Vec<_> = plan
		.iter()
		.map(|(label, _, action)| (label.as_str(), action))
		.collect();
	let contexts = fetch_contexts(&builder, &req, &sources.files, &steps).await?;
	// Only now: everything is local, so the slot is not held for longer than
	// VMs need it.
	let slot = if writes_disk || has_service {
		Some(cfg.macos.slots.take().await.map_err(fail(BASE))?)
	} else {
		None
	};
	let _building = builder.building(&handle);
	let size = (req.vcpus, req.memory_mb);
	if let Some(slot) = slot.as_ref().filter(|_| writes_disk) {
		let boot_started = Instant::now();
		let boot =
			Boot::Macos(MacosBoot { files: files.clone(), restore: None, slot: slot.clone() });
		let guard = boot_steps(&builder, &req.build_id, size, (boot, None), READY, contexts)
			.await
			.map_err(fail(BASE))?;
		log.info(Some(BASE), format!("macOS booted in {}", format_duration(boot_started.elapsed())));
		let agent = guard.vm().agent();
		if let Some((binary, digest)) = newer_agent {
			install_agent(&agent, binary, image::AGENT_PATH)
				.await
				.map_err(fail(BASE))?;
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
		agent.fs_sync().await.map_err(fail(FINALIZE))?;
		poweroff(&agent).await;
		guard
			.wait_poweroff(POWEROFF_GRACE)
			.await
			.map_err(fail(FINALIZE))?;
	}
	log.info(Some(FINALIZE), "[finalize] Finalizing template build");
	if let Some(slot) = slot.filter(|_| has_service) {
		// Every sandbox starts the service itself; this only proves it works.
		let dir = build_dir.join(CHECK);
		let copy = GuestFiles::new(&dir, dir.join(ROOTFS));
		clone_for_check(&files, &copy)
			.await
			.context("cloning the disk to check the start command on")
			.map_err(fail(FINALIZE))?;
		let boot = Boot::Macos(MacosBoot { files: copy, restore: None, slot });
		let guard = boot_steps(&builder, &req.build_id, size, (boot, None), READY, None)
			.await
			.map_err(fail(FINALIZE))?;
		let service = start_service(
			&guard.vm().agent(),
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
		guard.kill().await;
		// Not part of the artifact. A failed build discards it with the rest.
		tokio::fs::remove_dir_all(&dir)
			.await
			.map_err(|e| fail(FINALIZE)(e.into()))?;
	}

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
		BuildBase::Image { .. } => unreachable!("built by the Linux pipeline"),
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

/// Clones the finished disk of a build to where its service is checked, as
/// [`GuestFiles::clone_to`] does for a sandbox.
async fn clone_for_check(files: &GuestFiles, copy: &GuestFiles) -> Result<()> {
	let (files, copy) = (files.clone(), copy.clone());
	tokio::task::spawn_blocking(move || {
		if let Some(dir) = copy.disk.parent() {
			std::fs::create_dir_all(dir)?;
		}
		files.clone_to(&copy, true)
	})
	.await??;
	Ok(())
}

/// This node's macOS guest agent and its digest, unless the base has it.
async fn newer_agent<'a>(
	agent: Option<&'a Path>,
	current: &str,
) -> Result<Option<(&'a Path, String)>> {
	let Some(path) = agent else { return Ok(None) };
	let binary = tokio::fs::read(path)
		.await
		.with_context(|| format!("reading the macOS guest agent {}", path.display()))?;
	let digest = sha256_digest(&binary);
	Ok((digest != current).then_some((path, digest)))
}
