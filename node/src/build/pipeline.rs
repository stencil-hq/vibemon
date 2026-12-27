//! Build phases (ARCHITECTURE.md §8.6).
//!
//! Phases: base (pull + unpack VM + provisioning), default-user phase
//! (template version 2.1), steps, and finalize (configure, start/ready,
//! snapshot).
//!
//! VMs:
//! - unpack VM: kernel + generated initramfs (agent as `/init`), target disk as
//!   `/dev/vda`, layer blobs over a read-only virtio-fs share; GC4 `mount` +
//!   `oci_unpack` + `provision` + `poweroff`.
//! - steps VM: the rootfs with the agent as PID 1 (`init=/usr/bin/envd`) and
//!   network; runs provisioning, the default-user phase, and the steps.
//! - template VM: the rootfs with its own init (`/usr/sbin/init`) and network,
//!   no shares; runs configure, start/ready, then pause + snapshot.

use std::{
	path::{Path, PathBuf},
	time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures::TryStreamExt;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use vmon_agent::proto::Op;

use super::{
	BuildFailure, Builder, Sources,
	cache::{self, CopyPolicy, LayerDef},
	log::{BuildLog, LineSplitter},
	provision,
	steps::{self, BuildContext, CopySpec, Step},
};
use crate::{
	api::{ArtifactInfo, BuildBase, GuestInit, GuestOs, StartBuild, TemplateVersion},
	artifacts::{
		ArtifactMeta, ArtifactStore, ROOTFS, SNAPSHOT, base_cmdline,
		copy::{
			disk_size, flatten_disk, is_overlay_disk, materialize_disk, overlay_disk,
			overlay_in_place, overlay_usage, remove_disk,
		},
		kernel_cmdline, now_ms,
	},
	client::NodeClient,
	envd::EnvdClient,
	gc4::{AgentClient, ExecEvent, ExecRequest, MountRequest},
	oci::{self, ResolvedImage},
	vm::{Boot, BuildNet, Disk, FsShare, Vm, VmSpec},
};

const UNPACK_READY: Duration = Duration::from_mins(1);
const STEPS_READY: Duration = Duration::from_mins(2);
const TEMPLATE_READY: Duration = Duration::from_mins(5);
/// VMM hard deadline for any build VM.
const VM_DEADLINE: Duration = Duration::from_hours(3);
const OCI_UNPACK_TIMEOUT: Duration = Duration::from_mins(30);
const PROVISION_TIMEOUT: Duration = Duration::from_mins(20);
const CONFIGURE_TIMEOUT: Duration = Duration::from_mins(5);
const COMMAND_TIMEOUT: Duration = Duration::from_hours(1);
const SCRIPT_TIMEOUT: Duration = Duration::from_mins(5);
const READY_TIMEOUT: Duration = Duration::from_mins(10);
/// Every sandbox of a macOS template runs its ready command within a create,
/// which the driver gives [`crate::client::START_TIMEOUT`] including the boot:
/// less than that, so a template that builds can also start.
const MACOS_READY_CMD_TIMEOUT: Duration = Duration::from_mins(4);
/// First pause between two runs of a ready command; it doubles up to
/// [`READY_INTERVAL`].
const READY_FIRST_PAUSE: Duration = Duration::from_millis(50);
const READY_INTERVAL: Duration = Duration::from_secs(2);
/// How long a macOS guest's VMM gets to stop it before being killed.
const MACOS_QUIT_GRACE: Duration = Duration::from_secs(30);
const POWEROFF_GRACE: Duration = Duration::from_mins(1);
/// Waits (bounded) until the guest init finished starting its boot services,
/// so the template snapshot captures a settled system rather than one in the
/// middle of boot work (host-key generation, service start-up).
const SETTLE_INIT: &str = r"if [ -d /run/systemd/system ]; then
	timeout 120 systemctl is-system-running --wait >/dev/null 2>&1 || true
elif command -v rc-status >/dev/null 2>&1; then
	i=0
	while pgrep -f '[o]penrc default' >/dev/null 2>&1 && [ $i -lt 600 ]; do sleep 0.2; i=$((i+1)); done
fi
";
/// Resources of the unpack VM, and the floor of the steps VM, which otherwise
/// runs at the build's requested size (as the template VM does) so heavy steps
/// such as compilers get the memory the template asked for.
const HELPER_MEMORY_MB: u64 = 1024;
const HELPER_VCPUS: u32 = 2;
/// virtio-fs tags.
const LAYERS_TAG: &str = "layers";
const CONTEXT_TAG: &str = "context";
const LAYERS_MOUNT: &str = "/mnt/layers";
const UNPACK_ROOT: &str = "/mnt/root";

pub(super) const BASE: &str = "base";
pub(super) const FINALIZE: &str = "finalize";

/// One template build.
pub(super) struct Job {
	builder: Builder,
	req:     StartBuild,
	sources: Sources,
	log:     BuildLog,
}

/// A planned layer with its log label and header text.
struct LayerPlan {
	key:    String,
	forced: bool,
	/// `step` label (`base`, `1`…).
	label:  String,
	/// Header text without hash, e.g. `[builder 2/3] RUN make`.
	text:   String,
	action: Action,
}

#[derive(Clone)]
pub(super) enum Action {
	/// Base materialization (handled separately).
	Base,
	/// The template-version-2.1 default user phase.
	DefaultUser,
	Step(Step, Option<String>),
}

enum BaseSource {
	Image {
		image:    String,
		resolved: Box<ResolvedImage>,
	},
	/// `stack`: the rootfs becomes a block overlay over the parent's raw
	/// image (else a raw copy: the build asks for a larger disk).
	Template {
		build_id: String,
		meta:     Box<ArtifactMeta>,
		stack:    Option<Stack>,
	},
}

/// A `fromTemplate` build stacked on its parent's raw image.
struct Stack {
	/// The build whose raw image the overlay's base is (`None`: a parent
	/// overlay from a node that did not record it).
	root: Option<String>,
}

/// Whether a build's overlay holding `overlay_bytes` of data (written
/// clusters) over a raw base allocating `base_bytes` is stored as a raw image
/// instead, becoming the root its children stack on. Past this point a child
/// stacked on the build would carry (and copy between nodes) more data in its
/// overlay than in the shared base, so the build is a better base than its
/// own root.
const fn outgrows_base(overlay_bytes: u64, base_bytes: u64) -> bool {
	overlay_bytes > base_bytes
}

/// Kills a build VM (and releases its network) if the build is dropped or
/// fails, also while it waits for the VM to end.
pub(super) struct VmGuard {
	vm:       Vm,
	net:      Option<BuildNet>,
	guest_os: GuestOs,
}

/// Ends a build VM at once. A macOS guest is ended through its VMM, which stops
/// Apple's VM before it exits: after a SIGKILL that VM may still count against
/// the Mac's limit when its slot is taken again.
async fn end_vm(vm: &Vm, guest_os: GuestOs) {
	match guest_os {
		GuestOs::Linux => vm.kill().await,
		GuestOs::Macos => vm.shutdown(MACOS_QUIT_GRACE).await,
	};
}

impl VmGuard {
	pub(super) const fn vm(&self) -> &Vm {
		&self.vm
	}

	/// Ends the VM and waits for it, when nothing on its disk remains to be
	/// flushed: a paused VM once snapshotted, or a throwaway disk.
	pub(super) async fn kill(self) {
		end_vm(&self.vm, self.guest_os).await;
	}

	/// Waits for a guest-initiated power-off, killing the VM after `grace`.
	/// Fails if anything else ended the VM: its disk may then lack writes.
	pub(super) async fn wait_poweroff(self, grace: Duration) -> Result<()> {
		let name = self.vm.name();
		let Ok(exit) = tokio::time::timeout(grace, self.vm.wait()).await else {
			end_vm(&self.vm, self.guest_os).await;
			bail!("vm {name} did not power off within {grace:?}");
		};
		ensure!(
			exit.reason.as_deref() == Some("shutdown"),
			"vm {name} ended before its guest had shut down (code {:?}, reason {:?})",
			exit.code,
			exit.reason
		);
		Ok(())
	}
}

impl Drop for VmGuard {
	fn drop(&mut self) {
		if self.vm.exited().is_some() {
			return;
		}
		if let Ok(handle) = tokio::runtime::Handle::try_current() {
			let (vm, net, guest_os) = (self.vm.clone(), self.net.take(), self.guest_os);
			handle.spawn(async move {
				end_vm(&vm, guest_os).await;
				drop(net);
			});
		}
	}
}

pub(super) fn fail(step: &str) -> impl FnOnce(anyhow::Error) -> BuildFailure + '_ {
	move |error| BuildFailure::new(Some(step), &error)
}

impl Job {
	pub(super) const fn new(
		builder: Builder,
		req: StartBuild,
		sources: Sources,
		log: BuildLog,
	) -> Self {
		Self { builder, req, sources, log }
	}

	pub(super) async fn run(self) -> Result<ArtifactInfo, BuildFailure> {
		let Self { builder, req, sources, log } = self;
		let inner = &builder.inner;
		let store = &inner.store;
		let cfg = &inner.config;
		let started = Instant::now();
		log.info(None, format!("Building template {}/{}", req.template_id, req.build_id));
		let build_dir = store.build_dir(&req.build_id).map_err(fail(BASE))?;
		let rootfs = build_dir.join(ROOTFS);

		let parsed: Vec<Step> = req
			.steps
			.iter()
			.enumerate()
			.map(|(i, step)| {
				Step::parse(step).map_err(|e| BuildFailure::new(Some(&(i + 1).to_string()), &e))
			})
			.collect::<Result<_, _>>()?;
		let guest_agent = builder.guest_agent().await.map_err(fail(BASE))?;

		// Base source and its cache key.
		let (base, base_identity, base_text) = match &req.from {
			BuildBase::Image { image, registry } => {
				let resolved = inner
					.oci
					.resolve(image, registry.as_ref(), &cfg.arch)
					.await
					.map_err(fail(BASE))?;
				let identity = resolved.manifest_digest.clone();
				(
					BaseSource::Image { image: image.clone(), resolved: Box::new(resolved) },
					identity,
					format!("[base] FROM {image}"),
				)
			},
			BuildBase::Build { build_id, .. } => {
				let meta = parent_meta(store, build_id, &sources.parent)
					.await
					.map_err(fail(BASE))?;
				// Growing the filesystem needs host tools on a raw image (and an
				// overlay cannot be larger than its base): copy instead.
				let stack = if req.disk_mb > meta.info.disk_mb {
					log.info(
						Some(BASE),
						format!(
							"Building a raw rootfs: the build's {} MiB disk is larger than the \
							 template's {} MiB",
							req.disk_mb, meta.info.disk_mb
						),
					);
					None
				} else {
					let src = store.rootfs_path(build_id).map_err(fail(BASE))?;
					let parent_overlay = is_overlay_disk(&src)
						.with_context(|| format!("probing {}", src.display()))
						.map_err(fail(BASE))?;
					let root = if parent_overlay {
						meta.info.base_build_id.clone()
					} else {
						Some(build_id.clone())
					};
					Some(Stack { root })
				};
				// Stacked and copied layers differ in kind; keep their caches
				// apart.
				let identity = if stack.is_some() {
					format!("template:{build_id};overlay")
				} else {
					format!("template:{build_id}")
				};
				(
					BaseSource::Template { build_id: build_id.clone(), meta: Box::new(meta), stack },
					identity,
					format!("[base] FROM TEMPLATE {build_id}"),
				)
			},
			BuildBase::MacosImage { .. } => unreachable!("built by the macOS pipeline"),
		};
		let base_key = cache::base_key(
			&base_identity,
			req.disk_mb,
			&provision::fingerprint(),
			&guest_agent.digest,
		);

		// Layer plan: base, optional default-user phase, steps.
		let user_args = vec!["user".to_owned(), "true".to_owned()];
		let mut defs = Vec::new();
		let mut actions = Vec::new();
		if req.template_version == TemplateVersion::V2_1 {
			defs.push(LayerDef {
				kind:       "USER",
				args:       &user_args,
				files_hash: None,
				force:      false,
			});
			actions.push((
				BASE.to_owned(),
				"[base] DEFAULT USER user".to_owned(),
				Action::DefaultUser,
			));
		}
		let total = req.steps.len();
		for (i, (step, parsed)) in req.steps.iter().zip(&parsed).enumerate() {
			defs.push(LayerDef {
				kind:       &step.kind,
				args:       &step.args,
				files_hash: step.files_hash.as_deref(),
				force:      step.force,
			});
			actions.push((
				(i + 1).to_string(),
				format!("[builder {}/{total}] {}", i + 1, steps::describe(step)),
				Action::Step(parsed.clone(), step.files_hash.clone()),
			));
		}
		let planned = cache::plan(base_key, req.force, &defs);
		let mut layers: Vec<LayerPlan> = Vec::with_capacity(planned.len());
		for (index, layer) in planned.into_iter().enumerate() {
			let (label, text, action) = if index == 0 {
				(BASE.to_owned(), base_text.clone(), Action::Base)
			} else {
				actions[index - 1].clone()
			};
			layers.push(LayerPlan { key: layer.key, forced: layer.forced, label, text, action });
		}
		let chain: Vec<cache::Layer> = layers
			.iter()
			.map(|l| cache::Layer { key: l.key.clone(), forced: l.forced })
			.collect();
		let resume = inner.cache.pin_resume_point(&chain);
		let last = layers.len() - 1;

		// Materialize the starting rootfs.
		let base_started = Instant::now();
		let mut needs_provision = false;
		let mut refresh_agent = false;
		let (mut ctx, start) = match (resume, &base) {
			(Some(cached), _) => {
				let index = cached.index();
				for layer in &layers[..=index] {
					log.info(Some(&layer.label), format!("CACHED {} [{}]", layer.text, layer.key));
				}
				let ctx = cached
					.restore(&rootfs)
					.map_err(fail(&layers[index].label))?;
				(ctx, index)
			},
			(None, BaseSource::Template { build_id, meta, stack }) => {
				log.info(Some(BASE), format!("{} [{}]", layers[0].text, layers[0].key));
				let src = store.rootfs_path(build_id).map_err(fail(BASE))?;
				let lock = store.lock(build_id);
				let _guard = lock.lock().await;
				let (s, d) = (src.clone(), rootfs.clone());
				let stacked = stack.is_some();
				// Stacked: a one-level overlay over the parent's raw image
				// (hard-linked base). Otherwise a raw copy the host tools that
				// grow it can work on.
				tokio::task::spawn_blocking(move || {
					remove_disk(&d)?;
					if stacked {
						overlay_disk(&s, &d)
					} else {
						materialize_disk(&s, &d)
					}
				})
				.await
				.map_err(|e| anyhow!(e))
				.and_then(|r| r.context("cloning the base template rootfs"))
				.map_err(fail(BASE))?;
				refresh_agent = meta.agent_digest != guest_agent.digest;
				let ctx = BuildContext {
					user:      meta.info.default_user.clone(),
					workdir:   meta.info.default_workdir.clone(),
					env:       meta.info.env.clone(),
					boot_init: meta.boot_init.clone(),
					has_bash:  false,
					guest_os:  GuestOs::Linux,
				};
				(ctx, 0)
			},
			(None, BaseSource::Image { image, resolved }) => {
				log.info(Some(BASE), format!("{} [{}]", layers[0].text, layers[0].key));
				let log_line = |line: String| log.info(Some(BASE), line);
				let fetched = inner
					.oci
					.fetch_layers(resolved, &log_line)
					.await
					.map_err(fail(BASE))?;
				log.info(
					Some(BASE),
					format!("Pulled {image} in {}", format_duration(base_started.elapsed())),
				);
				let unpack_started = Instant::now();
				unpack(&builder, &req, &build_dir, &rootfs, &fetched, &log)
					.await
					.map_err(fail(BASE))?;
				log.info(
					Some(BASE),
					format!(
						"Unpacked image into {} MiB rootfs in {}",
						req.disk_mb,
						format_duration(unpack_started.elapsed())
					),
				);
				needs_provision = true;
				let ctx = BuildContext {
					user:      "root".to_owned(),
					workdir:   None,
					env:       resolved.config.env_map(),
					boot_init: String::new(),
					has_bash:  false,
					guest_os:  GuestOs::Linux,
				};
				(ctx, 0)
			},
		};
		grow_rootfs(&rootfs, req.disk_mb)
			.await
			.map_err(fail(BASE))?;

		// Steps VM: provisioning, default user, steps.
		if needs_provision || refresh_agent || start < last {
			let steps_started = Instant::now();
			let to_run: Vec<&LayerPlan> = layers[start + 1..].iter().collect();
			let steps: Vec<_> = to_run
				.iter()
				.map(|l| (l.label.as_str(), &l.action))
				.collect();
			let contexts = fetch_contexts(&builder, &req, &sources.files, &steps).await?;
			let label_on_boot = if needs_provision {
				BASE
			} else {
				to_run.first().map_or(BASE, |l| l.label.as_str())
			};
			let size = (req.vcpus.max(HELPER_VCPUS), req.memory_mb.max(HELPER_MEMORY_MB));
			// The agent is PID 1.
			let boot = Boot::Cold {
				kernel:  cfg.kernel.clone(),
				initrd:  None,
				cmdline: kernel_cmdline(&cfg.arch, provision::ENVD_PATH),
			};
			let disk = Some(Disk::Direct { path: rootfs.clone(), read_only: false });
			let guard = boot_steps(&builder, &req.build_id, size, (boot, disk), STEPS_READY, contexts)
				.await
				.map_err(fail(label_on_boot))?;
			let vm = guard.vm().clone();
			let agent = vm.agent();
			if refresh_agent {
				install_agent(&agent, &guest_agent.binary, provision::ENVD_PATH)
					.await
					.map_err(fail(BASE))?;
			}
			if needs_provision {
				log.info(Some(BASE), "Provisioning sandbox template");
				let provision_started = Instant::now();
				let code = run_logged(
					&agent,
					root_script(&provision::provision_script()),
					&log,
					BASE,
					PROVISION_TIMEOUT,
				)
				.await
				.map_err(fail(BASE))?;
				if code != 0 {
					return Err(BuildFailure::new(
						Some(BASE),
						&anyhow!("provisioning failed with exit code {code}"),
					));
				}
				let distro = agent
					.fs_read(provision::DISTRO_ENV)
					.await
					.ok()
					.map(|b| String::from_utf8_lossy(&b).into_owned());
				provision::boot_init(distro.as_deref()).clone_into(&mut ctx.boot_init);
				log.info(
					Some(BASE),
					format!(
						"Provisioned in {} (init={})",
						format_duration(provision_started.elapsed()),
						ctx.boot_init
					),
				);
			}
			ctx.has_bash = agent
				.request(Op::FsStat, json!({ "path": "/bin/bash" }))
				.await
				.is_ok();
			if needs_provision && start < last {
				capture_layer(&builder, &vm, &agent, &layers[0].key, &rootfs, &ctx, CopyPolicy::Always)
					.await
					.map_err(fail(BASE))?;
			}
			for (offset, layer) in to_run.iter().enumerate() {
				let index = start + 1 + offset;
				log.info(Some(&layer.label), format!("{} [{}]", layer.text, layer.key));
				let step_started = Instant::now();
				execute(&agent, &layer.action, &mut ctx, &log, &layer.label)
					.await
					.map_err(fail(&layer.label))?;
				log.push(
					"debug",
					Some(&layer.label),
					format!("Step took {}", format_duration(step_started.elapsed())),
				);
				if index < last {
					capture_layer(
						&builder,
						&vm,
						&agent,
						&layer.key,
						&rootfs,
						&ctx,
						CopyPolicy::ReflinkOnly,
					)
					.await
					.map_err(fail(&layer.label))?;
				}
			}
			let _ = agent.fs_sync().await;
			poweroff(&agent).await;
			guard
				.wait_poweroff(POWEROFF_GRACE)
				.await
				.map_err(fail(&layers[last].label))?;
			if needs_provision || start < last {
				inner
					.cache
					.store(&layers[last].key, &rootfs, &ctx, CopyPolicy::Always)
					.await
					.map_err(fail(&layers[last].label))?;
			}
			log.info(None, format!("Steps finished in {}", format_duration(steps_started.elapsed())));
		}
		let base_build_id = reroot_if_outgrown(&rootfs, &base, &log)
			.await
			.map_err(fail(FINALIZE))?;

		// Finalize: configure, start/ready, snapshot.
		let (start_cmd, ready_cmd) = match (&req.start_cmd, &req.ready_cmd, &base) {
			(None, None, BaseSource::Template { meta, .. }) => {
				(meta.start_cmd.clone(), meta.ready_cmd.clone())
			},
			(start, ready, _) => (start.clone(), ready.clone()),
		};
		let finalize_key = cache::layer_key(
			&layers[last].key,
			"FINALIZE",
			&[start_cmd.clone().unwrap_or_default(), ready_cmd.clone().unwrap_or_default()],
			None,
		);
		log.info(Some(FINALIZE), format!("[finalize] Finalizing template build [{finalize_key}]"));
		let (default_user, default_workdir) = match req.template_version {
			TemplateVersion::V2_1 => (ctx.user.clone(), ctx.workdir.clone()),
			TemplateVersion::V2_0 => ("user".to_owned(), None),
		};
		let finalize_started = Instant::now();
		let params = SnapshotParams {
			build_id:        &req.build_id,
			template_id:     &req.template_id,
			vcpus:           req.vcpus,
			memory_mb:       req.memory_mb,
			ctx:             &ctx,
			default_user:    &default_user,
			default_workdir: default_workdir.as_deref(),
			configure:       Some(provision::configure_script(&req.template_id, &req.build_id)),
			start_cmd:       start_cmd.as_deref(),
			ready_cmd:       ready_cmd.as_deref(),
		};
		snapshot_phase(&builder, &params, &log)
			.await
			.map_err(fail(FINALIZE))?;
		log.info(
			Some(FINALIZE),
			format!("Template snapshot captured in {}", format_duration(finalize_started.elapsed())),
		);

		let meta = ArtifactMeta {
			info: ArtifactInfo {
				build_id: req.build_id.clone(),
				node_id: cfg.node_id,
				arch: cfg.arch.clone(),
				guest_os: GuestOs::Linux,
				backend: cfg.backend.clone(),
				cpu_baseline: cfg.cpu_baseline.clone(),
				has_snapshot: true,
				bytes: 0,
				base_build_id,
				base_bytes: 0,
				envd_version: cfg.envd_version.clone(),
				vcpus: req.vcpus,
				memory_mb: req.memory_mb,
				disk_mb: disk_mb_of(&rootfs).await.unwrap_or(req.disk_mb),
				default_user,
				default_workdir,
				env: ctx.env.clone(),
			},
			template_id: req.template_id.clone(),
			boot_init: ctx.boot_init.clone(),
			start_cmd,
			ready_cmd,
			agent_digest: guest_agent.digest.clone(),
			created_at_ms: now_ms(),
		};
		let info = store
			.commit(&req.build_id, meta)
			.await
			.map_err(fail(FINALIZE))?;
		log.push("debug", None, format!("Total build time {}", format_duration(started.elapsed())));
		Ok(info)
	}
}

/// Stores the quiescent rootfs of a stacked build as a raw image when its
/// overlay [outgrew](outgrows_base) its base. Returns the build whose raw
/// image the final rootfs stacks on (`None`: raw, or a base of unknown
/// origin).
async fn reroot_if_outgrown(
	rootfs: &Path,
	base: &BaseSource,
	log: &BuildLog,
) -> Result<Option<String>> {
	let path = rootfs.to_owned();
	let Some((overlay_bytes, base_bytes)) =
		tokio::task::spawn_blocking(move || overlay_usage(&path)).await??
	else {
		return Ok(None);
	};
	if !outgrows_base(overlay_bytes, base_bytes) {
		return Ok(match base {
			BaseSource::Template { stack: Some(stack), .. } => stack.root.clone(),
			_ => None,
		});
	}
	log.info(
		Some(FINALIZE),
		format!(
			"Storing a raw rootfs (new root template): the overlay holds {} MiB of data, more than \
			 the {} MiB of its base",
			overlay_bytes >> 20,
			base_bytes >> 20
		),
	);
	let path = rootfs.to_owned();
	tokio::task::spawn_blocking(move || flatten_disk(&path))
		.await?
		.context("flattening the rootfs")?;
	Ok(None)
}

/// Local metadata of a `fromTemplate` parent, fetching it from peers if needed.
pub(super) async fn parent_meta(
	store: &ArtifactStore,
	build_id: &str,
	sources: &[String],
) -> Result<ArtifactMeta> {
	let lock = store.lock(build_id);
	let _guard = lock.lock().await;
	match store.local_meta(build_id) {
		Some(meta) => Ok(meta),
		None => store
			.fetch(build_id, sources)
			.await
			.with_context(|| format!("fetching base template build {build_id}")),
	}
}

/// Creates the sparse ext4 image and runs the unpack VM.
async fn unpack(
	builder: &Builder,
	req: &StartBuild,
	build_dir: &Path,
	rootfs: &Path,
	layers: &[oci::Layer],
	log: &BuildLog,
) -> Result<()> {
	let inner = &builder.inner;
	mkfs(rootfs, req.disk_mb).await?;
	let initramfs = builder.initramfs().await?;
	let spec = VmSpec {
		name:          vm_name(&req.build_id, "unpack"),
		boot:          Boot::Cold {
			kernel:  inner.config.kernel.clone(),
			initrd:  Some(initramfs),
			cmdline: initramfs_cmdline(&inner.config.arch),
		},
		vcpus:         HELPER_VCPUS,
		memory_mb:     HELPER_MEMORY_MB,
		disk:          Some(Disk::Direct { path: rootfs.to_owned(), read_only: false }),
		shares:        vec![FsShare::ReadOnly {
			tag: LAYERS_TAG.to_owned(),
			dir: inner.oci.blob_dir().to_owned(),
		}],
		net:           crate::vm::VmNet::None,
		snapshot_root: None,
		console_log:   build_dir.join("console-unpack.log"),
		timeout:       Some(VM_DEADLINE),
		ready_timeout: UNPACK_READY,
		extra_args:    Vec::new(),
		gpu:           None,
	};
	let vm = inner.vms.launch(spec).await?;
	let guard = VmGuard { vm, net: None, guest_os: GuestOs::Linux };
	let agent = guard.vm().agent();
	agent
		.mount(&MountRequest {
			source:    "/dev/vda".to_owned(),
			path:      UNPACK_ROOT.to_owned(),
			fstype:    "ext4".to_owned(),
			read_only: false,
		})
		.await
		.context("mounting the target disk")?;
	agent
		.mount(&MountRequest {
			source:    LAYERS_TAG.to_owned(),
			path:      LAYERS_MOUNT.to_owned(),
			fstype:    "virtiofs".to_owned(),
			read_only: true,
		})
		.await
		.context("mounting the layer share")?;
	let guest_layers: Vec<String> = layers
		.iter()
		.map(|l| format!("{LAYERS_MOUNT}/{}", l.digest.trim_start_matches("sha256:")))
		.collect();
	let result = agent
		.request_timeout(
			Op::OciUnpack,
			json!({ "layers": guest_layers, "dest": UNPACK_ROOT }),
			OCI_UNPACK_TIMEOUT,
		)
		.await
		.context("applying image layers")?;
	log.info(
		Some(BASE),
		format!(
			"Applied {} layers: {} files, {} whiteouts",
			layers.len(),
			result
				.get("files")
				.and_then(serde_json::Value::as_u64)
				.unwrap_or(0),
			result
				.get("whiteouts")
				.and_then(serde_json::Value::as_u64)
				.unwrap_or(0)
		),
	);
	let metadata = json!({ "ENV_ID": req.template_id, "TEMPLATE_ID": req.template_id, "BUILD_ID": req.build_id });
	agent
		.request_timeout(
			Op::Provision,
			json!({ "root": UNPACK_ROOT, "agent_dest": provision::ENVD_PATH, "metadata": metadata }),
			SCRIPT_TIMEOUT,
		)
		.await
		.context("installing the guest agent")?;
	poweroff(&agent).await;
	guard.wait_poweroff(POWEROFF_GRACE).await
}

/// Fetches the file contexts of the COPY steps in `steps` (label and action)
/// into the template's context directory; that directory, if there are any.
pub(super) async fn fetch_contexts(
	builder: &Builder,
	req: &StartBuild,
	file_sources: &[String],
	steps: &[(&str, &Action)],
) -> Result<Option<PathBuf>, BuildFailure> {
	let dir = builder
		.inner
		.config
		.data_dir
		.join("cache")
		.join("context")
		.join(&req.template_id);
	let mut found = false;
	for (label, action) in steps {
		if let Action::Step(Step::Copy(_), Some(hash)) = action {
			ensure_file_context(builder, req, file_sources, &dir, hash)
				.await
				.map_err(fail(label))?;
			found = true;
		}
	}
	Ok(found.then_some(dir))
}

/// Boots a build's steps VM from `(boot, disk)` at `(vcpus, memory_mb)`, with
/// network, the host's time and `contexts` mounted for its COPY steps.
pub(super) async fn boot_steps(
	builder: &Builder,
	build_id: &str,
	(vcpus, memory_mb): (u32, u64),
	(boot, disk): (Boot, Option<Disk>),
	ready_timeout: Duration,
	contexts: Option<PathBuf>,
) -> Result<VmGuard> {
	let inner = &builder.inner;
	let build_dir = inner.store.build_dir(build_id)?;
	let guest_os = match boot {
		Boot::Macos(_) => GuestOs::Macos,
		_ => GuestOs::Linux,
	};
	let mounted = contexts.is_some();
	let name = vm_name(build_id, "steps");
	let net = inner.vms.build_network(&name, &build_dir).await?;
	let spec = VmSpec {
		name,
		boot,
		vcpus,
		memory_mb,
		disk,
		shares: contexts
			.map(|dir| FsShare::ReadOnly { tag: CONTEXT_TAG.to_owned(), dir })
			.into_iter()
			.collect(),
		net: net.net.clone(),
		snapshot_root: None,
		console_log: build_dir.join("console-steps.log"),
		timeout: Some(VM_DEADLINE),
		ready_timeout,
		extra_args: net.extra_args.clone(),
		gpu: None,
	};
	let vm = inner.vms.launch(spec).await?;
	let guard = VmGuard { vm, net: Some(net), guest_os };
	if let Some(net) = &guard.net {
		net.configure(guard.vm())
			.await
			.context("configuring guest network")?;
	}
	let agent = guard.vm().agent();
	sync_clock(&agent).await?;
	if mounted {
		agent
			.mount(&MountRequest {
				source:    CONTEXT_TAG.to_owned(),
				path:      steps::context_mount(guest_os).to_owned(),
				fstype:    "virtiofs".to_owned(),
				read_only: true,
			})
			.await
			.context("mounting the uploaded files")?;
	}
	Ok(guard)
}

/// Sets the guest wall clock from the host (TLS needs it; the guest boots at
/// the epoch).
async fn sync_clock(agent: &AgentClient) -> Result<()> {
	let unix_ns = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
	agent
		.request(Op::SetTime, json!({ "unix_ns": unix_ns }))
		.await
		.context("setting the guest clock")
		.map(drop)
}

/// Replaces the guest's agent at `path` with this node's `binary` (bases with
/// an older one). The running agent stays until the next boot.
pub(super) async fn install_agent(agent: &AgentClient, binary: &[u8], path: &str) -> Result<()> {
	let staged = format!("{path}.new");
	agent.fs_write(&staged, 0o755, binary).await?;
	let script = format!("chmod 0755 {staged} && mv -f {staged} {path}");
	let (_, stderr, code) = agent.exec(&root_script(&script)).await?.output().await?;
	if code != 0 {
		bail!("installing the guest agent failed: {}", String::from_utf8_lossy(&stderr).trim());
	}
	Ok(())
}

/// Syncs, pauses the VM, captures the rootfs into the step cache, resumes.
async fn capture_layer(
	builder: &Builder,
	vm: &Vm,
	agent: &AgentClient,
	key: &str,
	rootfs: &Path,
	ctx: &BuildContext,
	policy: CopyPolicy,
) -> Result<()> {
	agent.fs_sync().await?;
	vm.pause().await?;
	let stored = builder.inner.cache.store(key, rootfs, ctx, policy).await;
	vm.resume().await?;
	stored.map(drop)
}

/// GC4 `poweroff`; the reply may be lost when the guest powers off quickly.
pub(super) async fn poweroff(agent: &AgentClient) {
	if let Err(error) = agent
		.request_timeout(Op::Poweroff, serde_json::Value::Null, Duration::from_secs(30))
		.await
	{
		tracing::debug!(%error, "poweroff request");
	}
}

/// `/bin/sh -c script` as root with the standard PATH.
fn root_script(script: &str) -> ExecRequest {
	ExecRequest {
		cmd:  vec!["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()],
		cwd:  Some("/".to_owned()),
		env:  BuildContext::default().command_env(),
		tty:  false,
		user: Some("root".to_owned()),
	}
}

/// Runs one non-base layer.
pub(super) async fn execute(
	agent: &AgentClient,
	action: &Action,
	ctx: &mut BuildContext,
	log: &BuildLog,
	label: &str,
) -> Result<()> {
	match action {
		Action::Base => Ok(()),
		Action::DefaultUser => {
			run_script(agent, &steps::user_script("user", true), log, label).await?;
			"user".clone_into(&mut ctx.user);
			Ok(())
		},
		Action::Step(Step::Run { cmd, user }, _) => {
			let req = ExecRequest {
				cmd:  ctx.shell_argv(cmd),
				cwd:  None,
				env:  ctx.command_env(),
				tty:  false,
				user: Some(user.clone().unwrap_or_else(|| ctx.user.clone())),
			};
			// Upstream wraps envd errors as `failed to run command '%s': command
			// failed: %w`.
			let code = run_logged(agent, req, log, label, COMMAND_TIMEOUT)
				.await
				.map_err(|error| anyhow!("failed to run command '{cmd}': {error:#}"))?;
			if code != 0 {
				bail!("failed to run command '{cmd}': exit code {code}");
			}
			Ok(())
		},
		Action::Step(Step::Copy(spec), hash) => {
			let hash = hash
				.as_deref()
				.ok_or_else(|| anyhow!("COPY requires filesHash"))?;
			copy(agent, spec, hash, ctx, log, label).await
		},
		Action::Step(Step::Env(pairs), _) => {
			let values: Vec<&str> = pairs.iter().map(|(_, v)| v.as_str()).collect();
			let mut req = root_script(&steps::env_eval_script(&values));
			req.env = ctx.command_env();
			let (stdout, stderr, code) = agent.exec(&req).await?.output().await?;
			if code != 0 {
				bail!(
					"evaluating environment values failed: {}",
					String::from_utf8_lossy(&stderr).trim()
				);
			}
			let mut evaluated: Vec<String> = stdout
				.split(|b| *b == 0)
				.map(|v| String::from_utf8_lossy(v).into_owned())
				.collect();
			evaluated.pop();
			if evaluated.len() != pairs.len() {
				bail!(
					"evaluating environment values returned {} values for {} variables",
					evaluated.len(),
					pairs.len()
				);
			}
			for ((key, _), value) in pairs.iter().zip(evaluated) {
				ctx.env.insert(key.clone(), value);
			}
			Ok(())
		},
		Action::Step(Step::Workdir(path), _) => {
			let dir = steps::resolve_workdir(ctx.workdir.as_deref(), path);
			run_script(agent, &steps::workdir_script(&dir, &ctx.user), log, label).await?;
			ctx.workdir = Some(dir);
			Ok(())
		},
		Action::Step(Step::User { name, sudo }, _) => {
			run_script(agent, &ctx.user_script(name, *sudo), log, label).await?;
			ctx.user.clone_from(name);
			Ok(())
		},
	}
}

async fn copy(
	agent: &AgentClient,
	spec: &CopySpec,
	hash: &str,
	ctx: &BuildContext,
	log: &BuildLog,
	label: &str,
) -> Result<()> {
	run_script(agent, &spec.script(hash, ctx), log, label).await
}

async fn run_script(agent: &AgentClient, script: &str, log: &BuildLog, label: &str) -> Result<()> {
	let code = run_logged(agent, root_script(script), log, label, SCRIPT_TIMEOUT).await?;
	if code != 0 {
		bail!("step failed with exit code {code}");
	}
	Ok(())
}

/// Runs a command, streaming its output into the build log; returns the
/// exit code (`128 + signal` when killed).
async fn run_logged(
	agent: &AgentClient,
	req: ExecRequest,
	log: &BuildLog,
	label: &str,
	timeout: Duration,
) -> Result<i32> {
	let mut session = agent.exec(&req).await?;
	let deadline = tokio::time::Instant::now() + timeout;
	let (mut out, mut err) = (LineSplitter::default(), LineSplitter::default());
	loop {
		let event = match tokio::time::timeout_at(deadline, session.next()).await {
			Ok(Some(event)) => event,
			Ok(None) => bail!("command session ended without an exit status"),
			Err(_) => {
				let _ = session.kill(libc::SIGKILL).await;
				bail!("command timed out after {}", format_duration(timeout));
			},
		};
		match event {
			ExecEvent::Stdout(chunk) => out
				.feed(&chunk)
				.into_iter()
				.for_each(|line| log.info(Some(label), line)),
			ExecEvent::Stderr(chunk) => err
				.feed(&chunk)
				.into_iter()
				.for_each(|line| log.info(Some(label), line)),
			ExecEvent::Exit { code, signal } => {
				out.finish()
					.into_iter()
					.chain(err.finish())
					.for_each(|line| log.info(Some(label), line));
				return Ok(signal.map_or(code, |s| 128 + s));
			},
			ExecEvent::Failed(error) => bail!("command failed: {error}"),
		}
	}
}

/// Fetches and extracts a COPY file context to `<context_dir>/<hash>/`.
async fn ensure_file_context(
	builder: &Builder,
	req: &StartBuild,
	file_sources: &[String],
	context_dir: &Path,
	hash: &str,
) -> Result<()> {
	let dest = context_dir.join(hash);
	if tokio::fs::try_exists(&dest).await.unwrap_or(false) {
		return Ok(());
	}
	tokio::fs::create_dir_all(context_dir).await?;
	let cfg = &builder.inner.config;
	let archive = context_dir.join(format!(".{hash}.{:08x}.tar", rand::random::<u32>()));
	let mut errors = Vec::new();
	let mut fetched = false;
	for source in file_sources {
		let attempt = async {
			let client = NodeClient::new(source, &cfg.secret, cfg.http.clone())?;
			let response = client.get_file(&req.template_id, hash).await?;
			let mut file = tokio::fs::File::create(&archive).await?;
			let mut stream = response.bytes_stream().map_err(std::io::Error::other);
			while let Some(chunk) = stream.try_next().await? {
				file.write_all(&chunk).await?;
			}
			file.sync_all().await?;
			Ok::<_, anyhow::Error>(())
		}
		.await;
		match attempt {
			Ok(()) => {
				fetched = true;
				break;
			},
			Err(error) => errors.push(format!("{source}: {error:#}")),
		}
	}
	if !fetched {
		let _ = tokio::fs::remove_file(&archive).await;
		if errors.is_empty() {
			bail!("file context {hash} is not available (no file sources)");
		}
		bail!("fetching file context {hash} failed: {}", errors.join("; "));
	}
	let staging = context_dir.join(format!(".{hash}.{:08x}.d", rand::random::<u32>()));
	let (a, s) = (archive.clone(), staging.clone());
	let extracted = tokio::task::spawn_blocking(move || extract_context(&a, &s))
		.await
		.map_err(|e| anyhow!(e))
		.and_then(|r| r);
	let _ = tokio::fs::remove_file(&archive).await;
	if let Err(error) = extracted {
		let _ = tokio::fs::remove_dir_all(&staging).await;
		return Err(error.context(format!("extracting file context {hash}")));
	}
	if let Err(error) = tokio::fs::rename(&staging, &dest).await {
		let _ = tokio::fs::remove_dir_all(&staging).await;
		if !tokio::fs::try_exists(&dest).await.unwrap_or(false) {
			return Err(error.into());
		}
	}
	Ok(())
}

/// Extracts a (gzip-sniffed) tar archive keeping permission bits (incl.
/// setuid) but not ownership; entries escaping the destination are skipped.
pub(super) fn extract_context(archive: &Path, dest: &Path) -> Result<()> {
	use std::io::{Read, Seek};
	let mut file = std::fs::File::open(archive)?;
	let mut magic = [0u8; 2];
	let gzip = file.read(&mut magic)? == 2 && magic == [0x1f, 0x8b];
	file.rewind()?;
	let reader: Box<dyn Read> = if gzip {
		Box::new(flate2::read::GzDecoder::new(file))
	} else {
		Box::new(file)
	};
	let mut tar = tar::Archive::new(reader);
	tar.set_preserve_permissions(true);
	tar.set_preserve_ownerships(false);
	tar.set_unpack_xattrs(false);
	tar.set_overwrite(true);
	std::fs::create_dir_all(dest)?;
	tar.unpack(dest)?;
	Ok(())
}

/// Inputs of the template-snapshot phase (finalize and regeneration).
pub(super) struct SnapshotParams<'a> {
	pub build_id:        &'a str,
	pub template_id:     &'a str,
	pub vcpus:           u32,
	pub memory_mb:       u64,
	/// Execution context of start/ready commands and the boot `init=`.
	pub ctx:             &'a BuildContext,
	pub default_user:    &'a str,
	pub default_workdir: Option<&'a str>,
	/// `configure.sh` (finalize only).
	pub configure:       Option<String>,
	pub start_cmd:       Option<&'a str>,
	pub ready_cmd:       Option<&'a str>,
}

/// Boots the rootfs with its own init, runs configure + start/ready, and
/// captures `builds/<id>/snapshot`.
pub(super) async fn snapshot_phase(
	builder: &Builder,
	p: &SnapshotParams<'_>,
	log: &BuildLog,
) -> Result<()> {
	let inner = &builder.inner;
	let store = &inner.store;
	let build_dir = store.build_dir(p.build_id)?;
	let snapshot_dir = build_dir.join(SNAPSHOT);
	if tokio::fs::try_exists(&snapshot_dir).await.unwrap_or(false) {
		tokio::fs::remove_dir_all(&snapshot_dir).await?;
	}
	let name = vm_name(p.build_id, "template");
	let net = inner.vms.build_network(&name, &build_dir).await?;
	let spec = VmSpec {
		name,
		boot: Boot::Cold {
			kernel:  inner.config.kernel.clone(),
			initrd:  None,
			cmdline: kernel_cmdline(&inner.config.arch, &p.ctx.boot_init),
		},
		vcpus: p.vcpus,
		memory_mb: p.memory_mb,
		disk: Some(Disk::Direct { path: build_dir.join(ROOTFS), read_only: false }),
		shares: Vec::new(),
		net: net.net.clone(),
		snapshot_root: Some(build_dir.clone()),
		console_log: build_dir.join("console-template.log"),
		timeout: Some(VM_DEADLINE),
		ready_timeout: TEMPLATE_READY,
		extra_args: net.extra_args.clone(),
		gpu: None,
	};
	let boot_started = Instant::now();
	let vm = inner
		.vms
		.launch(spec)
		.await
		.context("booting the template VM")?;
	let guard = VmGuard { vm: vm.clone(), net: Some(net), guest_os: GuestOs::Linux };
	if let Some(net) = &guard.net {
		net.configure(&vm)
			.await
			.context("configuring guest network")?;
	}
	sync_clock(&vm.agent()).await?;
	log.push(
		"debug",
		Some(FINALIZE),
		format!("Template VM booted in {}", format_duration(boot_started.elapsed())),
	);
	let agent = vm.agent();
	let settle_started = Instant::now();
	let (..) = agent
		.exec(&root_script(SETTLE_INIT))
		.await?
		.output()
		.await?;
	log.push(
		"debug",
		Some(FINALIZE),
		format!("Init system settled in {}", format_duration(settle_started.elapsed())),
	);
	if let Some(script) = &p.configure {
		let code = run_logged(&agent, root_script(script), log, FINALIZE, CONFIGURE_TIMEOUT).await?;
		if code != 0 {
			bail!("configuration script failed with exit code {code}");
		}
	}
	let init = GuestInit {
		env_vars:          p.ctx.env.clone(),
		envd_access_token: String::new(),
		default_user:      Some(p.default_user.to_owned()),
		default_workdir:   p.default_workdir.map(str::to_owned),
		sandbox_id:        String::new(),
		template_id:       p.template_id.to_owned(),
		ca_bundle:         None,
	};
	EnvdClient::new(vm.clone())
		.init(&init)
		.await
		.context("envd did not accept /init")?;

	let start_task =
		start_service(&agent, p.ctx, p.start_cmd, p.ready_cmd, &ServiceLog::Build(log.clone()))
			.await?;
	if let Some(task) = &start_task {
		task.abort();
	}
	log.info(Some(FINALIZE), "Template is ready");
	agent.fs_sync().await?;
	vm.pause().await?;
	vm.snapshot(SNAPSHOT)
		.await
		.context("capturing the template snapshot")?;
	guard.kill().await;
	if !tokio::fs::try_exists(snapshot_dir.join("current-generation"))
		.await
		.unwrap_or(false)
	{
		bail!("the VMM reported a snapshot but {} is incomplete", snapshot_dir.display());
	}
	Ok(())
}

/// Where [`start_service`] reports progress and start command output.
#[derive(Clone)]
pub enum ServiceLog {
	/// The finalize step of a build log.
	Build(BuildLog),
	/// Node tracing of this sandbox (start command output at `debug`).
	Sandbox(String),
}

impl ServiceLog {
	fn info(&self, message: String) {
		match self {
			Self::Build(log) => log.info(Some(FINALIZE), message),
			Self::Sandbox(id) => tracing::info!(sandbox = %id, "{message}"),
		}
	}

	fn output(&self, line: String) {
		match self {
			Self::Build(log) => log.info(Some(FINALIZE), line),
			Self::Sandbox(id) => tracing::debug!(sandbox = %id, "start command: {line}"),
		}
	}

	fn error(&self, message: String) {
		match self {
			Self::Build(log) => log.error(Some(FINALIZE), message),
			Self::Sandbox(id) => tracing::warn!(sandbox = %id, "{message}"),
		}
	}
}

/// Starts a template's service the way its snapshot captured it.
///
/// Runs `start_cmd` in the background (template user, workdir and
/// environment of `ctx`), then polls `ready_cmd` until it exits 0, at once and
/// then after pauses that double up to [`READY_INTERVAL`]. Fails when the start
/// command exits non-zero, or after [`READY_TIMEOUT`]
/// ([`MACOS_READY_CMD_TIMEOUT`] on macOS). A start command without a ready
/// command gets `sleep 20`. Used by template builds and by every sandbox cold
/// boot (whose fresh kernel runs none of it).
///
/// Returns the task that streams the start command's output to `log`; the
/// guest process keeps running when the task is dropped or aborted.
pub async fn start_service(
	agent: &AgentClient,
	ctx: &BuildContext,
	start_cmd: Option<&str>,
	ready_cmd: Option<&str>,
	log: &ServiceLog,
) -> Result<Option<tokio::task::JoinHandle<()>>> {
	let start_cmd = start_cmd.filter(|c| !c.trim().is_empty());
	let ready_cmd = ready_cmd.filter(|c| !c.trim().is_empty());
	if start_cmd.is_none() && ready_cmd.is_none() {
		return Ok(None);
	}
	let run_as = |cmd: &str| ExecRequest {
		cmd:  ctx.shell_argv(cmd),
		cwd:  None,
		env:  ctx.command_env(),
		tty:  false,
		user: Some(ctx.user.clone()),
	};
	let (failed_tx, failed) = tokio::sync::oneshot::channel();
	let start_task = match start_cmd {
		Some(cmd) => {
			log.info(format!("Running start command: {cmd}"));
			let mut session = agent.exec(&run_as(cmd)).await?;
			let log = log.clone();
			Some(tokio::spawn(async move {
				let (mut out, mut err) = (LineSplitter::default(), LineSplitter::default());
				while let Some(event) = session.next().await {
					match event {
						ExecEvent::Stdout(chunk) => {
							out.feed(&chunk).into_iter().for_each(|l| log.output(l));
						},
						ExecEvent::Stderr(chunk) => {
							err.feed(&chunk).into_iter().for_each(|l| log.output(l));
						},
						ExecEvent::Exit { code, signal } => {
							let code = signal.map_or(code, |s| 128 + s);
							// With 0 it may have left its service in the background.
							if code != 0 {
								let _ = failed_tx.send(code);
							}
							return;
						},
						ExecEvent::Failed(error) => {
							log.error(format!("start command: {error}"));
							let _ = failed_tx.send(-1);
							return;
						},
					}
				}
			}))
		},
		None => None,
	};
	// Without a ready command there is a start command (see above).
	let ready = ready_cmd.unwrap_or("sleep 20");
	log.info(format!("Waiting for template to be ready: {ready}"));
	let probe = run_as(&ctx.ready_cmd(ready));
	let limit = match ctx.guest_os {
		GuestOs::Linux => READY_TIMEOUT,
		GuestOs::Macos => MACOS_READY_CMD_TIMEOUT,
	};
	let result = wait_ready(limit, failed, || async {
		let (_, _, code) = agent.exec(&probe).await?.output().await?;
		Ok(code == 0)
	})
	.await;
	match result {
		Ok(()) => Ok(start_task),
		Err(error) => {
			if let Some(task) = &start_task {
				task.abort();
			}
			Err(error)
		},
	}
}

/// Runs `probe` until it says the service is ready: at once, then after pauses
/// that double from [`READY_FIRST_PAUSE`] up to [`READY_INTERVAL`]. Fails once
/// `limit` has passed or the start command `failed` with an exit code,
/// abandoning a probe still running.
async fn wait_ready<F: Future<Output = Result<bool>>>(
	limit: Duration,
	failed: tokio::sync::oneshot::Receiver<i32>,
	mut probe: impl FnMut() -> F,
) -> Result<()> {
	let polling = async {
		let mut pause = READY_FIRST_PAUSE;
		while !probe().await? {
			tokio::time::sleep(pause).await;
			pause = (pause * 2).min(READY_INTERVAL);
		}
		Ok(())
	};
	tokio::select! {
		// A probe such as `sleep 20` succeeds whether or not the service runs.
		biased;
		Ok(code) = failed => bail!("start command failed with exit code {code}"),
		ready = tokio::time::timeout(limit, polling) => ready
			.map_err(|_| anyhow!("ready command timed out after {}", format_duration(limit)))?,
	}
}

/// Recreates the template snapshot of a local artifact on this host
/// (incompatible or missing snapshot), then re-commits its metadata.
pub(super) async fn regenerate_snapshot(
	builder: &Builder,
	mut meta: ArtifactMeta,
	log: &BuildLog,
) -> Result<ArtifactInfo> {
	let host = builder.inner.store.host().clone();
	log.info(
		Some(FINALIZE),
		format!(
			"Regenerating the template snapshot of {} for {}/{}",
			meta.info.build_id, host.arch, host.backend
		),
	);
	// Booting writes the disk. A raw image may be the base of other builds'
	// and sandboxes' overlays and must stay byte-identical to its copies on
	// other nodes: the boot writes to a new overlay over it instead.
	let rootfs = builder.inner.store.rootfs_path(&meta.info.build_id)?;
	if tokio::task::spawn_blocking(move || overlay_in_place(&rootfs))
		.await?
		.context("stacking the rootfs on its raw image")?
	{
		meta.info.base_build_id = Some(meta.info.build_id.clone());
	}
	let ctx = BuildContext::for_artifact(&meta);
	let started = Instant::now();
	let params = SnapshotParams {
		build_id:        &meta.info.build_id,
		template_id:     &meta.template_id,
		vcpus:           meta.info.vcpus,
		memory_mb:       meta.info.memory_mb,
		ctx:             &ctx,
		default_user:    &meta.info.default_user,
		default_workdir: meta.info.default_workdir.as_deref(),
		configure:       None,
		start_cmd:       meta.start_cmd.as_deref(),
		ready_cmd:       meta.ready_cmd.as_deref(),
	};
	snapshot_phase(builder, &params, log).await?;
	log.info(
		Some(FINALIZE),
		format!("Snapshot regenerated in {}", format_duration(started.elapsed())),
	);
	meta.info.node_id = host.node_id;
	meta.info.arch = host.arch;
	meta.info.backend = host.backend;
	meta.info.cpu_baseline = host.cpu_baseline;
	meta.info.has_snapshot = true;
	let build_id = meta.info.build_id.clone();
	builder.inner.store.commit(&build_id, meta).await
}

/// Every phase that runs a VM ([`vm_name`]).
pub(super) const VM_PHASES: [&str; 3] = ["unpack", "steps", "template"];

/// VM instance name for a build phase (`b-<16 hex>-<phase>`).
pub(super) fn vm_name(build_id: &str, phase: &str) -> String {
	let id: String = build_id
		.chars()
		.filter(char::is_ascii_alphanumeric)
		.map(|c| c.to_ascii_lowercase())
		.take(16)
		.collect();
	format!("b-{id}-{phase}")
}

/// Kernel command line booting the generated initramfs (agent as `/init`).
fn initramfs_cmdline(arch: &str) -> String {
	format!("{} rdinit=/init", base_cmdline(arch))
}

/// Upstream-style duration (`1m2.5s`, `850ms`).
pub(super) fn format_duration(d: Duration) -> String {
	let ms = d.as_millis();
	if ms < 1000 {
		return format!("{ms}ms");
	}
	let secs = d.as_secs_f64();
	if secs < 60.0 {
		return format!("{secs:.1}s");
	}
	let minutes = d.as_secs() / 60;
	let rest = secs - (minutes * 60) as f64;
	format!("{minutes}m{rest:.1}s")
}

/// Locates an e2fsprogs tool (Homebrew keg on macOS, sbin dirs, then PATH).
fn e2fs_tool(name: &str) -> PathBuf {
	const DIRS: &[&str] = &[
		"/opt/homebrew/opt/e2fsprogs/sbin",
		"/usr/local/opt/e2fsprogs/sbin",
		"/usr/sbin",
		"/sbin",
		"/usr/bin",
		"/bin",
	];
	DIRS
		.iter()
		.map(|dir| Path::new(dir).join(name))
		.find(|p| p.is_file())
		.unwrap_or_else(|| PathBuf::from(name))
}

async fn run_tool(tool: &str, args: &[&std::ffi::OsStr], ok_codes: &[i32]) -> Result<()> {
	let path = e2fs_tool(tool);
	let output = tokio::process::Command::new(&path)
		.args(args)
		.output()
		.await
		.with_context(|| format!("running {} (install e2fsprogs)", path.display()))?;
	let code = output.status.code().unwrap_or(-1);
	if !ok_codes.contains(&code) {
		bail!("{tool} failed ({code}): {}", String::from_utf8_lossy(&output.stderr).trim());
	}
	Ok(())
}

/// Creates a sparse ext4 image of `disk_mb` MiB.
async fn mkfs(path: &Path, disk_mb: u64) -> Result<()> {
	let _ = tokio::fs::remove_file(path).await;
	let file = tokio::fs::File::create(path).await?;
	file.set_len(disk_mb << 20).await?;
	drop(file);
	run_tool(
		"mkfs.ext4",
		&[
			"-q".as_ref(),
			"-F".as_ref(),
			"-m".as_ref(),
			"0".as_ref(),
			"-L".as_ref(),
			"rootfs".as_ref(),
			path.as_os_str(),
		],
		&[0],
	)
	.await
}

/// Grows (never shrinks) a raw ext4 image to `disk_mb` MiB. An overlay
/// cannot grow; stacked builds are never smaller than requested.
async fn grow_rootfs(path: &Path, disk_mb: u64) -> Result<()> {
	let target = disk_mb << 20;
	let owned = path.to_owned();
	let (overlay, len) = tokio::task::spawn_blocking(move || {
		Ok::<_, std::io::Error>((is_overlay_disk(&owned)?, disk_size(&owned)?))
	})
	.await??;
	if len >= target {
		return Ok(());
	}
	if overlay {
		bail!("the {} MiB overlay rootfs cannot grow to {disk_mb} MiB", len >> 20);
	}
	// Replays the journal of images captured while mounted; 1 = errors fixed.
	run_tool("e2fsck", &["-f".as_ref(), "-y".as_ref(), path.as_os_str()], &[0, 1]).await?;
	tokio::fs::OpenOptions::new()
		.write(true)
		.open(path)
		.await?
		.set_len(target)
		.await?;
	run_tool("resize2fs", &[path.as_os_str()], &[0]).await
}

async fn disk_mb_of(path: &Path) -> Result<u64> {
	let path = path.to_owned();
	Ok(tokio::task::spawn_blocking(move || disk_size(&path)).await?? >> 20)
}

#[cfg(test)]
mod tests {
	use std::io::Write;

	use super::*;

	/// GC4 agent stub: answers `hello`; `exec` fails for user `root123` the way
	/// the real agent does and exits with code 7 otherwise.
	async fn stub_agent(stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite) {
		use tokio::io::{AsyncReadExt, AsyncWriteExt};
		use vmon_agent::proto;
		let (mut reader, mut writer) = tokio::io::split(stream);
		let mut header = [0u8; 9];
		while reader.read_exact(&mut header).await.is_ok() {
			if header == proto::SYNC {
				continue;
			}
			let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
			let id = u32::from_le_bytes(header[5..9].try_into().unwrap());
			let mut payload = vec![0u8; len];
			reader.read_exact(&mut payload).await.unwrap();
			if header[4] != proto::FRAME_REQ {
				continue;
			}
			let req: serde_json::Value = serde_json::from_slice(&payload).unwrap();
			let (ty, body) = match serde_json::from_value::<Op>(req["op"].clone()).unwrap() {
				Op::Hello => (proto::FRAME_RESP, json!({ "ok": true, "epoch": req["epoch"] })),
				Op::Exec if req["user"] == "root123" => (
					proto::FRAME_RESP,
					json!({ "ok": false, "error": "unauthenticated: invalid username: 'root123'" }),
				),
				Op::Exec => (proto::FRAME_EXIT, json!({ "code": 7, "signal": null })),
				op => panic!("unexpected op {op:?}"),
			};
			let body = body.to_string();
			let mut frame = Vec::with_capacity(9 + body.len());
			frame.extend_from_slice(&u32::try_from(body.len()).unwrap().to_le_bytes());
			frame.push(ty);
			frame.extend_from_slice(&id.to_le_bytes());
			frame.extend_from_slice(body.as_bytes());
			writer.write_all(&frame).await.unwrap();
		}
	}

	#[tokio::test]
	async fn a_build_cancelled_while_its_guest_powers_off_ends_the_vm() {
		let dir = tempfile::tempdir().unwrap();
		let vms = super::super::tests::builder(dir.path()).inner.vms.clone();
		let vmm = super::super::tests::fake_vmm(dir.path(), "steps");
		let agent = tokio::net::UnixListener::bind(vms.instance_dir("steps").join("agent.sock"));
		let agent = agent.unwrap();
		tokio::spawn(async move { stub_agent(agent.accept().await.unwrap().0).await });
		// The fake VMM is this process: a macOS guest's is asked to quit first,
		// and killed only long after this test has ended.
		let vm = vms
			.adopt("steps", std::process::id(), dir.path().join("console.log"), None)
			.await
			.unwrap();
		let guard = VmGuard { vm, net: None, guest_os: GuestOs::Macos };

		let wait = guard.wait_poweroff(Duration::from_mins(1));
		let cancelled = tokio::time::timeout(Duration::from_millis(50), wait).await;
		assert!(cancelled.is_err(), "the guest does not power off");
		tokio::time::timeout(Duration::from_secs(10), vmm)
			.await
			.expect("the VM is asked to quit")
			.unwrap();
	}

	#[tokio::test]
	async fn run_step_failures_use_upstream_wording() {
		let (host, guest) = tokio::io::duplex(1 << 16);
		tokio::spawn(stub_agent(guest));
		let agent = AgentClient::handshake(host).await.unwrap();
		let dir = tempfile::tempdir().unwrap();
		let log = BuildLog::create(&dir.path().join("build.log"));
		let mut ctx = BuildContext { user: "user".into(), ..BuildContext::default() };
		let run = |user: Option<&str>| {
			Action::Step(Step::Run { cmd: "whoami".into(), user: user.map(str::to_owned) }, None)
		};

		let error = execute(&agent, &run(Some("root123")), &mut ctx, &log, "1")
			.await
			.unwrap_err();
		assert_eq!(
			format!("{error:#}"),
			"failed to run command 'whoami': command failed: unauthenticated: invalid username: \
			 'root123'",
			"E2B SDK test_run_command_as_user_that_does_not_exist matches this text"
		);
		let error = execute(&agent, &run(None), &mut ctx, &log, "1")
			.await
			.unwrap_err();
		assert_eq!(format!("{error:#}"), "failed to run command 'whoami': exit code 7");
	}
	#[test]
	fn vm_names_fit_runtime_constraints() {
		let name = vm_name("0F1E2D3C-4B5A-6978-8796-A5B4C3D2E1F0", "template");
		assert_eq!(name, "b-0f1e2d3c4b5a6978-template");
		assert!(name.len() <= 40);
	}

	#[test]
	fn durations_render_like_upstream() {
		assert_eq!(format_duration(Duration::from_millis(850)), "850ms");
		assert_eq!(format_duration(Duration::from_millis(12_340)), "12.3s");
		assert_eq!(format_duration(Duration::from_millis(62_500)), "1m2.5s");
	}

	fn tar_with(gzip: bool) -> Vec<u8> {
		let mut builder = tar::Builder::new(Vec::new());
		let mut header = tar::Header::new_gnu();
		header.set_size(3);
		header.set_mode(0o4755);
		header.set_uid(4242);
		header.set_cksum();
		builder
			.append_data(&mut header, "bin/tool", &b"abc"[..])
			.unwrap();
		let mut header = tar::Header::new_gnu();
		header.set_size(1);
		header.set_mode(0o644);
		header.set_cksum();
		builder
			.append_data(&mut header, "../escape", &b"x"[..])
			.unwrap_or(());
		let data = builder.into_inner().unwrap();
		if !gzip {
			return data;
		}
		let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
		encoder.write_all(&data).unwrap();
		encoder.finish().unwrap()
	}

	#[tokio::test(start_paused = true)]
	async fn readiness_is_checked_soon_then_ever_more_rarely_until_the_limit() {
		let started = tokio::time::Instant::now();
		let mut at = Vec::new();
		let (_running, failed) = tokio::sync::oneshot::channel();
		wait_ready(READY_TIMEOUT, failed, || {
			at.push(started.elapsed());
			let ready = at.len() == 9;
			async move { Ok(ready) }
		})
		.await
		.unwrap();
		assert!(at[0].is_zero(), "the first check does not wait");
		for (pause, expected) in at
			.windows(2)
			.zip([50, 100, 200, 400, 800, 1600, 2000, 2000])
		{
			let (pause, expected) =
				(pause[1].saturating_sub(pause[0]), Duration::from_millis(expected));
			// The timer rounds up to its millisecond.
			assert!(pause >= expected && pause <= expected + Duration::from_millis(2), "{pause:?}");
		}

		let started = tokio::time::Instant::now();
		let (_running, failed) = tokio::sync::oneshot::channel();
		let error = wait_ready(MACOS_READY_CMD_TIMEOUT, failed, || async { Ok(false) })
			.await
			.unwrap_err();
		assert!(started.elapsed() < MACOS_READY_CMD_TIMEOUT + Duration::from_secs(1));
		assert!(
			error
				.to_string()
				.ends_with(&format_duration(MACOS_READY_CMD_TIMEOUT)),
			"{error}"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_start_command_that_fails_during_the_ready_command_fails_the_start() {
		// The default ready command.
		let probe = || async {
			tokio::time::sleep(Duration::from_secs(20)).await;
			Ok(true)
		};
		let started = tokio::time::Instant::now();
		let (exit, failed) = tokio::sync::oneshot::channel();
		tokio::spawn(async move {
			tokio::time::sleep(Duration::from_secs(1)).await;
			exit.send(7).unwrap();
		});
		let error = wait_ready(READY_TIMEOUT, failed, probe).await.unwrap_err();
		assert_eq!(error.to_string(), "start command failed with exit code 7");
		assert!(started.elapsed() < Duration::from_secs(2), "without waiting for the probe");

		// One that exits with 0 only drops the sender.
		let (exit, failed) = tokio::sync::oneshot::channel();
		drop(exit);
		wait_ready(READY_TIMEOUT, failed, probe).await.unwrap();
	}

	#[test]
	fn context_extraction_sniffs_gzip_keeps_setuid_and_stays_inside() {
		use std::os::unix::fs::PermissionsExt;
		for gzip in [true, false] {
			let dir = tempfile::tempdir().unwrap();
			let archive = dir.path().join("ctx.tar");
			std::fs::write(&archive, tar_with(gzip)).unwrap();
			let dest = dir.path().join("out");
			extract_context(&archive, &dest).unwrap();
			let tool = dest.join("bin/tool");
			assert_eq!(std::fs::read(&tool).unwrap(), b"abc");
			assert_eq!(
				std::fs::metadata(&tool).unwrap().permissions().mode() & 0o7777,
				0o4755,
				"gzip={gzip}"
			);
			assert!(!dir.path().join("escape").exists());
		}
	}
}
