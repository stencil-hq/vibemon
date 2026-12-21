//! Real macOS guest lifecycle test (gated: `VMON_E2E=1`, Apple Silicon only).
//!
//! Installs a prepared macOS image as a build, serves the node API over HTTP,
//! and drives one sandbox through create → envd → commands → network policy →
//! pause → resume → kill, printing latencies.
//!
//! Environment: `VMON_BIN` (signed `vmon`) and `VMON_MACOS_IMAGE` (directory
//! made by `vmon macos-image`). Run it in the login session of the user, with
//! one of the Mac's two macOS guest slots free. A locked screen skips the
//! memory pause: macOS then refuses to save guests.
#![cfg(target_os = "macos")]

use std::{
	collections::BTreeMap,
	path::PathBuf,
	sync::Arc,
	time::{Duration, Instant},
};

use vmon_cluster::NodeId;
use vmon_node::{
	api::{
		ArtifactInfo, CreateSandbox, GuestInit, GuestOs, NetworkPolicy, PauseSandbox, ResumeSandbox,
		SandboxState, StartProcess,
	},
	artifacts::ArtifactMeta,
	build::{BuildConfig, Builder},
	client::NodeClient,
	egress::{Egress, EgressConfig},
	envd::EnvdClient,
	gc4::ExecRequest,
	host,
	macos::{GuestFiles, MacosSlots, image::Image},
	net::{NetManager, NetMode},
	sandbox::{ManagerConfig, SandboxManager, now_ms},
	server,
	vm::{Vm, VmRuntime, VmRuntimeConfig, VmmIsolation},
	volumes::VolumeStore,
};

const SECRET: &str = "node-e2e-secret";
const VCPUS: u32 = 4;
const MEMORY_MB: u64 = 4096;

/// SIGKILLs every VMM still running when the test ends.
struct KillOnDrop(Arc<SandboxManager>);

impl Drop for KillOnDrop {
	fn drop(&mut self) {
		for sandbox in self.0.list() {
			if let Ok(vm) = self.0.live_vm(&sandbox.sandbox_id)
				&& let Ok(pid) = libc::pid_t::try_from(vm.pid())
			{
				// SAFETY: kill(2) on a VMM this test launched.
				unsafe { libc::kill(pid, libc::SIGKILL) };
			}
		}
	}
}

/// Runs a shell command as root in the guest: exit code and trimmed stdout.
async fn sh(vm: &Vm, script: &str) -> (i32, String) {
	let request = ExecRequest {
		cmd: vec!["/bin/sh".into(), "-c".into(), script.into()],
		..ExecRequest::default()
	};
	let (stdout, _, code) = vm
		.agent()
		.exec(&request)
		.await
		.unwrap()
		.output()
		.await
		.unwrap();
	(code, String::from_utf8_lossy(&stdout).trim().to_owned())
}

/// Whether the guest gets any HTTP answer from `url`.
async fn reaches(vm: &Vm, url: &str) -> bool {
	sh(vm, &format!("/usr/bin/curl -sS -m 15 -o /dev/null {url}"))
		.await
		.0 == 0
}

#[tokio::test(flavor = "multi_thread")]
async fn macos_sandbox_create_run_pause_resume_kill() {
	if std::env::var("VMON_E2E").as_deref() != Ok("1") {
		eprintln!("skipping: set VMON_E2E=1");
		return;
	}
	let env_path =
		|name: &str| PathBuf::from(std::env::var(name).unwrap_or_else(|_| panic!("{name} not set")));
	let vmon_bin = env_path("VMON_BIN");
	let image_dir = env_path("VMON_MACOS_IMAGE");
	let image = Image::open(&image_dir).unwrap();
	// Beside the image: clones are instant only on the same volume.
	let data = tempfile::Builder::new()
		.prefix("vmon-macos-e2e")
		.tempdir_in(image_dir.parent().unwrap())
		.unwrap();
	let run_dir = PathBuf::from(format!("/tmp/vmon-mac-{}", std::process::id()));

	let vms = VmRuntime::new(VmRuntimeConfig {
		vmon_bin:         vmon_bin.clone(),
		run_dir:          run_dir.clone(),
		boot_concurrency: 1,
		isolation:        VmmIsolation::Default,
		net:              NetManager::new(NetMode::Auto, "172.20.0.0/16", None, &[]).unwrap(),
	})
	.unwrap();
	let egress = Egress::start(EgressConfig {
		data_dir:       data.path().to_owned(),
		internal_allow: Vec::new(),
		nameservers:    vec![vmon_node::egress::policy::DEFAULT_NAMESERVER],
		proxy_port:     0,
	})
	.await
	.unwrap();
	let builder = Builder::new(
		BuildConfig {
			data_dir:        data.path().to_owned(),
			node_id:         NodeId(7),
			arch:            "aarch64".into(),
			backend:         host::backend().into(),
			cpu_baseline:    String::new(),
			envd_version:    vmon_agent::envd::ENVD_VERSION.into(),
			kernel:          PathBuf::new(),
			agent_binary:    PathBuf::new(),
			max_parallel:    1,
			step_cache_mb:   0,
			secret:          SECRET.into(),
			http:            reqwest::Client::new(),
			registry_mirror: None,
			object_store:    None,
		},
		vms.clone(),
	)
	.unwrap();

	// The image as a finished build.
	let build_id = uuid::Uuid::new_v4().to_string();
	let store = builder.artifacts();
	let build_dir = store.build_dir(&build_id).unwrap();
	std::fs::create_dir_all(&build_dir).unwrap();
	let installed = Instant::now();
	image
		.files
		.clone_to(&GuestFiles::new(&build_dir, store.rootfs_path(&build_id).unwrap()), true)
		.unwrap();
	store
		.commit(&build_id, ArtifactMeta {
			info:          ArtifactInfo {
				build_id:        build_id.clone(),
				node_id:         NodeId(7),
				arch:            "aarch64".into(),
				guest_os:        GuestOs::Macos,
				backend:         host::backend().into(),
				cpu_baseline:    String::new(),
				has_snapshot:    false,
				bytes:           0,
				base_build_id:   None,
				base_bytes:      0,
				envd_version:    vmon_agent::envd::ENVD_VERSION.into(),
				vcpus:           VCPUS,
				memory_mb:       MEMORY_MB,
				disk_mb:         0,
				default_user:    image.user.clone(),
				default_workdir: None,
				env:             BTreeMap::new(),
			},
			template_id:   "tplmac".into(),
			boot_init:     String::new(),
			start_cmd:     None,
			ready_cmd:     None,
			agent_digest:  image.agent_digest.clone(),
			created_at_ms: 0,
		})
		.await
		.expect("commit the image as a build");
	eprintln!("image installed as a build: {:?}", installed.elapsed());

	let slots = MacosSlots::new(1);
	let manager = SandboxManager::new(
		ManagerConfig {
			data_dir:                data.path().to_owned(),
			arch:                    "aarch64".into(),
			kernel:                  PathBuf::new(),
			envd_version:            vmon_agent::envd::ENVD_VERSION.into(),
			run_dir:                 run_dir.clone(),
			object_store:            None,
			lazy_resume:             false,
			s3_mounts_allow_private: false,
			gpus:                    Arc::new(vmon_node::gpu::GpuPool::empty()),
			macos_slots:             slots.clone(),
		},
		vms,
		builder,
		egress,
		VolumeStore::new(data.path().join("volumes")).unwrap(),
		None,
	)
	.unwrap();
	let _reaper = KillOnDrop(Arc::clone(&manager));
	let router = axum::Router::new()
		.nest(
			vmon_node::api::PREFIX,
			server::sandbox_routes(Arc::clone(&manager), server::Peers::default()),
		)
		.layer(vmon_cluster::require_secret(Arc::from(SECRET.as_bytes())));
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let host_port = listener.local_addr().unwrap().port();
	tokio::spawn(async move { axum::serve(listener, router).await });
	let client =
		NodeClient::new(&format!("http://127.0.0.1:{host_port}"), SECRET, reqwest::Client::new())
			.unwrap();

	// --- Create. ---
	let id = "imacostestsandbox0001".to_owned();
	let init = GuestInit {
		env_vars:          BTreeMap::from([("HELLO".into(), "world".into())]),
		envd_access_token: String::new(),
		default_user:      Some(image.user.clone()),
		default_workdir:   None,
		sandbox_id:        id.clone(),
		template_id:       "tplmac".into(),
		ca_bundle:         None,
	};
	let request = CreateSandbox {
		sandbox_id:       id.clone(),
		team_id:          "team".into(),
		template_id:      "tplmac".into(),
		build_id:         build_id.clone(),
		artifact_sources: Vec::new(),
		vcpus:            VCPUS,
		memory_mb:        MEMORY_MB,
		disk_mb:          0,
		end_at_ms:        now_ms() + 1_800_000,
		init:             init.clone(),
		network:          NetworkPolicy::default(),
		volume_mounts:    Vec::new(),
		s3_mounts:        Vec::new(),
		cold_boot:        false,
		gpus:             0,
	};
	let started = Instant::now();
	let created = client
		.create_sandbox(&request)
		.await
		.expect("create sandbox");
	eprintln!("create (clone + cold boot + envd /init): {:?}", started.elapsed());
	assert_eq!(created.state, SandboxState::Running);
	let vm = manager.live_vm(&id).unwrap();
	let (code, version) = sh(&vm, "/usr/bin/sw_vers -productVersion").await;
	assert_eq!(code, 0);
	eprintln!("guest macOS {version}");

	// A second guest does not fit; the error lets the driver look elsewhere.
	let second = CreateSandbox { sandbox_id: "imacostestsandbox0002".into(), ..request.clone() };
	let refused = client
		.create_sandbox(&second)
		.await
		.expect_err("only one slot");
	assert_eq!(refused.code(), "busy");

	// --- envd runs commands as the image's user with the sandbox's env. ---
	client
		.start_process(&id, &StartProcess {
			cmd:  "/bin/sh".into(),
			args: vec!["-c".into(), "echo $(id -un) $HELLO $HOME > /tmp/who".into()],
			envs: BTreeMap::new(),
			cwd:  None,
			user: None,
		})
		.await
		.expect("start a process through envd");
	tokio::time::sleep(Duration::from_secs(1)).await;
	let who = vm.agent().fs_read("/tmp/who").await.unwrap();
	assert_eq!(String::from_utf8_lossy(&who).trim(), format!("{0} world /Users/{0}", image.user));
	let metrics = EnvdClient::new(vm.clone())
		.metrics()
		.await
		.expect("envd metrics");
	assert_eq!(metrics.mem_total >> 20, MEMORY_MB, "envd reports the guest's memory");
	assert_eq!(
		client.open_tunnel(&id, 9).await.expect_err("closed").code(),
		"port_closed",
		"errno of a closed port reaches the host as Linux's"
	);

	// --- Egress: internet yes, the host and private ranges no. ---
	assert!(reaches(&vm, "https://api.github.com").await, "no internet access");
	assert!(
		!reaches(&vm, &format!("http://10.0.2.2:{host_port}")).await,
		"the guest reached a service on the Mac"
	);
	let deny_all = NetworkPolicy { deny_out: vec!["0.0.0.0/0".into()], ..NetworkPolicy::default() };
	client
		.update_network(&id, &deny_all)
		.await
		.expect("live network update");
	assert!(!reaches(&vm, "https://api.github.com").await, "a live deny did not apply");

	// --- Pause with memory, unless the Mac's screen is locked. ---
	let resume = |cold_boot: bool| ResumeSandbox {
		end_at_ms: now_ms() + 1_800_000,
		init: init.clone(),
		network: NetworkPolicy::default(),
		volume_mounts: Vec::new(),
		s3_mounts: Vec::new(),
		cold_boot,
		remote: None,
		meta: None,
		artifact_sources: Vec::new(),
		gpus: 0,
	};
	let (_, sleeper) = sh(&vm, "nohup sleep 86400 >/dev/null 2>&1 & echo $!").await;
	let paused = Instant::now();
	match client
		.pause_sandbox(&id, &PauseSandbox { memory: true, handover: false })
		.await
	{
		Ok(info) => {
			eprintln!("pause (save + VMM exit): {:?}", paused.elapsed());
			assert_eq!(info.state, SandboxState::Paused);
			let resumed = Instant::now();
			client
				.resume_sandbox(&id, &resume(false))
				.await
				.expect("resume");
			eprintln!("resume (clone + restore + envd /init): {:?}", resumed.elapsed());
			let vm = manager.live_vm(&id).unwrap();
			assert_eq!(sh(&vm, &format!("kill -0 {sleeper}")).await.0, 0, "memory was not restored");
			assert!(reaches(&vm, "https://api.github.com").await, "no network after resume");
		},
		Err(error) => {
			assert!(error.to_string().contains("screen unlocked"), "pause failed: {error}");
			eprintln!("SKIPPED the memory pause: this Mac's screen is locked");
			let vm = manager.live_vm(&id).unwrap();
			assert_eq!(sh(&vm, "true").await.0, 0, "a refused pause must leave the guest running");
		},
	}

	// --- Filesystem-only pause: the disk survives, processes do not. ---
	let vm = manager.live_vm(&id).unwrap();
	assert_eq!(sh(&vm, "echo kept > /Users/Shared/marker").await.0, 0);
	client
		.pause_sandbox(&id, &PauseSandbox { memory: false, handover: false })
		.await
		.expect("filesystem pause");
	client
		.resume_sandbox(&id, &resume(true))
		.await
		.expect("cold resume");
	let vm = manager.live_vm(&id).unwrap();
	assert_eq!(sh(&vm, "cat /Users/Shared/marker").await, (0, "kept".to_owned()));
	assert_ne!(sh(&vm, &format!("kill -0 {sleeper}")).await.0, 0, "a cold boot kept a process");

	// --- Kill deletes the guest's files and frees its slot. ---
	client.kill_sandbox(&id).await.expect("kill");
	let dir = data.path().join("sandboxes").join(&id);
	let gone = || {
		slots.used() == 0
			&& ["rootfs.img", "aux.img", "identity.json"]
				.iter()
				.all(|file| !dir.join(file).exists())
	};
	let killed = Instant::now();
	while !gone() && killed.elapsed() < Duration::from_secs(30) {
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	assert!(gone(), "slots used: {}, files kept in {}", slots.used(), dir.display());
	drop(data);
	let _ = std::fs::remove_dir_all(&run_dir);
}
