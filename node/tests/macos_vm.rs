//! Real macOS guest lifecycle test (gated: `VMON_E2E=1`, Apple Silicon only).
//!
//! Builds a template from a prepared macOS image, serves the node API over
//! HTTP, and drives one sandbox of it through create → envd → commands →
//! network policy → snapshot → pause → resume → kill, printing latencies.
//!
//! Environment: `VMON_BIN` (signed `vmon`) and `VMON_MACOS_IMAGE` (directory
//! made by `vmon macos-image`). Run it in the login session of the user, with
//! one of the Mac's two macOS guest slots free. With a locked screen macOS
//! refuses to restore a guest's memory, and sometimes to save it: the test then
//! checks that the sandbox keeps its files.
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
		ArtifactInfo, BuildBase, BuildState, BuildStep, CreateSandbox, GuestInit, GuestOs,
		MACOS_SCREEN_LOCKED, NetworkPolicy, PauseSandbox, ResumeSandbox, SandboxState,
		SnapshotSandbox, StartBuild, StartProcess, TemplateVersion,
	},
	build::{BuildConfig, Builder, Sources},
	client::NodeClient,
	egress::{Egress, EgressConfig},
	envd::EnvdClient,
	gc4::ExecRequest,
	host,
	macos::{MacosBuilds, MacosSlots, image::Image},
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

/// Connects to the agent's vsock port from inside the guest, by every address
/// that could mean this guest, and exits 1 if the agent ever answers (2 if the
/// guest does not know its own address).
const HIJACK: &str = r#"
#include <stdio.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/vsock.h>
#include <unistd.h>
int main(void) {
	unsigned own = 0;
	int answered = 0;
	if (ioctl(socket(AF_VSOCK, SOCK_STREAM, 0), IOCTL_VM_SOCKETS_GET_LOCAL_CID, &own)) return 2;
	unsigned cids[] = { own, 1, VMADDR_CID_HOST };
	alarm(60);
	for (int i = 0; i < 3; i++) {
		struct sockaddr_vm to;
		struct timeval wait = { 5, 0 };
		char reply[9];
		int s = socket(AF_VSOCK, SOCK_STREAM, 0);
		memset(&to, 0, sizeof to);
		to.svm_len = sizeof to;
		to.svm_family = AF_VSOCK;
		to.svm_port = 4904;
		to.svm_cid = cids[i];
		setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &wait, sizeof wait);
		int connected = connect(s, (struct sockaddr *)&to, sizeof to) == 0;
		long got = connected ? read(s, reply, sizeof reply) : -1;
		printf("cid %u: connected %d, read %ld; ", cids[i], connected, got);
		if (got > 0) answered = 1;
		close(s);
	}
	return answered;
}
"#;

/// Whether the guest gets any HTTP answer from `url`.
async fn reaches(vm: &Vm, url: &str) -> bool {
	sh(vm, &format!("/usr/bin/curl -sS -m 15 -o /dev/null {url}"))
		.await
		.0 == 0
}

fn step(kind: &str, args: &[&str]) -> BuildStep {
	BuildStep {
		kind:       kind.into(),
		args:       args.iter().map(ToString::to_string).collect(),
		files_hash: None,
		force:      false,
	}
}

/// Serves one uploaded file context (`app/run.sh`, `app/sub/data`) the way a
/// node does; returns the node URL.
async fn serve_context() -> String {
	let mut archive = tar::Builder::new(Vec::new());
	for (path, mode, body) in
		[("app/run.sh", 0o755, "#!/bin/sh\necho ran\n"), ("app/sub/data", 0o640, "data\n")]
	{
		let mut header = tar::Header::new_gnu();
		header.set_size(body.len() as u64);
		header.set_mode(mode);
		header.set_cksum();
		archive
			.append_data(&mut header, path, body.as_bytes())
			.unwrap();
	}
	let archive = archive.into_inner().unwrap();
	let app = axum::Router::new().route(
		"/node/v1/files/{template}/{hash}",
		axum::routing::get(move || std::future::ready(archive.clone())),
	);
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let url = format!("http://{}", listener.local_addr().unwrap());
	tokio::spawn(async move { axum::serve(listener, app).await });
	url
}

/// Builds a template that uses every step kind, a start command, and the
/// ready command of the SDK's `wait_for_port`. A step also proves that builds
/// cannot reach services of the Mac.
async fn build_template(builder: &Builder, image: &str, user: &str) -> ArtifactInfo {
	let context = serve_context().await;
	let port = context.rsplit(':').next().unwrap().to_owned();
	let mut copy = step("COPY", &["app", "/Users/Shared/app", "", ""]);
	copy.files_hash = Some("ab".repeat(32));
	let build_id = uuid::Uuid::new_v4().to_string();
	let request = StartBuild {
		build_id:         build_id.clone(),
		template_id:      "tplmac".into(),
		team_id:          "team".into(),
		from:             BuildBase::MacosImage { name: image.into() },
		steps:            vec![
			copy,
			step("ENV", &["GREETING", "hello", "APP", "/Users/Shared/app"]),
			step("USER", &["dev", "true"]),
			step("RUN", &["id -un > /Users/Shared/ran-as; sudo -n id -u > /Users/Shared/sudo"]),
			step("USER", &[user]),
			step("WORKDIR", &[&format!("/Users/{user}/work")]),
			step("RUN", &["\"$APP/run.sh\" > out && pwd > dir"]),
			step("RUN", &["curl -fsS -m 20 -o /dev/null https://api.github.com"]),
			step("RUN", &[&format!("! curl -sS -m 5 -o /dev/null http://10.0.2.2:{port}/")]),
		],
		start_cmd:        Some(
			"echo \"$GREETING\" > /tmp/service; exec python3 -m http.server 8123 -d /tmp".into(),
		),
		ready_cmd:        Some("[ -n \"$(ss -Htuln sport = :8123)\" ]".into()),
		vcpus:            VCPUS,
		memory_mb:        MEMORY_MB,
		disk_mb:          200_000,
		file_sources:     Vec::new(),
		force:            false,
		template_version: TemplateVersion::V2_1,
	};
	let started = Instant::now();
	let sources = Sources { files: vec![context], parent: Vec::new() };
	builder.start(request, sources).unwrap();
	let mut offset = 0;
	loop {
		let status = builder.status(&build_id, offset).unwrap();
		offset = status.logs_total;
		for entry in &status.logs {
			eprintln!("  build {}: {}", entry.step.as_deref().unwrap_or("-"), entry.message);
		}
		match status.status {
			BuildState::Ready => {
				eprintln!("template build: {:?}", started.elapsed());
				return status.artifact.unwrap();
			},
			BuildState::Error | BuildState::Cancelled => panic!("build failed: {:?}", status.reason),
			BuildState::Waiting | BuildState::Building => {},
		}
		tokio::time::sleep(Duration::from_millis(500)).await;
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn macos_template_and_sandbox_lifecycle() {
	if std::env::var("VMON_E2E").as_deref() != Ok("1") {
		eprintln!("skipping: set VMON_E2E=1");
		return;
	}
	let env_path =
		|name: &str| PathBuf::from(std::env::var(name).unwrap_or_else(|_| panic!("{name} not set")));
	let vmon_bin = env_path("VMON_BIN");
	let image_dir = env_path("VMON_MACOS_IMAGE");
	let image = Image::open(&image_dir).unwrap();
	// On the image's volume, where clones are instant.
	let data = tempfile::Builder::new()
		.prefix("vmon-macos-e2e")
		.tempdir_in(vmon_bin.parent().unwrap())
		.unwrap();
	let run_dir = PathBuf::from(format!("/tmp/vmon-mac-{}", std::process::id()));

	let vms = VmRuntime::new(VmRuntimeConfig {
		vmon_bin:         vmon_bin.clone(),
		run_dir:          run_dir.clone(),
		node_id:          NodeId(7),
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
	vms.net().set_egress(egress.clone());
	let slots = MacosSlots::new(1);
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
			macos:           MacosBuilds {
				slots:  slots.clone(),
				images: image_dir.parent().unwrap().to_owned(),
				agent:  None,
			},
		},
		vms.clone(),
	)
	.unwrap();

	let name = image_dir.file_name().unwrap().to_str().unwrap();
	let built = build_template(&builder, name, &image.user).await;
	assert_eq!((built.guest_os, built.has_snapshot), (GuestOs::Macos, false));
	assert_eq!(built.default_user, image.user);
	assert_eq!(slots.used(), 0, "the build kept its slot");
	let build_id = built.build_id;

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
			macos_memory_pause:      true,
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

	// --- What the template's steps and start command left. ---
	let user = &image.user;
	for (script, want) in [
		("cat /Users/Shared/ran-as /Users/Shared/sudo", "dev\n0".to_owned()),
		("cat ~USER/work/out ~USER/work/dir", format!("ran\n/Users/{user}/work")),
		("stat -f '%Su:%Sg %Lp' /Users/Shared/app/run.sh", format!("{user}:staff 755")),
		("stat -f '%Lp' /Users/Shared/app/sub/data", "640".to_owned()),
		("cat /tmp/service", "hello".to_owned()),
	] {
		let script = script.replace("USER", user);
		assert_eq!(sh(&vm, &script).await, (0, want), "{script}");
	}

	// --- An unprivileged process of the guest cannot take over the agent. ---
	vm.agent()
		.fs_write("/tmp/hijack.c", 0o644, HIJACK.as_bytes())
		.await
		.unwrap();
	assert_eq!(sh(&vm, "cc -o /tmp/hijack /tmp/hijack.c").await.0, 0, "the image has no compiler");
	let (code, tried) = sh(&vm, &format!("sudo -u {user} /tmp/hijack")).await;
	eprintln!("agent port from inside the guest: {tried}");
	assert_eq!(code, 0, "the agent answered a process of its own guest");
	assert_eq!(sh(&vm, "true").await.0, 0, "the attempts cut off the host's channel");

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

	// --- The running sandbox as a template: its disk, never its memory. ---
	assert_eq!(sh(&vm, "echo captured > /Users/Shared/captured").await.0, 0);
	let captured = Instant::now();
	let snapshot = client
		.snapshot_sandbox(&id, &SnapshotSandbox {
			build_id:    uuid::Uuid::new_v4().to_string(),
			template_id: "tplmac".into(),
			memory:      true,
		})
		.await
		.expect("snapshot as a template");
	eprintln!("snapshot as a template: {:?}", captured.elapsed());
	assert_eq!((snapshot.guest_os, snapshot.has_snapshot), (GuestOs::Macos, false));
	assert_eq!(sh(&vm, "true").await.0, 0, "the sandbox stopped after its snapshot");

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
	let (_, sleeper) = sh(&vm, "sleep 86400 </dev/null >/dev/null 2>&1 & echo $!").await;
	assert_eq!(sh(&vm, &format!("kill -0 {sleeper}")).await.0, 0, "no process to keep");
	let paused = Instant::now();
	match client
		.pause_sandbox(&id, &PauseSandbox { memory: true, handover: false })
		.await
	{
		Ok(info) => {
			eprintln!("pause (save + VMM exit): {:?}", paused.elapsed());
			assert_eq!(info.state, SandboxState::Paused);
			let resumed = Instant::now();
			match client.resume_sandbox(&id, &resume(false)).await {
				Ok(_) => {
					eprintln!("resume (clone + restore + envd /init): {:?}", resumed.elapsed());
					let vm = manager.live_vm(&id).unwrap();
					let kept = sh(&vm, &format!("kill -0 {sleeper}")).await.0;
					assert_eq!(kept, 0, "memory was not restored");
					assert!(reaches(&vm, "https://api.github.com").await, "no network after resume");
				},
				// A locked screen may still let macOS save a guest.
				Err(error) => {
					assert_eq!(error.code(), MACOS_SCREEN_LOCKED, "resume failed: {error}");
					eprintln!("SKIPPED the memory resume: this Mac's screen is locked");
					client
						.resume_sandbox(&id, &resume(true))
						.await
						.expect("the refused resume must keep the paused files");
				},
			}
		},
		Err(error) => {
			assert!(error.to_string().contains("macos_permission_denied"), "pause failed: {error}");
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

	// --- The CI job gate stops a refused job by halting its guest. ---
	client
		.create_sandbox(&second)
		.await
		.expect("the freed slot takes the next guest");
	let vm = manager.live_vm(&second.sandbox_id).unwrap();
	client
		.start_process(&second.sandbox_id, &StartProcess {
			cmd:  "/bin/sh".into(),
			args: vec!["-c".into(), "sudo -n /sbin/halt -q".into()],
			envs: BTreeMap::new(),
			cwd:  None,
			user: None,
		})
		.await
		.expect("halt as the default user");
	let halted = Instant::now();
	tokio::time::timeout(Duration::from_secs(60), vm.wait())
		.await
		.expect("a halted guest must end its VM");
	eprintln!("halt to VM exit: {:?}", halted.elapsed());
	drop(data);
	let _ = std::fs::remove_dir_all(&run_dir);
}
