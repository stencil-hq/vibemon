//! `POST /init`: authorize (current token, first-time setup, or a
//! loopback root peer = the node's GC4 tunnel, our stand-in for MMDS; an agent
//! that is not set up takes the tunnel only), step
//! the clock, thaw a pre-pause freeze, and apply env vars, token, default
//! user/workdir, sandbox identity, CA bundle, volume mounts, and CPU target
//! (newest timestamp wins).

use std::{collections::BTreeMap, io, net::SocketAddr, path::Path, sync::Arc, time::Instant};

use http::{HeaderMap, HeaderValue, StatusCode};
use serde::Deserialize;

use super::{
	ENVD_VERSION, auth,
	http::{Resp, no_content, text_error},
	state::{EnvdState, write_run_file},
	time,
};

#[cfg_attr(target_os = "linux", path = "init/linux.rs")]
#[cfg_attr(target_os = "macos", path = "init/macos.rs")]
mod os;

/// What a volume is mounted from.
pub enum VolumeSource<'a> {
	/// virtio-fs tag (vmon).
	VirtioFs(&'a str),
	/// `host:/export`, `NFSv3` over TCP (upstream E2B).
	Nfs(&'a str),
}

/// A volume to mount before workloads run. `tag` = `virtio-fs` (vmon);
/// `nfs_target` = `host:/export` `NFSv3` over TCP (upstream E2B).
#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
pub struct VolumeMount {
	#[serde(default)]
	pub tag:        Option<String>,
	#[serde(default)]
	pub nfs_target: Option<String>,
	pub path:       String,
}

/// `/init` request body (upstream fields plus `sandboxId`/`templateId`).
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitRequest {
	pub volume_mounts:   Option<Vec<VolumeMount>>,
	#[serde(rename = "hyperloopIP")]
	pub hyperloop_ip:    Option<String>,
	pub env_vars:        Option<BTreeMap<String, String>>,
	pub access_token:    Option<String>,
	pub timestamp:       Option<String>,
	pub default_user:    Option<String>,
	pub default_workdir: Option<String>,
	pub ca_bundle:       Option<String>,
	pub cpu_count:       Option<u32>,
	pub thaw:            Option<String>,
	pub sandbox_id:      Option<String>,
	pub template_id:     Option<String>,
}

/// Who may call `/init`. Only the host sets an agent up.
pub fn authorized(
	set_up: bool,
	current: Option<&str>,
	headers: &HeaderMap,
	local_root_peer: bool,
) -> bool {
	if !set_up {
		return local_root_peer;
	}
	match current {
		None => true,
		Some(token) => local_root_peer || auth::token_ok(headers, Some(token)),
	}
}

/// Handle `/init` with a fully read body.
pub async fn handle(
	state: &Arc<EnvdState>,
	headers: &HeaderMap,
	body: &[u8],
	peer: SocketAddr,
	local: SocketAddr,
) -> Resp {
	let received = Instant::now();
	let req: InitRequest = if body.iter().all(u8::is_ascii_whitespace) {
		InitRequest::default()
	} else {
		match serde_json::from_slice(body) {
			Ok(r) => r,
			Err(e) => return text_error(StatusCode::BAD_REQUEST, format!("invalid init body: {e}")),
		}
	};
	let skip_thaw = req.thaw.as_deref() == Some("skip");
	let _init = state.init_lock.lock().await;

	let (set_up, current) = {
		let d = state.defaults.read();
		(d.set_up, d.access_token.clone())
	};
	let local_root = (!set_up || current.is_some()) && auth::peer_is_local_root(peer, local);
	if !authorized(set_up, current.as_deref(), headers, local_root) {
		let mut resp = text_error(StatusCode::UNAUTHORIZED, "access token validation failed");
		if skip_thaw {
			resp
				.headers_mut()
				.insert("x-envd-thaw", HeaderValue::from_static("skip"));
		}
		return resp;
	}

	if !skip_thaw {
		let _freeze = state.freeze_lock.lock().await;
		if let Err(e) = state.cgroups.thaw() {
			crate::logging::emit(
				crate::logging::Level::Warn,
				"envd: init thaw failed",
				serde_json::json!({"error": e}),
			);
		}
	}

	let host_ns = match req.timestamp.as_deref() {
		Some(ts) => match time::parse_rfc3339(ts) {
			Some(ns) => Some(ns),
			None => return text_error(StatusCode::BAD_REQUEST, format!("invalid timestamp: {ts}")),
		},
		None => None,
	};
	let correction = received.elapsed();
	let stale = host_ns.is_some_and(|ns| {
		state
			.defaults
			.read()
			.last_init_ns
			.is_some_and(|last| ns <= last)
	});
	if !stale {
		if let Some(ns) = host_ns {
			let corrected = ns + i128::try_from(correction.as_nanos()).unwrap_or(0);
			if time::needs_step(time::now_ns(), corrected)
				&& let Err(e) = time::set_realtime(corrected)
			{
				crate::logging::emit(
					crate::logging::Level::Warn,
					"envd: clock step failed",
					serde_json::json!({"error": e.to_string()}),
				);
			}
		}
		if let Err(e) = apply(state, req, host_ns).await {
			return text_error(StatusCode::BAD_REQUEST, e);
		}
	}

	let mut resp = no_content();
	let h = resp.headers_mut();
	h.insert("x-envd-version", HeaderValue::from_static(ENVD_VERSION));
	h.insert(http::header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
	let defaults = {
		let d = state.defaults.read();
		serde_json::json!({ "user": d.user, "workdir": d.workdir, "fallback": d.user == "root" && d.workdir.is_none() })
	};
	if let Ok(v) = HeaderValue::from_str(&defaults.to_string()) {
		h.insert("x-envd-defaults", v);
	}
	// SAFETY: sysconf is always safe.
	let online = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
	h.insert("x-envd-cpus", HeaderValue::from(online));
	if let Some(total) = super::metrics::mem_total() {
		h.insert("x-envd-memory", HeaderValue::from(total));
	}
	if host_ns.is_some() {
		h.insert(
			"x-envd-init-clock-correction",
			HeaderValue::from(u64::try_from(correction.as_millis()).unwrap_or(u64::MAX)),
		);
	}
	if skip_thaw {
		h.insert("x-envd-thaw", HeaderValue::from_static("skip"));
	}
	resp
}

async fn apply(
	state: &Arc<EnvdState>,
	req: InitRequest,
	host_ns: Option<i128>,
) -> Result<(), String> {
	if let Some(mounts) = &req.volume_mounts {
		let mounts: Vec<(Option<String>, Option<String>, String)> = mounts
			.iter()
			.map(|m| (m.tag.clone(), m.nfs_target.clone(), m.path.clone()))
			.collect();
		tokio::task::spawn_blocking(move || {
			for (tag, nfs, path) in mounts {
				mount_volume(tag.as_deref(), nfs.as_deref(), &path)?;
			}
			Ok::<(), String>(())
		})
		.await
		.map_err(|e| e.to_string())??;
	}
	if let Some(bundle) = req.ca_bundle.filter(|b| !b.trim().is_empty()) {
		// Files alone are written here and now: the blocking pool can be full of
		// opens that never return, and `/init` must answer for all that.
		let installed = if os::TRUST_STORE_IS_SLOW {
			tokio::task::spawn_blocking(move || install_ca(&bundle))
				.await
				.map_err(|e| e.to_string())?
		} else {
			install_ca(&bundle)
		};
		installed.map_err(|e| format!("install CA bundle: {e}"))?;
	}
	if let Some(ip) = req.hyperloop_ip.as_deref().filter(|ip| !ip.is_empty()) {
		let _ = set_events_host(ip);
	}
	let sandbox_id = req.sandbox_id.filter(|s| !s.is_empty());
	let template_id = req.template_id.filter(|s| !s.is_empty());
	let mut d = state.defaults.write();
	if let Some(env) = req.env_vars {
		d.init_env = env;
	}
	d.access_token = req.access_token.filter(|t| !t.is_empty());
	d.set_up = true;
	if let Some(user) = req.default_user.filter(|u| !u.is_empty()) {
		d.user = user;
	}
	if let Some(workdir) = req.default_workdir.filter(|w| !w.is_empty()) {
		d.workdir = Some(workdir);
	}
	if sandbox_id.is_some() {
		d.sandbox_id.clone_from(&sandbox_id);
	}
	if template_id.is_some() {
		d.template_id.clone_from(&template_id);
	}
	if let Some(ip) = req.hyperloop_ip.filter(|ip| !ip.is_empty()) {
		d.events_address = Some(format!("http://{ip}"));
	}
	if host_ns.is_some() {
		d.last_init_ns = host_ns;
	}
	drop(d);
	// Without the lock, which every request takes: the guest can make these
	// writes block (a FIFO at the path).
	if let Some(id) = &sandbox_id {
		write_run_file(".E2B_SANDBOX_ID", id);
	}
	if let Some(id) = &template_id {
		write_run_file(".E2B_TEMPLATE_ID", id);
	}
	if let Some(target) = req.cpu_count.filter(|&n| n > 0) {
		*state.cpu_target.lock() = (target, 0);
		let st = state.clone();
		tokio::task::spawn_blocking(move || {
			let attempts = os::hotplug_cpus(target);
			let mut t = st.cpu_target.lock();
			if t.0 == target {
				t.1 = attempts;
			}
		});
	}
	Ok(())
}

/// Trust `bundle`: add it to the system's trust store where that is not a file
/// (the macOS keychain), then append it to every existing trust-store file
/// (creating the first when none exists); idempotent.
fn install_ca(bundle: &str) -> io::Result<()> {
	let mut pem = bundle.trim().to_owned();
	pem.push('\n');
	let existing: Vec<&str> = os::CA_BUNDLES
		.iter()
		.copied()
		.filter(|p| Path::new(p).exists())
		.collect();
	let targets = if existing.is_empty() {
		vec![os::CA_BUNDLES[0]]
	} else {
		existing
	};
	let mut trusted = false;
	for target in targets {
		let path = Path::new(target);
		let current = std::fs::read_to_string(path).unwrap_or_default();
		if current.contains(pem.trim()) {
			continue;
		}
		// The files record a bundle only once the store took it.
		if !trusted {
			os::trust_ca(&pem)?;
			trusted = true;
		}
		if let Some(parent) = path.parent() {
			std::fs::create_dir_all(parent)?;
		}
		let mut next = current;
		if !next.is_empty() && !next.ends_with('\n') {
			next.push('\n');
		}
		next.push_str(&pem);
		// Resolve symlinked bundles (e.g. /etc/ssl/cert.pem → certs/...).
		let real = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_owned());
		std::fs::write(real, next)?;
	}
	Ok(())
}

/// Point `events.e2b.local` at `ip` in `/etc/hosts`.
fn set_events_host(ip: &str) -> io::Result<()> {
	let hosts = std::fs::read_to_string("/etc/hosts").unwrap_or_default();
	let mut out = String::with_capacity(hosts.len() + 64);
	for line in hosts.lines().filter(|l| {
		!l.split_whitespace()
			.skip(1)
			.any(|h| h == "events.e2b.local")
	}) {
		out.push_str(line);
		out.push('\n');
	}
	out.push_str(ip);
	out.push_str(" events.e2b.local\n");
	std::fs::write("/etc/hosts", out)
}

fn mount_volume(tag: Option<&str>, nfs_target: Option<&str>, path: &str) -> Result<(), String> {
	if !path.starts_with('/') {
		return Err(format!("volume mount path must be absolute: {path}"));
	}
	if os::is_mounted(path) {
		return Ok(());
	}
	std::fs::create_dir_all(path).map_err(|e| format!("create {path}: {e}"))?;
	let source = match (tag, nfs_target) {
		(Some(tag), _) => VolumeSource::VirtioFs(tag),
		(None, Some(target)) => VolumeSource::Nfs(target),
		(None, None) => {
			return Err(format!("volume mount for {path} has neither tag nor nfs_target"));
		},
	};
	os::mount(source, path)
}

#[cfg(test)]
mod tests {
	use http::Method;

	use super::{
		super::server::{EnvdConfig, build_state},
		*,
	};

	#[test]
	fn init_authorization_rules() {
		let mut h = HeaderMap::new();
		// First-time setup: anyone.
		assert!(authorized(true, None, &h, false));
		// Token set: need the same token...
		assert!(!authorized(true, Some("old"), &h, false));
		h.insert("x-access-token", "new".parse().unwrap());
		assert!(!authorized(true, Some("old"), &h, false));
		h.insert("x-access-token", "old".parse().unwrap());
		assert!(authorized(true, Some("old"), &h, false));
		// ...or the node's tunnel (loopback root peer) rotating it.
		assert!(authorized(true, Some("old"), &HeaderMap::new(), true));
	}

	#[tokio::test]
	async fn an_agent_that_is_not_set_up_waits_for_the_hosts_init() {
		let state = build_state(&EnvdConfig { set_up: false, ..EnvdConfig::default() });
		let mut token = HeaderMap::new();
		token.insert("x-access-token", "guess".parse().unwrap());
		let admits = |method: Method, path: &str, headers: &HeaderMap| {
			let d = state.defaults.read();
			auth::admits(&method, path, headers, d.set_up, d.access_token.as_deref())
		};
		for headers in [&HeaderMap::new(), &token] {
			assert!(!admits(Method::POST, "/process.Process/Start", headers));
			assert!(!admits(Method::GET, "/envs", headers));
			// Exempt from the token, and so open to signed URLs, once set up.
			assert!(!admits(Method::GET, "/files", headers));
			assert!(!admits(Method::POST, "/files", headers));
			assert!(admits(Method::GET, "/health", headers));
			assert!(admits(Method::POST, "/init", headers));
			// Not the host's tunnel: a peer on another address.
			let resp = handle(
				&state,
				headers,
				b"",
				"10.0.0.2:40000".parse().unwrap(),
				"127.0.0.1:49983".parse().unwrap(),
			)
			.await;
			assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
		}
		assert!(authorized(false, None, &HeaderMap::new(), true));
		assert!(!state.defaults.read().set_up);

		// The host's `/init` of a sandbox without a token.
		apply(&state, InitRequest::default(), None).await.unwrap();
		assert!(admits(Method::POST, "/process.Process/Start", &HeaderMap::new()));
		assert!(admits(Method::GET, "/files", &HeaderMap::new()));
	}

	#[test]
	fn body_parses_upstream_and_extension_fields() {
		let req: InitRequest = serde_json::from_str(
			r#"{"envVars":{"A":"1"},"accessToken":"t","timestamp":"2024-01-01T00:00:00Z",
			"defaultUser":"user","hyperloopIP":"192.0.2.1","lifecycleID":"l","cpuCount":2,
			"volumeMounts":[{"nfs_target":"192.0.2.1:/v","path":"/mnt/v"},{"tag":"vol1","path":"/data"}],
			"sandboxId":"sbx","templateId":"tpl","unknown":true}"#,
		)
		.unwrap();
		assert_eq!(req.env_vars.unwrap()["A"], "1");
		assert_eq!(req.hyperloop_ip.as_deref(), Some("192.0.2.1"));
		let mounts = req.volume_mounts.unwrap();
		assert_eq!(mounts[0].nfs_target.as_deref(), Some("192.0.2.1:/v"));
		assert_eq!(mounts[1].tag.as_deref(), Some("vol1"));
		assert_eq!(req.sandbox_id.as_deref(), Some("sbx"));
	}
}
