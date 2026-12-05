//! Operator network hook (`--net-hook`, ARCHITECTURE.md §8.4).
//!
//! A command the node runs when a sandbox's TAP attachment starts and ends,
//! so the host can set up per-sandbox networking of its own (routing through
//! a chosen gateway, accounting, firewalling) keyed by the TAP.
//!
//! - `attach` runs once the TAP is ready and before the sandbox's VMM starts
//!   (create, fork, resume), so it completes before the guest sends its first
//!   packet. A failing attach fails the start; the detach hook then runs for
//!   the same attachment, and the TAP goes back unused.
//! - `detach` runs once the VMM has stopped (pause, kill, poweroff, a failed
//!   start) and before the TAP is reused or deleted. A failing detach is only
//!   logged.
//!
//! The command gets no arguments, a cleared environment with only `PATH`
//! and the `VMON_HOOK_*` variables ([`NetHook`]), and the event as one JSON
//! object on stdin ([`Input`]); its stdout and stderr are the node's. It
//! succeeds by exiting 0 within [`TIMEOUT`].

use std::{collections::BTreeMap, net::Ipv4Addr, path::PathBuf, process::Stdio, time::Duration};

use anyhow::{Context as _, anyhow, ensure};
use serde::Serialize;
use tokio::io::AsyncWriteExt as _;

use super::TapLease;

/// How long one hook run may take before it is killed and counted as failed.
pub const TIMEOUT: Duration = Duration::from_secs(30);

/// Which end of an attachment the hook runs for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Event {
	Attach,
	Detach,
}

impl Event {
	const fn as_str(self) -> &'static str {
		match self {
			Self::Attach => "attach",
			Self::Detach => "detach",
		}
	}
}

/// The sandbox a TAP attachment belongs to.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HookSandbox {
	pub sandbox_id:  String,
	pub team_id:     String,
	pub template_id: String,
	/// The sandbox's E2B metadata.
	pub metadata:    BTreeMap<String, String>,
}

/// A TAP attachment the attach hook ran for; its detach gets the same.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attachment {
	pub sandbox: HookSandbox,
	pub tap:     TapLease,
}

/// The JSON object on the hook's stdin.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Input<'a> {
	event:    Event,
	#[serde(flatten)]
	sandbox:  &'a HookSandbox,
	tap:      &'a str,
	mac:      &'a str,
	host_ip:  Ipv4Addr,
	guest_ip: Ipv4Addr,
	prefix:   u8,
}

/// The configured hook command.
///
/// Environment: `PATH` (the node's), `VMON_HOOK_EVENT` (`attach` or
/// `detach`), `VMON_HOOK_SANDBOX_ID`, `VMON_HOOK_TAP`, `VMON_HOOK_HOST_IP`,
/// `VMON_HOOK_GUEST_IP`.
#[derive(Clone, Debug)]
pub struct NetHook {
	command: PathBuf,
	timeout: Duration,
}

impl NetHook {
	pub const fn new(command: PathBuf) -> Self {
		Self { command, timeout: TIMEOUT }
	}

	/// Runs the hook's `attach`; an error means the sandbox must not start.
	pub async fn attach(&self, attachment: &Attachment) -> anyhow::Result<()> {
		self.run(Event::Attach, attachment).await
	}

	/// Runs the hook's `detach`, logging a failure.
	pub async fn detach(&self, attachment: &Attachment) {
		if let Err(error) = self.run(Event::Detach, attachment).await {
			tracing::warn!(
				sandbox = %attachment.sandbox.sandbox_id,
				tap = %attachment.tap.tap,
				error = format!("{error:#}"),
				"network hook detach failed"
			);
		}
	}

	async fn run(&self, event: Event, attachment: &Attachment) -> anyhow::Result<()> {
		let (sandbox, tap) = (&attachment.sandbox, &attachment.tap);
		let what = || {
			format!(
				"network hook {} {} of sandbox {} on {}",
				self.command.display(),
				event.as_str(),
				sandbox.sandbox_id,
				tap.tap
			)
		};
		let input = serde_json::to_vec(&Input {
			event,
			sandbox,
			tap: &tap.tap,
			mac: &tap.mac,
			host_ip: tap.host_ip,
			guest_ip: tap.guest_ip,
			prefix: tap.prefix,
		})?;
		let mut child = tokio::process::Command::new(&self.command)
			.env_clear()
			.envs(std::env::var_os("PATH").map(|path| ("PATH", path)))
			.env("VMON_HOOK_EVENT", event.as_str())
			.env("VMON_HOOK_SANDBOX_ID", &sandbox.sandbox_id)
			.env("VMON_HOOK_TAP", &tap.tap)
			.env("VMON_HOOK_HOST_IP", tap.host_ip.to_string())
			.env("VMON_HOOK_GUEST_IP", tap.guest_ip.to_string())
			.stdin(Stdio::piped())
			.kill_on_drop(true)
			.spawn()
			.with_context(|| format!("starting {}", what()))?;
		let mut stdin = child.stdin.take().context("hook stdin")?;
		let finished = async {
			// A hook that ignores its input may exit before reading it.
			let _ = stdin.write_all(&input).await;
			drop(stdin);
			child.wait().await
		};
		let status = tokio::time::timeout(self.timeout, finished)
			.await
			.map_err(|_| anyhow!("{} timed out after {:?}", what(), self.timeout))?
			.with_context(|| format!("waiting for {}", what()))?;
		ensure!(status.success(), "{} failed: {status}", what());
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use std::os::unix::fs::PermissionsExt as _;

	use super::*;

	fn attachment() -> Attachment {
		Attachment {
			sandbox: HookSandbox {
				sandbox_id:  "ihooktest0000000001".into(),
				team_id:     "team-1".into(),
				template_id: "base".into(),
				metadata:    BTreeMap::from([("owner".into(), "ci".into())]),
			},
			tap:     TapLease {
				index:    3,
				tap:      "vmon3".into(),
				network:  Ipv4Addr::new(172, 20, 0, 12),
				host_ip:  Ipv4Addr::new(172, 20, 0, 13),
				guest_ip: Ipv4Addr::new(172, 20, 0, 14),
				prefix:   30,
				mac:      "02:76:6d:00:00:04".into(),
			},
		}
	}

	/// Writes an executable `sh` script running `body` into `dir`.
	fn script(dir: &std::path::Path, body: &str) -> PathBuf {
		let path = dir.join("hook");
		std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
		std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
		path
	}

	#[tokio::test]
	async fn hook_gets_the_attachment_as_json_and_environment() {
		let dir = tempfile::tempdir().unwrap();
		let out = dir.path().display().to_string();
		let hook = NetHook::new(script(
			dir.path(),
			&format!("cat > {out}/$VMON_HOOK_EVENT.json\nenv > {out}/$VMON_HOOK_EVENT.env"),
		));
		hook.attach(&attachment()).await.expect("attach");
		hook.detach(&attachment()).await;
		for event in ["attach", "detach"] {
			let json: serde_json::Value = serde_json::from_slice(
				&std::fs::read(dir.path().join(format!("{event}.json"))).unwrap(),
			)
			.unwrap();
			assert_eq!(
				json,
				serde_json::json!({
					"event": event,
					"sandboxId": "ihooktest0000000001",
					"teamId": "team-1",
					"templateId": "base",
					"metadata": {"owner": "ci"},
					"tap": "vmon3",
					"mac": "02:76:6d:00:00:04",
					"hostIp": "172.20.0.13",
					"guestIp": "172.20.0.14",
					"prefix": 30,
				})
			);
			let env = std::fs::read_to_string(dir.path().join(format!("{event}.env"))).unwrap();
			for line in [
				format!("VMON_HOOK_EVENT={event}"),
				"VMON_HOOK_SANDBOX_ID=ihooktest0000000001".to_owned(),
				"VMON_HOOK_TAP=vmon3".to_owned(),
				"VMON_HOOK_HOST_IP=172.20.0.13".to_owned(),
				"VMON_HOOK_GUEST_IP=172.20.0.14".to_owned(),
			] {
				assert!(env.lines().any(|l| l == line), "{line} missing:\n{env}");
			}
			// Only PATH comes from the node's environment (cargo sets CARGO_*
			// for the test process).
			assert!(!env.lines().any(|l| l.starts_with("CARGO")), "{env}");
		}
	}

	#[tokio::test]
	async fn failing_hooks_fail_attach_only() {
		let dir = tempfile::tempdir().unwrap();
		let hook = NetHook::new(script(dir.path(), "exit 3"));
		let error = format!("{:#}", hook.attach(&attachment()).await.unwrap_err());
		assert!(error.contains("attach of sandbox ihooktest0000000001 on vmon3 failed"), "{error}");
		assert!(error.contains('3'), "{error}");
		// Logged, never an error.
		hook.detach(&attachment()).await;

		let missing = NetHook::new(dir.path().join("missing"));
		let error = format!("{:#}", missing.attach(&attachment()).await.unwrap_err());
		assert!(error.contains("starting network hook"), "{error}");
	}

	#[tokio::test]
	async fn a_hook_past_its_timeout_is_killed_and_fails() {
		let dir = tempfile::tempdir().unwrap();
		let mut hook = NetHook::new(script(dir.path(), "exec sleep 30"));
		hook.timeout = Duration::from_millis(200);
		let started = std::time::Instant::now();
		let error = format!("{:#}", hook.attach(&attachment()).await.unwrap_err());
		assert!(error.contains("timed out"), "{error}");
		assert!(started.elapsed() < Duration::from_secs(10));
	}

	/// A guest's first frame into a TAP, as its VMM would write it: an
	/// Ethernet broadcast carrying one IPv4/UDP packet from `src` to
	/// 192.0.2.1:9.
	#[cfg(target_os = "linux")]
	fn first_frame(src: Ipv4Addr) -> Vec<u8> {
		let mut ip = vec![0x45, 0, 0, 28, 0, 0, 0, 0, 64, 17, 0, 0];
		ip.extend(src.octets());
		ip.extend([192, 0, 2, 1]);
		let sum = ip
			.chunks(2)
			.map(|word| u32::from(u16::from_be_bytes([word[0], word[1]])))
			.sum::<u32>();
		let sum = (sum & 0xffff) + (sum >> 16);
		let checksum = !u16::try_from((sum & 0xffff) + (sum >> 16)).unwrap_or(u16::MAX);
		ip[10..12].copy_from_slice(&checksum.to_be_bytes());
		let mut frame = vec![0xff; 6];
		frame.extend([0x02, 0x76, 0x6d, 0xff, 0xff, 0x01, 0x08, 0x00]);
		frame.extend(ip);
		frame.extend([0x04, 0xd2, 0x00, 0x09, 0x00, 0x08, 0x00, 0x00]);
		frame
	}

	/// Opens `tap` as a VMM does (`TUNSETIFF`, no packet info).
	#[cfg(target_os = "linux")]
	fn open_tap(tap: &str) -> std::fs::File {
		use std::os::fd::AsRawFd as _;
		const TUNSETIFF: libc::Ioctl = 0x4004_54ca;
		let file = std::fs::OpenOptions::new()
			.read(true)
			.write(true)
			.open("/dev/net/tun")
			.expect("/dev/net/tun");
		// struct ifreq: the name, then the flags.
		let mut ifreq = [0u8; 40];
		ifreq[..tap.len()].copy_from_slice(tap.as_bytes());
		let flags = i16::try_from(libc::IFF_TAP | libc::IFF_NO_PI).unwrap();
		ifreq[16..18].copy_from_slice(&flags.to_ne_bytes());
		// SAFETY: TUNSETIFF reads and writes a 40-byte `struct ifreq` we own.
		let ret = unsafe { libc::ioctl(file.as_raw_fd(), TUNSETIFF, ifreq.as_mut_ptr()) };
		assert_eq!(ret, 0, "TUNSETIFF {tap}: {}", std::io::Error::last_os_error());
		file
	}

	/// Privileged end-to-end check (run as root on Linux with
	/// `VMON_EGRESS_NETNS_TEST=1`): on a real TAP, the attach hook completes
	/// before the guest's first frame, so what it installs (here a counting
	/// rule in mangle `PREROUTING`) sees that frame; detach undoes it.
	#[cfg(target_os = "linux")]
	#[tokio::test]
	async fn attach_runs_before_the_first_guest_packet() {
		use std::io::Write as _;
		/// Removes the test's TAP and rules even when an assertion fails.
		struct Cleanup;
		impl Drop for Cleanup {
			fn drop(&mut self) {
				let _ = std::process::Command::new("sh")
					.arg("-c")
					.arg(
						"while iptables -w -t mangle -D PREROUTING -i vmonhtap0 -m comment --comment \
						 vmon-hook-test -j ACCEPT 2>/dev/null; do :; done; ip link del vmonhtap0",
					)
					.output();
			}
		}
		if std::env::var_os("VMON_EGRESS_NETNS_TEST").is_none() {
			return;
		}
		let tap = "vmonhtap0";
		let sh = |cmd: &str| {
			let out = std::process::Command::new("sh")
				.arg("-c")
				.arg(cmd)
				.output()
				.expect("sh");
			assert!(out.status.success(), "{cmd}: {}", String::from_utf8_lossy(&out.stderr));
			String::from_utf8_lossy(&out.stdout).into_owned()
		};
		let counted = || {
			sh("iptables -w -t mangle -L PREROUTING -v -x -n")
				.lines()
				.find(|line| line.contains("vmon-hook-test"))
				.and_then(|line| line.split_whitespace().next()?.parse::<u64>().ok())
		};
		drop(Cleanup);
		let _cleanup = Cleanup;
		sh(&format!(
			"ip tuntap add dev {tap} mode tap && echo 1 > /proc/sys/net/ipv6/conf/{tap}/disable_ipv6 \
			 && ip addr add 172.31.254.1/30 dev {tap} && ip link set {tap} up"
		));
		let dir = tempfile::tempdir().unwrap();
		let out = dir.path().display().to_string();
		let hook = NetHook::new(script(
			dir.path(),
			&format!(
				r#"set -eu
cat > {out}/$VMON_HOOK_EVENT.json
rule="PREROUTING -i $VMON_HOOK_TAP -m comment --comment vmon-hook-test -j ACCEPT"
case $VMON_HOOK_EVENT in
attach) cat /sys/class/net/$VMON_HOOK_TAP/statistics/rx_packets > {out}/rx-at-attach
	iptables -w -t mangle -I $rule ;;
detach) iptables -w -t mangle -D $rule ;;
esac"#
			),
		));
		let mut attached = attachment();
		attached.tap.tap = tap.into();
		attached.tap.host_ip = Ipv4Addr::new(172, 31, 254, 1);
		attached.tap.guest_ip = Ipv4Addr::new(172, 31, 254, 2);
		hook.attach(&attached).await.expect("attach");
		assert_eq!(
			std::fs::read_to_string(dir.path().join("rx-at-attach"))
				.unwrap()
				.trim(),
			"0",
			"the guest sent nothing before the hook ran"
		);
		assert_eq!(counted(), Some(0));
		// The VMM starts and the guest sends its first packet.
		let mut vmm = open_tap(tap);
		vmm.write_all(&first_frame(attached.tap.guest_ip))
			.expect("guest frame");
		let mut seen = None;
		for _ in 0..50 {
			seen = counted();
			if seen == Some(1) {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
		assert_eq!(seen, Some(1), "the hook's rule saw the guest's first packet");
		// The VMM stops, then the detach hook runs.
		drop(vmm);
		hook.detach(&attached).await;
		assert_eq!(counted(), None, "detach removed the rule");
		let json: serde_json::Value =
			serde_json::from_slice(&std::fs::read(dir.path().join("detach.json")).unwrap()).unwrap();
		assert_eq!(json["tap"], tap);
		assert_eq!(json["metadata"]["owner"], "ci");
	}
}
