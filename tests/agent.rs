mod common;

use std::{
	thread,
	time::{Duration, Instant},
};

use common::agent::AgentClient;
use serde_json::Value;

/// `--console-agent` + `--agent-sock`: host connects to the agent socket,
/// speaks the GC4 frame protocol, and runs a command in the guest.
#[test]
fn agent_handshake_and_exec_roundtrip() {
	if !common::require_hv() {
		return;
	}

	let dir = common::test_dir("agent-roundtrip");
	let agent_sock = dir.join("agent.sock");
	let api_sock = dir.join("control.sock");
	let mut args = common::base_args("agent");
	args.push("--console-agent".into());
	args.push("--agent-sock".into());
	args.push(agent_sock.display().to_string());
	args.push("--api-sock".into());
	args.push(api_sock.display().to_string());

	let refs = common::as_refs(&args);
	let mut vm = common::spawn_vmm(&refs);
	let booted = vm.wait_for("AGENT_", Duration::from_mins(1));
	if booted.contains("AGENT_MISSING") {
		eprintln!(
			"SKIP agent_handshake_and_exec_roundtrip: guest agent not embedded in initramfs (build \
			 with `just agent-musl`, then re-run `just fetch-assets`)"
		);
		return;
	}

	let mut client = AgentClient::connect(&agent_sock, Duration::from_secs(10));
	let resp = client.ping(Duration::from_secs(30));
	assert_eq!(resp.get("ok"), Some(&Value::Bool(true)), "agent ping failed: {resp}");

	let (code, stdout) = client.exec(&["/bin/echo", "smoke"], Duration::from_secs(30));
	assert_eq!(code, 0, "guest echo exit code");
	assert_eq!(String::from_utf8_lossy(&stdout).trim(), "smoke");

	let mut control = common::ControlClient::connect(&api_sock, Duration::from_secs(10));
	assert_eq!(control.command("quit"), "OK");
	let (status, output) = vm.wait(Duration::from_secs(30));
	assert!(status.success(), "vmon exited with {status}; output:\n{output}");
	common::assert_no_panic(&output);
}

/// `--agent-exec`: the boot-time entrypoint hand-off reaches the guest agent
/// once it announces readiness, and its output lands on the guest console.
#[test]
fn agent_exec_runs_command_at_boot() {
	if !common::require_hv() {
		return;
	}

	let dir = common::test_dir("agent-boot-exec");
	let agent_sock = dir.join("agent.sock");
	let api_sock = dir.join("control.sock");
	let mut args = common::base_args("agent");
	args.push("--console-agent".into());
	args.push("--agent-sock".into());
	args.push(agent_sock.display().to_string());
	args.push("--api-sock".into());
	args.push(api_sock.display().to_string());
	args.push("--agent-exec".into());
	args.push("echo AGENT_EXEC_OK".into());

	let refs = common::as_refs(&args);
	let mut vm = common::spawn_vmm(&refs);
	let booted = vm.wait_for("AGENT_", Duration::from_mins(1));
	if booted.contains("AGENT_MISSING") {
		eprintln!(
			"SKIP agent_exec_runs_command_at_boot: guest agent not embedded in initramfs (build with \
			 `just agent-musl`, then re-run `just fetch-assets`)"
		);
		return;
	}

	vm.wait_for("AGENT_EXEC_OK", Duration::from_mins(1));

	let mut control = common::ControlClient::connect(&api_sock, Duration::from_secs(10));
	assert_eq!(control.command("quit"), "OK");
	let (status, output) = vm.wait(Duration::from_secs(30));
	assert!(status.success(), "vmon exited with {status}; output:\n{output}");
	common::assert_no_panic(&output);
}

/// The agent swaps to a zram device as large as guest RAM, so a process
/// touching more memory than the VM has completes instead of being OOM-killed.
#[test]
fn agent_swaps_past_guest_ram() {
	if !common::require_hv() {
		return;
	}

	let dir = common::test_dir("agent-swap");
	let agent_sock = dir.join("agent.sock");
	let api_sock = dir.join("control.sock");
	let mut args = common::base_args("agent");
	args.push("--console-agent".into());
	args.push("--agent-sock".into());
	args.push(agent_sock.display().to_string());
	args.push("--api-sock".into());
	args.push(api_sock.display().to_string());

	let refs = common::as_refs(&args);
	let mut vm = common::spawn_vmm(&refs);
	let booted = vm.wait_for("AGENT_", Duration::from_mins(1));
	if booted.contains("AGENT_MISSING") {
		eprintln!(
			"SKIP agent_swaps_past_guest_ram: guest agent not embedded in initramfs (build with \
			 `just agent-musl`, then re-run `just fetch-assets`)"
		);
		return;
	}

	let mut client = AgentClient::connect(&agent_sock, Duration::from_secs(10));
	client.ping(Duration::from_secs(30));
	// The agent enables swap off its startup path.
	let deadline = Instant::now() + Duration::from_secs(10);
	let swaps = loop {
		let (_, swaps) = client.exec(&["/bin/cat", "/proc/swaps"], Duration::from_secs(30));
		let swaps = String::from_utf8_lossy(&swaps).into_owned();
		if swaps.contains("/dev/zram") || Instant::now() >= deadline {
			break swaps;
		}
		thread::sleep(Duration::from_millis(100));
	};
	assert!(swaps.contains("/dev/zram"), "no zram swap:\n{swaps}");

	// One buffer larger than the VM's 256 MiB (the guest sees ~200 MiB of it)
	// and within RAM plus the swap device, which is as large as `MemTotal`.
	let (code, output) = client.exec(
		&["/bin/dd", "if=/dev/zero", "of=/dev/null", "bs=288M", "count=1"],
		Duration::from_mins(1),
	);
	assert_eq!(code, 0, "dd past guest RAM: {}", String::from_utf8_lossy(&output));

	let mut control = common::ControlClient::connect(&api_sock, Duration::from_secs(10));
	assert_eq!(control.command("quit"), "OK");
	let (status, output) = vm.wait(Duration::from_secs(30));
	assert!(status.success(), "vmon exited with {status}; output:\n{output}");
	assert!(!output.contains("Out of memory"), "guest OOM kill:\n{output}");
	common::assert_no_panic(&output);
}
