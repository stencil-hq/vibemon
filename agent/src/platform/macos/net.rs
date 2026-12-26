//! `net_config` through `scutil` and `networksetup`, so `configd` owns the
//! result and does not undo it. Every step sets a value, so repeats are safe,
//! and settings the disk already carries are not set again.

use std::{
	net::Ipv4Addr,
	process::Command,
	str::FromStr,
	thread,
	time::{Duration, Instant},
};

/// The primary interface of a virtual Mac.
const IFACE: &str = "en0";
const NETWORKSETUP: &str = "/usr/sbin/networksetup";
const SCUTIL: &str = "/usr/sbin/scutil";
/// Host name when the system names none.
const DEFAULT_HOSTNAME: &str = "vibemon";
/// The settings last applied in full. Root's, and on the disk, so clones and
/// reboots carry it along with the settings themselves.
const APPLIED: &str = "/var/db/vmon-agent.net";
/// How long `configd` may take to apply the address.
const APPLY_WAIT: Duration = Duration::from_secs(10);
/// How long a setting is retried ([`set`]).
const SET_WAIT: Duration = Duration::from_secs(10);

/// Point the primary interface at `ip/prefix` via `gw`, set the resolvers if
/// any are given, and set the host name.
pub fn apply_net_config(ip: &str, prefix: u8, gw: &str, dns: &[String]) -> Result<(), String> {
	let ip = Ipv4Addr::from_str(ip).map_err(|err| format!("ip: {err}"))?;
	let gw = Ipv4Addr::from_str(gw).map_err(|err| format!("gw: {err}"))?;
	let mask = Ipv4Addr::from(u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0));
	for server in dns {
		server
			.parse::<std::net::IpAddr>()
			.map_err(|err| format!("dns {server:?}: {err}"))?;
	}

	let wanted = format!("{ip}/{prefix} {gw} {}", dns.join(" "));
	if std::fs::read_to_string(APPLIED).is_ok_and(|applied| applied == wanted) && has_address(ip) {
		return Ok(());
	}
	// A change that fails halfway must not leave the old record standing.
	if let Err(err) = std::fs::remove_file(APPLIED)
		&& err.kind() != std::io::ErrorKind::NotFound
	{
		return Err(format!("remove {APPLIED}: {err}"));
	}

	set_hostname()?;
	let service = service()?;
	set(NETWORKSETUP, &["-setnetworkserviceenabled", &service, "on"])?;
	set(NETWORKSETUP, &[
		"-setmanual",
		&service,
		&ip.to_string(),
		&mask.to_string(),
		&gw.to_string(),
	])?;
	if !dns.is_empty() {
		let mut args = vec!["-setdnsservers", &service];
		args.extend(dns.iter().map(String::as_str));
		set(NETWORKSETUP, &args)?;
	}
	wait_for_address(ip)?;
	// Without the record the next call only does the work again.
	let _ = std::fs::write(APPLIED, wanted);
	Ok(())
}

/// [`run`] a command that changes a setting. Early in the boot other services
/// write the same preferences file, and whoever commits second fails ("stale
/// version of object"), so a failure is retried for a while.
fn set(program: &str, args: &[&str]) -> Result<(), String> {
	let deadline = Instant::now() + SET_WAIT;
	loop {
		match run(program, args) {
			Ok(_) => return Ok(()),
			Err(err) if Instant::now() >= deadline => return Err(err),
			Err(_) => thread::sleep(Duration::from_millis(100)),
		}
	}
}

/// Run a tool; its standard output on success. `networksetup` reports errors
/// on standard output.
fn run(program: &str, args: &[&str]) -> Result<String, String> {
	let output = Command::new(program)
		.args(args)
		.output()
		.map_err(|err| format!("run {program}: {err}"))?;
	let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
	if output.status.success() {
		Ok(stdout)
	} else {
		Err(format!(
			"{program} {}: {}: {}{}",
			args.join(" "),
			output.status,
			stdout.trim(),
			String::from_utf8_lossy(&output.stderr).trim()
		))
	}
}

fn set_hostname() -> Result<(), String> {
	// `scutil --get` fails when the name was never set.
	let name = run(SCUTIL, &["--get", "HostName"])
		.ok()
		.map(|name| name.trim().to_owned())
		.filter(|name| !name.is_empty())
		.unwrap_or_else(|| DEFAULT_HOSTNAME.to_owned());
	// The Bonjour name is a single DNS label.
	let label: String = name
		.split('.')
		.next()
		.unwrap_or(DEFAULT_HOSTNAME)
		.chars()
		.map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
		.collect();
	for (key, value) in [("HostName", &name), ("ComputerName", &name), ("LocalHostName", &label)] {
		set(SCUTIL, &["--set", key, value])?;
	}
	Ok(())
}

/// The network service of [`IFACE`], creating services for new hardware (a
/// clone's NIC has a new MAC address) if it has none.
fn service() -> Result<String, String> {
	let order = || run(NETWORKSETUP, &["-listnetworkserviceorder"]);
	if let Some(service) = service_of(&order()?, IFACE) {
		return Ok(service);
	}
	set(NETWORKSETUP, &["-detectnewhardware"])?;
	service_of(&order()?, IFACE).ok_or_else(|| format!("no network service for {IFACE}"))
}

/// Parse `-listnetworkserviceorder`, whose entries are
/// `(1) <service>` or `(*) <service>` followed by
/// `(Hardware Port: <port>, Device: <device>)`.
fn service_of(order: &str, device: &str) -> Option<String> {
	let suffix = format!("Device: {device})");
	let mut service = None;
	for line in order.lines().map(str::trim) {
		if line.starts_with("(Hardware Port:") {
			if line.ends_with(&suffix) {
				return service;
			}
		} else if line.starts_with('(') {
			service = line.split_once(") ").map(|(_, name)| name.to_owned());
		}
	}
	None
}

/// `configd` applies preferences asynchronously; callers use the network as
/// soon as the reply arrives.
fn wait_for_address(ip: Ipv4Addr) -> Result<(), String> {
	let deadline = Instant::now() + APPLY_WAIT;
	loop {
		if has_address(ip) {
			return Ok(());
		}
		if Instant::now() >= deadline {
			return Err(format!("{IFACE} did not get {ip} within {APPLY_WAIT:?}"));
		}
		thread::sleep(Duration::from_millis(50));
	}
}

fn has_address(ip: Ipv4Addr) -> bool {
	let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
	// SAFETY: on success `list` is a list to free with `freeifaddrs`.
	if unsafe { libc::getifaddrs(&mut list) } != 0 {
		return false;
	}
	let mut found = false;
	let mut next = list;
	// SAFETY: every node and its NUL-terminated name live until `freeifaddrs`;
	// an AF_INET address is a sockaddr_in.
	unsafe {
		while !found && !next.is_null() {
			let entry = &*next;
			found = !entry.ifa_addr.is_null()
				&& i32::from((*entry.ifa_addr).sa_family) == libc::AF_INET
				&& std::ffi::CStr::from_ptr(entry.ifa_name).to_bytes() == IFACE.as_bytes()
				&& Ipv4Addr::from(u32::from_be(
					(*entry.ifa_addr.cast::<libc::sockaddr_in>())
						.sin_addr
						.s_addr,
				)) == ip;
			next = entry.ifa_next;
		}
		libc::freeifaddrs(list);
	}
	found
}
