//! Socket owners from `/proc/net/tcp{,6}`, matched by the 4-tuple.

use std::net::{IpAddr, SocketAddr};

/// The agent is the guest's init: nothing runs before it, and it lives as long
/// as the VM, so it serves from the start.
pub const SET_UP_AT_BOOT: bool = true;

/// Whether root owns the socket whose local address is `client` and remote
/// address is `server`.
pub fn root_owns(client: SocketAddr, server: SocketAddr) -> bool {
	["/proc/net/tcp", "/proc/net/tcp6"].iter().any(|table| {
		std::fs::read_to_string(table).is_ok_and(|text| socket_uid(&text, client, server) == Some(0))
	})
}

/// uid of the socket in a `/proc/net/tcp*` table whose local address is
/// `owner_side` and remote address is `other_side`.
fn socket_uid(table: &str, owner_side: SocketAddr, other_side: SocketAddr) -> Option<u32> {
	table.lines().skip(1).find_map(|line| {
		let cols: Vec<&str> = line.split_whitespace().collect();
		if cols.len() < 8 {
			return None;
		}
		let local = parse_proc_addr(cols[1])?;
		let remote = parse_proc_addr(cols[2])?;
		(same_endpoint(local, owner_side) && same_endpoint(remote, other_side))
			.then(|| cols[7].parse().ok())?
	})
}

fn same_endpoint(a: SocketAddr, b: SocketAddr) -> bool {
	let canon = |ip: IpAddr| match ip {
		IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
		v4 @ IpAddr::V4(_) => v4,
	};
	a.port() == b.port() && canon(a.ip()) == canon(b.ip())
}

/// Parse `0100007F:C35F` / 32-hex-digit IPv6 forms (host-endian u32 words).
fn parse_proc_addr(s: &str) -> Option<SocketAddr> {
	let (ip_hex, port_hex) = s.split_once(':')?;
	let port = u16::from_str_radix(port_hex, 16).ok()?;
	let ip = match ip_hex.len() {
		8 => IpAddr::V4(u32::from_str_radix(ip_hex, 16).ok()?.to_ne_bytes().into()),
		32 => {
			let mut bytes = [0u8; 16];
			for (i, chunk) in bytes.chunks_mut(4).enumerate() {
				let word = u32::from_str_radix(ip_hex.get(i * 8..i * 8 + 8)?, 16).ok()?;
				chunk.copy_from_slice(&word.to_ne_bytes());
			}
			IpAddr::V6(bytes.into())
		},
		_ => return None,
	};
	Some(SocketAddr::new(ip, port))
}

#[cfg(test)]
mod tests {
	use super::{super::peer_is_local_root, *};

	#[test]
	fn proc_net_tcp_lookup() {
		let table = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   \
		             uid  timeout inode\n0: 0100007F:C35F 0100007F:9C40 01 00000000:00000000 \
		             00:00000000 00000000  1000        0 1 1\n1: 0100007F:9C40 0100007F:C35F 01 \
		             00000000:00000000 00:00000000 00000000     0        0 2 1\n";
		let envd: SocketAddr = "127.0.0.1:50015".parse().unwrap();
		let client: SocketAddr = "127.0.0.1:40000".parse().unwrap();
		// The client's socket (local=client, remote=envd) is owned by uid 0.
		assert_eq!(socket_uid(table, client, envd), Some(0));
		assert_eq!(socket_uid(table, envd, client), Some(1000));
		assert_eq!(socket_uid(table, "127.0.0.1:1".parse().unwrap(), envd), None);
		assert!(!peer_is_local_root("10.0.0.2:5".parse().unwrap(), envd));
	}
}
