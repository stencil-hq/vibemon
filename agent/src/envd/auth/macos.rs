//! macOS exposes no socket table with owners. The one root peer that matters is
//! the host, arriving through a tunnel the agent itself dialed.

use std::net::SocketAddr;

/// Whether the connection from `client` to `server` is the agent's own dial,
/// made as root.
pub fn root_owns(client: SocketAddr, server: SocketAddr) -> bool {
	// SAFETY: geteuid has no preconditions.
	let root = unsafe { libc::geteuid() } == 0;
	root && crate::tunnel::is_host_dial(client, server)
}
