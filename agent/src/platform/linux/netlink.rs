//! IPv4 links, addresses, and routes over `NETLINK_ROUTE`.

use std::{io, net::Ipv4Addr};

#[repr(C)]
#[allow(clippy::struct_field_names, reason = "netlink kernel ABI field names")]
struct IfInfoMsg {
	ifi_family: u8,
	ifi_pad:    u8,
	ifi_type:   u16,
	ifi_index:  i32,
	ifi_flags:  u32,
	ifi_change: u32,
}

#[repr(C)]
#[allow(clippy::struct_field_names, reason = "netlink kernel ABI field names")]
struct IfAddrMsg {
	ifa_family:    u8,
	ifa_prefixlen: u8,
	ifa_flags:     u8,
	ifa_scope:     u8,
	ifa_index:     u32,
}

#[repr(C)]
#[allow(clippy::struct_field_names, reason = "netlink kernel ABI field names")]
struct RtMsg {
	rtm_family:   u8,
	rtm_dst_len:  u8,
	rtm_src_len:  u8,
	rtm_tos:      u8,
	rtm_table:    u8,
	rtm_protocol: u8,
	rtm_scope:    u8,
	rtm_type:     u8,
	rtm_flags:    u32,
}

#[repr(C)]
struct RtAttr {
	rta_len:  u16,
	rta_type: u16,
}

pub fn set_link_up(ifindex: u32) -> Result<(), String> {
	let mut payload = Vec::new();
	let msg = IfInfoMsg {
		ifi_family: libc::AF_UNSPEC as u8,
		ifi_pad:    0,
		ifi_type:   0,
		ifi_index:  ifindex as i32,
		ifi_flags:  libc::IFF_UP as u32,
		ifi_change: libc::IFF_UP as u32,
	};
	push_struct(&mut payload, &msg);
	netlink_request(libc::RTM_NEWLINK, (libc::NLM_F_REQUEST | libc::NLM_F_ACK) as u16, &payload)
		.map_err(|err| format!("link up: {err}"))
}

/// Delete every IPv4 address on `ifindex` (a forked/restored guest still
/// carries its template's address). `RTM_DELADDR` without `IFA_LOCAL`
/// removes the first address; repeat until the kernel reports none left.
pub fn flush_ipv4_addrs(ifindex: u32) -> Result<(), String> {
	for _ in 0..256 {
		let mut payload = Vec::new();
		let msg = IfAddrMsg {
			ifa_family:    libc::AF_INET as u8,
			ifa_prefixlen: 0,
			ifa_flags:     0,
			ifa_scope:     0,
			ifa_index:     ifindex,
		};
		push_struct(&mut payload, &msg);
		match netlink_request(
			libc::RTM_DELADDR,
			(libc::NLM_F_REQUEST | libc::NLM_F_ACK) as u16,
			&payload,
		) {
			Ok(()) => {},
			Err(err) if err.raw_os_error() == Some(libc::EADDRNOTAVAIL) => return Ok(()),
			Err(err) => return Err(format!("addr flush: {err}")),
		}
	}
	Err("addr flush: too many addresses".to_owned())
}

pub fn add_ipv4_addr(ifindex: u32, ip: Ipv4Addr, prefix: u8) -> Result<(), String> {
	let mut payload = Vec::new();
	let msg = IfAddrMsg {
		ifa_family:    libc::AF_INET as u8,
		ifa_prefixlen: prefix,
		ifa_flags:     0,
		ifa_scope:     libc::RT_SCOPE_UNIVERSE,
		ifa_index:     ifindex,
	};
	push_struct(&mut payload, &msg);
	push_attr(&mut payload, libc::IFA_LOCAL, &ip.octets());
	push_attr(&mut payload, libc::IFA_ADDRESS, &ip.octets());
	netlink_request(
		libc::RTM_NEWADDR,
		(libc::NLM_F_REQUEST | libc::NLM_F_ACK | libc::NLM_F_CREATE | libc::NLM_F_REPLACE) as u16,
		&payload,
	)
	.map_err(|err| format!("addr add: {err}"))
}

pub fn add_default_route(ifindex: u32, gw: Ipv4Addr) -> Result<(), String> {
	let mut payload = Vec::new();
	let msg = RtMsg {
		rtm_family:   libc::AF_INET as u8,
		rtm_dst_len:  0,
		rtm_src_len:  0,
		rtm_tos:      0,
		rtm_table:    libc::RT_TABLE_MAIN,
		rtm_protocol: libc::RTPROT_BOOT,
		rtm_scope:    libc::RT_SCOPE_UNIVERSE,
		rtm_type:     libc::RTN_UNICAST,
		rtm_flags:    0,
	};
	push_struct(&mut payload, &msg);
	push_attr(&mut payload, libc::RTA_GATEWAY, &gw.octets());
	push_attr(&mut payload, libc::RTA_OIF, &ifindex.to_ne_bytes());
	match netlink_request(
		libc::RTM_NEWROUTE,
		(libc::NLM_F_REQUEST | libc::NLM_F_ACK | libc::NLM_F_CREATE | libc::NLM_F_REPLACE) as u16,
		&payload,
	) {
		Ok(()) => Ok(()),
		Err(err) if err.raw_os_error() == Some(libc::EEXIST) => Ok(()),
		Err(err) => Err(format!("route add: {err}")),
	}
}

fn netlink_request(message_type: u16, flags: u16, payload: &[u8]) -> io::Result<()> {
	// SAFETY: `socket` takes integer arguments only and returns a new fd on
	// success, which this function closes before returning.
	let fd = unsafe {
		libc::socket(libc::AF_NETLINK, libc::SOCK_RAW | libc::SOCK_CLOEXEC, libc::NETLINK_ROUTE)
	};
	if fd < 0 {
		return Err(io::Error::last_os_error());
	}

	let result = (|| {
		let mut request = Vec::with_capacity(std::mem::size_of::<libc::nlmsghdr>() + payload.len());
		let header = libc::nlmsghdr {
			nlmsg_len:   (std::mem::size_of::<libc::nlmsghdr>() + payload.len()) as u32,
			nlmsg_type:  message_type,
			nlmsg_flags: flags,
			nlmsg_seq:   1,
			nlmsg_pid:   0,
		};
		push_struct(&mut request, &header);
		request.extend_from_slice(payload);

		// SAFETY: zero is a valid sockaddr_nl baseline; fields are filled
		// below.
		let mut addr: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
		addr.nl_family = libc::AF_NETLINK as libc::sa_family_t;
		addr.nl_pid = 0;
		addr.nl_groups = 0;
		// SAFETY: `fd` is an open netlink socket; request and addr point to
		// initialized buffers that live for the duration of the syscall.
		let sent = unsafe {
			libc::sendto(
				fd,
				request.as_ptr().cast(),
				request.len(),
				0,
				(&addr as *const libc::sockaddr_nl).cast(),
				std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
			)
		};
		if sent < 0 {
			return Err(io::Error::last_os_error());
		}

		let mut ack = [0u8; 4096];
		// SAFETY: `ack` is a valid writable buffer for `recv`.
		let len = unsafe { libc::recv(fd, ack.as_mut_ptr().cast(), ack.len(), 0) };
		if len < 0 {
			return Err(io::Error::last_os_error());
		}
		parse_netlink_ack(&ack[..len as usize])
	})();

	// SAFETY: `fd` is owned by this function and is closed exactly once here.
	let close_result = unsafe { libc::close(fd) };
	if result.is_ok() && close_result < 0 {
		Err(io::Error::last_os_error())
	} else {
		result
	}
}

fn parse_netlink_ack(buf: &[u8]) -> io::Result<()> {
	let header_len = std::mem::size_of::<libc::nlmsghdr>();
	if buf.len() < header_len {
		return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short netlink ack"));
	}
	// SAFETY: the length check above guarantees a complete header; unaligned
	// reads are required because the header starts in a byte slice.
	let header = unsafe { std::ptr::read_unaligned(buf.as_ptr().cast::<libc::nlmsghdr>()) };
	if header.nlmsg_type != libc::NLMSG_ERROR as u16 {
		return Ok(());
	}
	if buf.len() < header_len + std::mem::size_of::<libc::nlmsgerr>() {
		return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short netlink error"));
	}
	// SAFETY: the length check above guarantees a complete nlmsgerr;
	// unaligned reads are required because the payload starts in a byte
	// slice.
	let err =
		unsafe { std::ptr::read_unaligned(buf[header_len..].as_ptr().cast::<libc::nlmsgerr>()) };
	if err.error == 0 {
		Ok(())
	} else {
		Err(io::Error::from_raw_os_error(-err.error))
	}
}

fn push_struct<T>(buf: &mut Vec<u8>, value: &T) {
	// SAFETY: callers pass fully initialized repr(C)/libc netlink structs
	// whose byte representation is sent directly to the kernel.
	let bytes = unsafe {
		std::slice::from_raw_parts((value as *const T).cast::<u8>(), std::mem::size_of::<T>())
	};
	buf.extend_from_slice(bytes);
}

fn push_attr(buf: &mut Vec<u8>, attr_type: u16, data: &[u8]) {
	let len = std::mem::size_of::<RtAttr>() + data.len();
	let attr = RtAttr { rta_len: len as u16, rta_type: attr_type };
	push_struct(buf, &attr);
	buf.extend_from_slice(data);
	while !buf.len().is_multiple_of(4) {
		buf.push(0);
	}
}
