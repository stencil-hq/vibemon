//! envd authorization: what answers before `/init` has set the agent up,
//! `X-Access-Token` enforcement and its exempt routes,
//! `/files` URL signatures (`v1_` + base64(sha256(path:op:user:token[:exp]))),
//! Basic-auth usernames, and the loopback-root peer check that lets the
//! host's GC4 tunnel rotate the token on `/init` (our stand-in for MMDS).

use std::net::{IpAddr, SocketAddr};

#[cfg_attr(target_os = "linux", path = "auth/linux.rs")]
#[cfg_attr(target_os = "macos", path = "auth/macos.rs")]
mod os;

use base64::Engine;
use http::{HeaderMap, Method};
pub use os::SET_UP_AT_BOOT;
use sha2::{Digest, Sha256};

/// Body of the 401 envd returns for a missing/invalid token.
pub const UNAUTHORIZED_MESSAGE: &str =
	"unauthorized access, please provide a valid access token or method signing if supported";

/// Routes reachable without `X-Access-Token` even when a token is set.
pub fn is_exempt(method: &Method, path: &str) -> bool {
	matches!(
		(method, path),
		(&Method::GET, "/health")
			| (&Method::GET | &Method::POST, "/files")
			| (&Method::POST, "/init")
	)
}

/// Whether a request may reach its handler. An agent that is not set up answers
/// `/health` and `/init` alone, whatever the request carries; one that is asks
/// for the token on every route but the exempt ones.
pub fn admits(
	method: &Method,
	path: &str,
	headers: &HeaderMap,
	set_up: bool,
	token: Option<&str>,
) -> bool {
	if set_up {
		is_exempt(method, path) || token_ok(headers, token)
	} else {
		matches!((method, path), (&Method::GET, "/health") | (&Method::POST, "/init"))
	}
}

/// Constant-time equality.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
	if a.len() != b.len() {
		return false;
	}
	a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// True when the request carries the configured token (or none is set).
pub fn token_ok(headers: &HeaderMap, token: Option<&str>) -> bool {
	let Some(token) = token else {
		return true;
	};
	headers
		.get("x-access-token")
		.is_some_and(|v| ct_eq(v.as_bytes(), token.as_bytes()))
}

/// File transfer direction a signature authorizes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileOp {
	Read,
	Write,
}

impl FileOp {
	const fn as_str(self) -> &'static str {
		match self {
			Self::Read => "read",
			Self::Write => "write",
		}
	}
}

/// Compute a `/files` signature exactly as the SDKs do.
pub fn file_signature(
	path: &str,
	op: FileOp,
	user: &str,
	token: &str,
	expiration: Option<i64>,
) -> String {
	let mut raw = format!("{path}:{}:{user}:{token}", op.as_str());
	if let Some(exp) = expiration {
		raw.push(':');
		raw.push_str(&exp.to_string());
	}
	let digest = Sha256::digest(raw.as_bytes());
	format!("v1_{}", base64::engine::general_purpose::STANDARD_NO_PAD.encode(digest))
}

/// Raw (`path`, `username`, `signature`, `signature_expiration`) query values.
#[derive(Debug, Default)]
pub struct SignedQuery<'a> {
	pub path:       Option<&'a str>,
	pub username:   Option<&'a str>,
	pub signature:  Option<&'a str>,
	pub expiration: Option<&'a str>,
}

/// Authorize a `/files` request (envd `validateSigning`): open when no token
/// is set; a header must match exactly; otherwise a valid, unexpired
/// signature over the raw query values is required. `Err` = 401 message.
pub fn validate_file_access(
	headers: &HeaderMap,
	token: Option<&str>,
	op: FileOp,
	query: &SignedQuery<'_>,
	now_unix: i64,
) -> Result<(), String> {
	let Some(token) = token else {
		return Ok(());
	};
	if headers.contains_key("x-access-token") {
		return if token_ok(headers, Some(token)) {
			Ok(())
		} else {
			Err("access token present in header but does not match".into())
		};
	}
	let Some(signature) = query.signature else {
		return Err("missing signature query parameter".into());
	};
	let expiration = match query.expiration {
		Some(raw) => Some(
			raw.parse::<i64>()
				.map_err(|_| "invalid signature expiration".to_owned())?,
		),
		None => None,
	};
	let expected =
		file_signature(query.path.unwrap_or(""), op, query.username.unwrap_or(""), token, expiration);
	if !ct_eq(expected.as_bytes(), signature.as_bytes()) {
		return Err("invalid signature".into());
	}
	if let Some(exp) = expiration
		&& exp < now_unix
	{
		return Err("signature is already expired".into());
	}
	Ok(())
}

/// Username from `Authorization: Basic base64(user:pass)`. `Ok(None)` when
/// the header is absent or not Basic; `Err` when Basic but malformed.
pub fn basic_auth_user(headers: &HeaderMap) -> Result<Option<String>, String> {
	let Some(value) = headers.get(http::header::AUTHORIZATION) else {
		return Ok(None);
	};
	let value = value
		.to_str()
		.map_err(|_| "invalid authorization header".to_owned())?;
	let Some((scheme, cred)) = value.split_once(' ') else {
		return Ok(None);
	};
	if !scheme.eq_ignore_ascii_case("basic") {
		return Ok(None);
	}
	let decoded = base64::engine::general_purpose::STANDARD
		.decode(cred.trim())
		.map_err(|_| "invalid basic auth encoding".to_owned())?;
	let decoded =
		String::from_utf8(decoded).map_err(|_| "invalid basic auth encoding".to_owned())?;
	let user = decoded.split_once(':').map_or(decoded.as_str(), |(u, _)| u);
	Ok(Some(user.to_owned()))
}

/// True when `peer` is a loopback connection whose socket (the client end)
/// is owned by root: the agent's GC4 tunnel or, on Linux, any in-guest root
/// process. A macOS guest recognizes the tunnel only.
pub fn peer_is_local_root(peer: SocketAddr, local: SocketAddr) -> bool {
	(peer.ip().is_loopback() || is_mapped_loopback(peer.ip())) && os::root_owns(peer, local)
}

fn is_mapped_loopback(ip: IpAddr) -> bool {
	matches!(ip, IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback()))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
		let mut h = HeaderMap::new();
		for (k, v) in pairs {
			h.insert(*k, v.parse().unwrap());
		}
		h
	}

	#[test]
	fn signature_matches_sdk_algorithm() {
		// sha256("/home/user/a.txt:read:user:tok") in unpadded std base64.
		let sig = file_signature("/home/user/a.txt", FileOp::Read, "user", "tok", None);
		let digest = Sha256::digest(b"/home/user/a.txt:read:user:tok");
		let expected =
			format!("v1_{}", base64::engine::general_purpose::STANDARD_NO_PAD.encode(digest));
		assert_eq!(sig, expected);
		assert!(!sig.ends_with('='));
		let with_exp = file_signature("p", FileOp::Write, "", "tok", Some(1_700_000_000));
		let digest = Sha256::digest(b"p:write::tok:1700000000");
		assert_eq!(
			with_exp,
			format!("v1_{}", base64::engine::general_purpose::STANDARD_NO_PAD.encode(digest))
		);
	}

	#[test]
	fn file_access_rules() {
		let none = HeaderMap::new();
		let q = SignedQuery { path: Some("/f"), username: Some("user"), ..Default::default() };
		// No token configured: always open.
		assert!(validate_file_access(&none, None, FileOp::Read, &q, 0).is_ok());
		// Token set, no header, no signature.
		assert!(validate_file_access(&none, Some("t"), FileOp::Read, &q, 0).is_err());
		// Header wins (signature not consulted), but must match.
		assert!(
			validate_file_access(&headers(&[("x-access-token", "t")]), Some("t"), FileOp::Read, &q, 0)
				.is_ok()
		);
		assert!(
			validate_file_access(&headers(&[("x-access-token", "x")]), Some("t"), FileOp::Read, &q, 0)
				.is_err()
		);
		// Valid signature for read is not valid for write.
		let sig = file_signature("/f", FileOp::Read, "user", "t", None);
		let q = SignedQuery { signature: Some(&sig), ..q };
		assert!(validate_file_access(&none, Some("t"), FileOp::Read, &q, 0).is_ok());
		assert!(validate_file_access(&none, Some("t"), FileOp::Write, &q, 0).is_err());
		// Expiration participates in the hash and is enforced (>= now).
		let sig = file_signature("/f", FileOp::Read, "user", "t", Some(100));
		let q = SignedQuery { signature: Some(&sig), expiration: Some("100"), ..q };
		assert!(validate_file_access(&none, Some("t"), FileOp::Read, &q, 100).is_ok());
		assert_eq!(
			validate_file_access(&none, Some("t"), FileOp::Read, &q, 101).unwrap_err(),
			"signature is already expired"
		);
		// Tampered expiration breaks the signature.
		let q = SignedQuery { expiration: Some("200"), ..q };
		assert_eq!(
			validate_file_access(&none, Some("t"), FileOp::Read, &q, 0).unwrap_err(),
			"invalid signature"
		);
		// Signature over an absent path/username uses "".
		let sig = file_signature("", FileOp::Write, "", "t", None);
		let q = SignedQuery { signature: Some(&sig), ..Default::default() };
		assert!(validate_file_access(&none, Some("t"), FileOp::Write, &q, 0).is_ok());
	}

	#[test]
	fn exempt_routes() {
		assert!(is_exempt(&Method::GET, "/health"));
		assert!(is_exempt(&Method::POST, "/files"));
		assert!(is_exempt(&Method::GET, "/files"));
		assert!(is_exempt(&Method::POST, "/init"));
		assert!(!is_exempt(&Method::POST, "/health"));
		assert!(!is_exempt(&Method::POST, "/files/compose"));
		assert!(!is_exempt(&Method::GET, "/envs"));
		assert!(!is_exempt(&Method::POST, "/process.Process/Start"));
	}

	#[test]
	fn basic_auth_parsing() {
		assert_eq!(basic_auth_user(&HeaderMap::new()).unwrap(), None);
		// base64("user:")
		assert_eq!(
			basic_auth_user(&headers(&[("authorization", "Basic dXNlcjo=")]))
				.unwrap()
				.as_deref(),
			Some("user")
		);
		assert_eq!(
			basic_auth_user(&headers(&[("authorization", "basic cm9vdA==")]))
				.unwrap()
				.as_deref(),
			Some("root")
		);
		assert_eq!(basic_auth_user(&headers(&[("authorization", "Bearer abc")])).unwrap(), None);
		assert!(basic_auth_user(&headers(&[("authorization", "Basic !!!")])).is_err());
	}
}
