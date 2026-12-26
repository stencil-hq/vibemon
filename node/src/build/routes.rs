//! Node API routes for builds and artifacts (ARCHITECTURE.md §8.5), relative
//! to `/node/v1`. Authentication is applied by the node server.

use std::path::PathBuf;

use axum::{
	Json, Router,
	body::Body,
	extract::{FromRef, Path, Query, State},
	http::{HeaderMap, StatusCode, header},
	response::{IntoResponse, Response},
	routing::{get, post},
};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::{Builder, Sources, StartError};
use crate::{
	api::{ArtifactFile, BuildBase, ErrorBody, PrefetchArtifact, StartBuild},
	artifacts::sparse,
	server::Peers,
};

/// State of the build routes.
#[derive(Clone)]
struct BuildApi {
	builder: Builder,
	peers:   Peers,
}

impl FromRef<BuildApi> for Builder {
	fn from_ref(api: &BuildApi) -> Self {
		api.builder.clone()
	}
}

impl FromRef<BuildApi> for Peers {
	fn from_ref(api: &BuildApi) -> Self {
		api.peers.clone()
	}
}

/// Build and artifact routes; the node server nests them under `/node/v1`.
///
/// `POST /builds`, `GET|DELETE /builds/{id}`, `GET /artifacts/{id}/manifest`,
/// `GET /artifacts/{id}/files/{*path}`, `POST /artifacts/{id}/prefetch`, and
/// `DELETE /artifacts/{id}`. `peers` resolves the sources of build requests.
pub fn routes(builder: Builder, peers: Peers) -> Router {
	Router::new()
		.route("/builds", post(start_build))
		.route("/builds/{id}", get(build_status).delete(cancel_build))
		.route("/artifacts/{id}", axum::routing::delete(delete_artifact))
		.route("/artifacts/{id}/manifest", get(artifact_manifest))
		.route("/artifacts/{id}/files/{*path}", get(artifact_file))
		.route("/artifacts/{id}/prefetch", post(prefetch_artifact))
		.with_state(BuildApi { builder, peers })
}

fn error(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
	(status, Json(ErrorBody { code: code.to_owned(), message: message.into() })).into_response()
}

fn internal(error: &anyhow::Error) -> Response {
	error_response_for(error)
}

fn error_response_for(error: &anyhow::Error) -> Response {
	let message = format!("{error:#}");
	if message.starts_with("invalid build id") {
		return self::error(StatusCode::BAD_REQUEST, "invalid", message);
	}
	self::error(StatusCode::INTERNAL_SERVER_ERROR, "internal", message)
}

async fn start_build(
	State(builder): State<Builder>,
	State(peers): State<Peers>,
	Json(req): Json<StartBuild>,
) -> Response {
	let parent = match &req.from {
		BuildBase::Build { sources, .. } => peers.urls(sources),
		BuildBase::Image { .. } | BuildBase::MacosImage { .. } => Vec::new(),
	};
	let sources = Sources { files: peers.urls(&req.file_sources), parent };
	match builder.start(req, sources) {
		Ok(()) => StatusCode::ACCEPTED.into_response(),
		Err(StartError::Invalid(message)) => error(StatusCode::BAD_REQUEST, "invalid", message),
		Err(StartError::Internal(e)) => internal(&e),
	}
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatusQuery {
	#[serde(default)]
	logs_offset: u64,
}

async fn build_status(
	State(builder): State<Builder>,
	Path(id): Path<String>,
	Query(query): Query<StatusQuery>,
) -> Response {
	match builder.status(&id, query.logs_offset) {
		Some(status) => Json(status).into_response(),
		None => error(StatusCode::NOT_FOUND, "not_found", format!("build {id} not found")),
	}
}

async fn cancel_build(State(builder): State<Builder>, Path(id): Path<String>) -> Response {
	if builder.cancel(&id) {
		StatusCode::NO_CONTENT.into_response()
	} else {
		error(StatusCode::NOT_FOUND, "not_found", format!("build {id} is not running on this node"))
	}
}

async fn artifact_manifest(State(builder): State<Builder>, Path(id): Path<String>) -> Response {
	match builder.artifacts().manifest(&id).await {
		Ok(Some(manifest)) => Json(manifest).into_response(),
		Ok(None) => error(StatusCode::NOT_FOUND, "not_found", format!("no artifacts for build {id}")),
		Err(e) => internal(&e),
	}
}

async fn delete_artifact(State(builder): State<Builder>, Path(id): Path<String>) -> Response {
	match builder.delete_artifacts(&id).await {
		Ok(_) => StatusCode::NO_CONTENT.into_response(),
		Err(e) => internal(&e),
	}
}

/// Copies a build here in the background through [`Builder::ensure`] (fetch
/// plus snapshot regeneration when needed), like a sandbox create would.
async fn prefetch_artifact(
	State(builder): State<Builder>,
	Path(id): Path<String>,
	Json(req): Json<PrefetchArtifact>,
) -> Response {
	let ensure = {
		let builder = builder.clone();
		move |id: String, sources: Vec<String>| async move {
			builder.ensure(&id, &sources).await.map(drop)
		}
	};
	match builder.artifacts().prefetch(&id, req.sources, ensure) {
		Ok(_) => StatusCode::ACCEPTED.into_response(),
		Err(e) => internal(&e),
	}
}

/// Query of `GET /artifacts/{id}/files/{*path}`.
#[derive(Debug, Default, Deserialize)]
struct FileQuery {
	/// Stream only the manifest's data extents, concatenated in order.
	#[serde(default)]
	sparse: bool,
}

async fn artifact_file(
	State(builder): State<Builder>,
	Path((id, path)): Path<(String, String)>,
	Query(query): Query<FileQuery>,
	headers: HeaderMap,
) -> Response {
	let (file_path, entry) = match builder.artifacts().served_file(&id, &path).await {
		Ok(Some(found)) => found,
		Ok(None) => {
			return error(
				StatusCode::NOT_FOUND,
				"not_found",
				format!("{path} is not an artifact of {id}"),
			);
		},
		Err(e) => return internal(&e),
	};
	file_response(file_path, entry, query.sparse, &headers).await
}

/// Body of `GET /artifacts/{id}/files/{*path}` for the served `file_path`
/// and its manifest `entry`: the data extents when `sparse`, else the whole
/// file or one `Range`. zstd-compressed (`Content-Encoding: zstd`, no
/// `Content-Length`) when the request accepts it, except for ranges; clients
/// that do not ask get the bytes as they are.
pub(crate) async fn file_response(
	file_path: PathBuf,
	entry: ArtifactFile,
	sparse: bool,
	headers: &HeaderMap,
) -> Response {
	let zstd = accepts_zstd(headers);
	if sparse {
		if zstd {
			return zstd_response(sparse::read_extents_zstd(file_path, entry.extents));
		}
		let len: u64 = entry.extents.iter().map(|e| e[1]).sum();
		let stream = sparse::read_extents(file_path, entry.extents);
		return Response::builder()
			.header(header::CONTENT_TYPE, "application/octet-stream")
			.header(header::CONTENT_LENGTH, len)
			.body(Body::from_stream(stream))
			.unwrap_or_default();
	}
	let mut file = match tokio::fs::File::open(&file_path).await {
		Ok(f) => f,
		Err(e) => return error(StatusCode::NOT_FOUND, "not_found", e.to_string()),
	};
	let size = match file.metadata().await {
		Ok(m) => m.len(),
		Err(e) => return internal(&e.into()),
	};
	let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
	if zstd && range.is_none() {
		// Holes read as zeros, which cost next to nothing compressed.
		let whole = if size == 0 {
			Vec::new()
		} else {
			vec![[0, size]]
		};
		return zstd_response(sparse::read_extents_zstd(file_path, whole));
	}
	let (status, start, len) = match range.map(|r| parse_range(r, size)) {
		None => (StatusCode::OK, 0, size),
		Some(Some((start, end))) => (StatusCode::PARTIAL_CONTENT, start, end - start + 1),
		Some(None) => {
			return Response::builder()
				.status(StatusCode::RANGE_NOT_SATISFIABLE)
				.header(header::CONTENT_RANGE, format!("bytes */{size}"))
				.body(Body::empty())
				.unwrap_or_default();
		},
	};
	if start > 0
		&& let Err(e) = file.seek(std::io::SeekFrom::Start(start)).await
	{
		return internal(&e.into());
	}
	let stream = tokio_util::io::ReaderStream::with_capacity(file.take(len), 256 * 1024);
	let mut response = Response::builder()
		.status(status)
		.header(header::CONTENT_TYPE, "application/octet-stream")
		.header(header::CONTENT_LENGTH, len)
		.header(header::ACCEPT_RANGES, "bytes");
	if status == StatusCode::PARTIAL_CONTENT {
		response = response
			.header(header::CONTENT_RANGE, format!("bytes {start}-{}/{size}", start + len - 1));
	}
	response.body(Body::from_stream(stream)).unwrap_or_default()
}

fn zstd_response(
	stream: impl futures::Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static,
) -> Response {
	Response::builder()
		.header(header::CONTENT_TYPE, "application/octet-stream")
		.header(header::CONTENT_ENCODING, "zstd")
		.header(header::VARY, "accept-encoding")
		.body(Body::from_stream(stream))
		.unwrap_or_default()
}

/// Whether `Accept-Encoding` lists `zstd` without `q=0`.
fn accepts_zstd(headers: &HeaderMap) -> bool {
	headers
		.get_all(header::ACCEPT_ENCODING)
		.iter()
		.filter_map(|value| value.to_str().ok())
		.flat_map(|value| value.split(','))
		.any(|item| {
			let mut params = item.split(';');
			params
				.next()
				.is_some_and(|coding| coding.trim().eq_ignore_ascii_case("zstd"))
				&& !params.any(|param| {
					param
						.trim()
						.strip_prefix("q=")
						.is_some_and(|q| q.trim().parse::<f32>().is_ok_and(|q| q <= 0.0))
				})
		})
}

/// Parses a single `bytes=` range against `size`, returning the inclusive
/// `(start, end)`; `None` when unsatisfiable or malformed (multi-range too).
pub fn parse_range(header: &str, size: u64) -> Option<(u64, u64)> {
	let spec = header.trim().strip_prefix("bytes=")?;
	if spec.contains(',') || size == 0 {
		return None;
	}
	let (start, end) = spec.split_once('-')?;
	let (start, end) = (start.trim(), end.trim());
	if start.is_empty() {
		let suffix: u64 = end.parse().ok()?;
		if suffix == 0 {
			return None;
		}
		return Some((size.saturating_sub(suffix), size - 1));
	}
	let start: u64 = start.parse().ok()?;
	let end = if end.is_empty() {
		size - 1
	} else {
		end.parse::<u64>().ok()?.min(size - 1)
	};
	(start <= end && start < size).then_some((start, end))
}

#[cfg(test)]
mod tests {
	use futures::StreamExt;

	use super::*;

	/// Response headers and body of a file request with `request` headers.
	async fn fetch(
		dir: &std::path::Path,
		sparse: bool,
		request: &[(header::HeaderName, &str)],
	) -> (HeaderMap, Vec<u8>) {
		let entry = sparse::describe(dir, "rootfs.ext4").unwrap();
		let mut headers = HeaderMap::new();
		for (name, value) in request {
			headers.insert(name, value.parse().unwrap());
		}
		let response = file_response(dir.join("rootfs.ext4"), entry, sparse, &headers).await;
		let (parts, body) = response.into_parts();
		(
			parts.headers,
			axum::body::to_bytes(body, usize::MAX)
				.await
				.unwrap()
				.to_vec(),
		)
	}

	async fn unzstd(body: Vec<u8>) -> Vec<u8> {
		let input = futures::stream::iter([anyhow::Ok(bytes::Bytes::from(body))]);
		let mut out = Vec::new();
		let mut stream = std::pin::pin!(sparse::zstd_decode(input));
		while let Some(chunk) = stream.next().await {
			out.extend_from_slice(&chunk.unwrap());
		}
		out
	}

	#[tokio::test]
	async fn files_are_compressed_only_when_the_client_asks() {
		let dir = tempfile::tempdir().unwrap();
		let file = std::fs::File::create(dir.path().join("rootfs.ext4")).unwrap();
		file.set_len(4 << 20).unwrap();
		std::os::unix::fs::FileExt::write_all_at(&file, &b"data".repeat(4096), 1 << 20).unwrap();
		let whole = std::fs::read(dir.path().join("rootfs.ext4")).unwrap();
		let extents = b"data".repeat(4096);

		// Clients predating compression send no Accept-Encoding.
		for request in [&[][..], &[(header::ACCEPT_ENCODING, "gzip, zstd;q=0")][..]] {
			let (headers, body) = fetch(dir.path(), true, request).await;
			assert!(headers.get(header::CONTENT_ENCODING).is_none());
			assert_eq!(headers[header::CONTENT_LENGTH], extents.len().to_string());
			assert!(body == extents);
		}
		let (headers, body) =
			fetch(dir.path(), true, &[(header::ACCEPT_ENCODING, "gzip, ZSTD")]).await;
		assert_eq!(headers[header::CONTENT_ENCODING], "zstd");
		assert!(headers.get(header::CONTENT_LENGTH).is_none());
		assert!(body.len() * 20 < extents.len(), "compressed: {}", body.len());
		assert!(unzstd(body).await == extents);

		// The plain stream: whole files compress, ranges do not.
		let (headers, body) = fetch(dir.path(), false, &[(header::ACCEPT_ENCODING, "zstd")]).await;
		assert_eq!(headers[header::CONTENT_ENCODING], "zstd");
		assert!(unzstd(body).await == whole);
		let (headers, body) = fetch(dir.path(), false, &[
			(header::ACCEPT_ENCODING, "zstd"),
			(header::RANGE, "bytes=1048576-1048579"),
		])
		.await;
		assert!(headers.get(header::CONTENT_ENCODING).is_none());
		assert_eq!(body, b"data");
	}

	#[test]
	fn ranges() {
		assert_eq!(parse_range("bytes=0-99", 1000), Some((0, 99)));
		assert_eq!(parse_range("bytes=900-", 1000), Some((900, 999)));
		assert_eq!(parse_range("bytes=-100", 1000), Some((900, 999)));
		assert_eq!(
			parse_range("bytes=-5000", 1000),
			Some((0, 999)),
			"suffix larger than file = whole file"
		);
		assert_eq!(parse_range("bytes=990-5000", 1000), Some((990, 999)), "end is clamped");
		assert_eq!(parse_range("bytes=1000-", 1000), None, "start past the end");
		assert_eq!(parse_range("bytes=5-4", 1000), None);
		assert_eq!(parse_range("bytes=-0", 1000), None);
		assert_eq!(parse_range("bytes=0-1,5-6", 1000), None, "multi-range unsupported");
		assert_eq!(parse_range("items=0-1", 1000), None);
		assert_eq!(parse_range("bytes=0-0", 0), None);
	}
}
