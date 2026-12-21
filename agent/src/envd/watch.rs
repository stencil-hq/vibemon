//! Directory watching for `WatchDir` (stream) and
//! `CreateWatcher`/`GetWatcherEvents`/`RemoveWatcher` (polling), with
//! fsnotify's ops as inotify reports them (CREATE, RENAME, CHMOD, WRITE,
//! REMOVE), optional recursion, names relative to the watched dir, and the
//! network-mount guard. The kernel side is inotify on Linux and `FSEvents` on
//! macOS.

use std::{
	collections::{HashMap, VecDeque},
	io,
	path::{Path, PathBuf},
	sync::Arc,
	time::Duration,
};

use parking_lot::Mutex;

use super::{
	connect::{RpcError, StreamSink},
	entry::entry_info,
	filesystem::io_rpc_error,
	pb::filesystem::{self as pb, EventType, FilesystemEvent, watch_dir_response as wd},
	users::NameCache,
};

#[cfg_attr(target_os = "linux", path = "watch/linux.rs")]
#[cfg_attr(target_os = "macos", path = "watch/macos.rs")]
mod os;
// Event mapping for the `FSEvents` backend; built on Linux so its tests run.
#[cfg(any(target_os = "macos", test))]
mod snapshot;

/// Polling watchers keep at most this many undrained events (oldest dropped).
const MAX_BUFFERED_EVENTS: usize = 65_536;

/// An armed watch over a directory (optionally its subtree).
pub struct Watcher {
	backend:       os::Backend,
	root:          PathBuf,
	include_entry: bool,
}

impl Watcher {
	/// Validate `path` and arm the watch (envd: missing → `not_found`, not a
	/// directory or an unflagged network mount → `invalid_argument`).
	pub fn new(
		path: &Path,
		recursive: bool,
		include_entry: bool,
		allow_network_mounts: bool,
	) -> Result<Self, RpcError> {
		let meta = std::fs::metadata(path).map_err(|e| io_rpc_error(path, &e))?;
		if !meta.is_dir() {
			return Err(RpcError::invalid(format!("path {} not a directory", path.display())));
		}
		if !allow_network_mounts && os::is_network_mount(path) {
			return Err(RpcError::invalid(format!(
				"path {} is on a network mount; set allowNetworkMounts to watch it",
				path.display()
			)));
		}
		let backend = os::Backend::arm(path, recursive)?;
		Ok(Self { backend, root: path.to_owned(), include_entry })
	}

	/// Wait for the next batch of events.
	pub async fn next_batch(&mut self) -> io::Result<Vec<FilesystemEvent>> {
		loop {
			// Each pair is a name relative to the root and what happened to it.
			let changes = self.backend.next_changes().await?;
			if changes.is_empty() {
				continue;
			}
			let mut names = NameCache::default();
			return Ok(changes
				.into_iter()
				.map(|(rel, ty)| {
					let entry = (self.include_entry
						&& matches!(ty, EventType::Create | EventType::Write | EventType::Chmod))
					.then(|| entry_info(&self.root.join(&rel), &mut names).ok())
					.flatten();
					FilesystemEvent {
						name: rel.to_string_lossy().into_owned(),
						r#type: ty as i32,
						entry,
					}
				})
				.collect());
		}
	}
}

/// Stream a `WatchDir`: `start{}`, then events and keepalives until the
/// client leaves.
pub async fn stream(
	mut watcher: Watcher,
	sink: &StreamSink,
	keepalive: Duration,
) -> Result<(), RpcError> {
	let msg = |e: wd::Event| pb::WatchDirResponse { event: Some(e) };
	if sink
		.send(&msg(wd::Event::Start(wd::StartEvent {})))
		.await
		.is_err()
	{
		return Ok(());
	}
	let mut next_ping = tokio::time::Instant::now() + keepalive;
	loop {
		tokio::select! {
			batch = watcher.next_batch() => {
				let batch = batch.map_err(|e| RpcError::internal(format!("watcher error: {e}")))?;
				for event in batch {
					if sink.send(&msg(wd::Event::Filesystem(event))).await.is_err() {
						return Ok(());
					}
				}
				next_ping = tokio::time::Instant::now() + keepalive;
			},
			() = tokio::time::sleep_until(next_ping) => {
				if sink.send(&msg(wd::Event::Keepalive(wd::KeepAlive {}))).await.is_err() {
					return Ok(());
				}
				next_ping = tokio::time::Instant::now() + keepalive;
			},
			() = sink.closed() => return Ok(()),
		}
	}
}

struct Polled {
	events: Mutex<(VecDeque<FilesystemEvent>, Option<String>)>,
	task:   tokio::task::JoinHandle<()>,
}

/// Polling watchers by id.
#[derive(Default)]
pub struct Registry {
	watchers: Mutex<HashMap<String, Arc<Polled>>>,
}

impl Registry {
	/// Start buffering events of `watcher`; returns its id.
	pub fn create(&self, mut watcher: Watcher) -> String {
		let id = random_id();
		let slot = Arc::new_cyclic(|weak: &std::sync::Weak<Polled>| {
			let weak = weak.clone();
			let task = tokio::spawn(async move {
				loop {
					let batch = watcher.next_batch().await;
					let Some(p) = weak.upgrade() else { return };
					let mut guard = p.events.lock();
					match batch {
						Ok(events) => {
							guard.0.extend(events);
							while guard.0.len() > MAX_BUFFERED_EVENTS {
								guard.0.pop_front();
							}
						},
						Err(e) => {
							guard.1 = Some(format!("watcher error: {e}"));
							return;
						},
					}
				}
			});
			Polled { events: Mutex::new((VecDeque::new(), None)), task }
		});
		self.watchers.lock().insert(id.clone(), slot);
		id
	}

	/// Drain buffered events (a watcher failure is returned as the error).
	pub fn drain(&self, id: &str) -> Result<Vec<FilesystemEvent>, RpcError> {
		let w = self
			.watchers
			.lock()
			.get(id)
			.cloned()
			.ok_or_else(|| RpcError::not_found(format!("watcher with id {id} not found")))?;
		let mut guard = w.events.lock();
		if let Some(err) = guard.1.take() {
			return Err(RpcError::internal(err));
		}
		Ok(guard.0.drain(..).collect())
	}

	/// Stop and forget a watcher.
	pub fn remove(&self, id: &str) -> Result<(), RpcError> {
		let w = self
			.watchers
			.lock()
			.remove(id)
			.ok_or_else(|| RpcError::not_found(format!("watcher with id {id} not found")))?;
		w.task.abort();
		Ok(())
	}
}

fn random_id() -> String {
	let mut bytes = [0u8; 16];
	if !crate::os::fill_random(&mut bytes) {
		let t = super::time::now_ns().to_ne_bytes();
		bytes.copy_from_slice(&t);
	}
	bytes.iter().fold(String::with_capacity(32), |mut s, b| {
		let _ = std::fmt::Write::write_fmt(&mut s, format_args!("{b:02x}"));
		s
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	fn tmp(name: &str) -> PathBuf {
		let p = std::env::temp_dir().join(format!("envd-watch-{name}-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&p);
		std::fs::create_dir_all(&p).unwrap();
		p
	}

	async fn collect(w: &mut Watcher, want: usize) -> Vec<(String, EventType)> {
		let mut out = Vec::new();
		while out.len() < want {
			let batch = tokio::time::timeout(Duration::from_secs(5), w.next_batch())
				.await
				.unwrap()
				.unwrap();
			out.extend(
				batch
					.into_iter()
					.map(|e| (e.name, EventType::try_from(e.r#type).unwrap())),
			);
		}
		out
	}

	#[tokio::test]
	async fn non_recursive_reports_direct_children_only() {
		let root = tmp("flat");
		std::fs::create_dir(root.join("sub")).unwrap();
		let mut w = Watcher::new(&root, false, true, false).unwrap();
		std::fs::write(root.join("sub/nested"), "x").unwrap();
		std::fs::write(root.join("a.txt"), "x").unwrap();
		let events = collect(&mut w, 2).await;
		assert_eq!(events[0], ("a.txt".into(), EventType::Create));
		assert_eq!(events[1], ("a.txt".into(), EventType::Write));
		assert!(events.iter().all(|(n, _)| !n.contains("nested")));
		std::fs::remove_dir_all(&root).unwrap();
	}

	#[tokio::test]
	async fn recursive_follows_new_directories_with_relative_names() {
		let root = tmp("rec");
		let mut w = Watcher::new(&root, true, false, false).unwrap();
		std::fs::create_dir(root.join("d")).unwrap();
		let first = collect(&mut w, 1).await;
		assert_eq!(first[0], ("d".into(), EventType::Create));
		std::fs::write(root.join("d/f"), "x").unwrap();
		std::fs::remove_file(root.join("d/f")).unwrap();
		let events = collect(&mut w, 3).await;
		assert_eq!(events[0], ("d/f".into(), EventType::Create));
		assert_eq!(events.last().unwrap(), &("d/f".into(), EventType::Remove));
		std::fs::remove_dir_all(&root).unwrap();
	}

	#[test]
	fn validation_codes() {
		let root = tmp("val");
		std::fs::write(root.join("f"), "").unwrap();
		let rt = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.unwrap();
		rt.block_on(async {
			assert_eq!(
				Watcher::new(&root.join("missing"), false, false, false)
					.err()
					.unwrap()
					.code,
				super::super::connect::Code::NotFound
			);
			assert_eq!(
				Watcher::new(&root.join("f"), false, false, false)
					.err()
					.unwrap()
					.code,
				super::super::connect::Code::InvalidArgument
			);
		});
		std::fs::remove_dir_all(&root).unwrap();
	}

	#[tokio::test]
	async fn polling_registry_drains_and_removes() {
		let root = tmp("poll");
		let reg = Registry::default();
		let id = reg.create(Watcher::new(&root, false, false, false).unwrap());
		std::fs::write(root.join("x"), "").unwrap();
		let mut got = Vec::new();
		for _ in 0..100 {
			got.extend(reg.drain(&id).unwrap());
			if !got.is_empty() {
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		assert_eq!(got[0].name, "x");
		// Drained events are not delivered twice.
		assert!(
			reg.drain(&id)
				.unwrap()
				.iter()
				.all(|e| e.r#type != EventType::Create as i32)
		);
		reg.remove(&id).unwrap();
		assert_eq!(reg.remove(&id).unwrap_err().code, super::super::connect::Code::NotFound);
		assert_eq!(reg.drain(&id).unwrap_err().code, super::super::connect::Code::NotFound);
		std::fs::remove_dir_all(&root).unwrap();
	}
}
