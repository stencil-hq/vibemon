//! `FSEvents` backend. The stream names changed paths; [`Snapshot`] turns them
//! into events. `kqueue` would need an open descriptor per file of the tree.

use std::{
	ffi::{CStr, OsStr, c_char, c_void},
	io,
	os::unix::ffi::OsStrExt,
	path::{Path, PathBuf},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	time::Duration,
};

use core_foundation_sys::{
	array::{CFArrayCreate, CFArrayRef, kCFTypeArrayCallBacks},
	base::{CFAllocatorRef, CFIndex, CFRange, CFRelease, kCFAllocatorDefault},
	string::{
		CFStringCreateMutableCopy, CFStringCreateWithBytes, CFStringFold, CFStringGetCharacters,
		CFStringGetLength, CFStringNormalize, CFStringRef, kCFCompareCaseInsensitive,
		kCFStringEncodingUTF8, kCFStringNormalizationFormD,
	},
};
use parking_lot::Mutex;
use tokio::{
	sync::mpsc,
	task::JoinHandle,
	time::{Interval, MissedTickBehavior},
};

use super::{
	super::connect::RpcError,
	EventType,
	snapshot::{ITEM_REMOVED, ITEM_RENAMED, Snapshot},
};

/// `kFSEventStreamEventIdSinceNow`.
const SINCE_NOW: u64 = u64::MAX;
/// `kFSEventStreamCreateFlag{NoDefer,WatchRoot,FileEvents}`.
const CREATE_FLAGS: u32 = 0x02 | 0x04 | 0x10;
/// `kFSEventStreamEventFlag{MustScanSubDirs,UserDropped,KernelDropped}`.
const LOST_EVENTS: u32 = 0x01 | 0x02 | 0x04;
/// `kFSEventStreamEventFlagRootChanged`.
const ROOT_CHANGED: u32 = 0x20;
/// Seconds `FSEvents` may batch for.
const LATENCY: f64 = 0.01;
/// Batches buffered before they are dropped and the tree is rescanned.
const QUEUE_DEPTH: usize = 1024;
/// How often files are looked at for writes ([`Snapshot::written`]).
const WRITE_POLL: Duration = Duration::from_secs(1);

/// File system types reported as network mounts even when flagged local.
const NETWORK_FS: [&[u8]; 7] =
	[b"nfs", b"smbfs", b"afpfs", b"webdav", b"virtiofs", b"macfuse", b"osxfuse"];

type Batch = Vec<(PathBuf, u32)>;
type Events = Vec<(PathBuf, EventType)>;

type StreamCallback = unsafe extern "C" fn(
	stream: *const c_void,
	info: *mut c_void,
	count: usize,
	paths: *mut c_void,
	flags: *const u32,
	ids: *const u64,
);

#[repr(C)]
struct StreamContext {
	version:          CFIndex,
	info:             *mut c_void,
	retain:           *const c_void,
	release:          *const c_void,
	copy_description: *const c_void,
}

#[link(name = "CoreServices", kind = "framework")]
unsafe extern "C" {
	fn FSEventStreamCreate(
		allocator: CFAllocatorRef,
		callback: StreamCallback,
		context: *const StreamContext,
		paths: CFArrayRef,
		since: u64,
		latency: f64,
		flags: u32,
	) -> *mut c_void;
	fn FSEventStreamSetDispatchQueue(stream: *mut c_void, queue: *mut c_void);
	fn FSEventsGetCurrentEventId() -> u64;
	fn FSEventStreamStart(stream: *mut c_void) -> u8;
	fn FSEventStreamStop(stream: *mut c_void);
	fn FSEventStreamInvalidate(stream: *mut c_void);
	fn FSEventStreamRelease(stream: *mut c_void);
}

// libdispatch, part of libSystem.
unsafe extern "C" {
	fn dispatch_queue_create(label: *const c_char, attr: *const c_void) -> *mut c_void;
	fn dispatch_sync_f(
		queue: *mut c_void,
		context: *mut c_void,
		work: unsafe extern "C" fn(*mut c_void),
	);
	fn dispatch_release(object: *mut c_void);
}

/// What the callback writes to.
struct Delivery {
	batches: mpsc::Sender<Batch>,
	dropped: AtomicBool,
	/// The last event before the watch; `FSEvents` may still deliver it and
	/// earlier ones.
	since:   u64,
}

/// Runs on the stream's dispatch queue.
unsafe extern "C" fn deliver(
	_stream: *const c_void,
	info: *mut c_void,
	count: usize,
	paths: *mut c_void,
	flags: *const u32,
	ids: *const u64,
) {
	// SAFETY: `info` is the stream's `Delivery`, which outlives every callback.
	// Without `UseCFTypes`, `paths` is an array of `count` C strings, and
	// `flags` and `ids` have `count` entries.
	let (delivery, paths, flags, ids) = unsafe {
		(
			&*info.cast::<Delivery>(),
			std::slice::from_raw_parts(paths.cast::<*const c_char>(), count),
			std::slice::from_raw_parts(flags, count),
			std::slice::from_raw_parts(ids, count),
		)
	};
	let batch = paths
		.iter()
		.zip(flags)
		.zip(ids)
		// Notices about the stream itself carry no event ID.
		.filter(|&((_, &flags), &id)| {
			id > delivery.since || flags & (LOST_EVENTS | ROOT_CHANGED) != 0
		})
		.map(|((&path, &flags), _)| {
			// SAFETY: each entry is a NUL-terminated path, valid for this call.
			let path = unsafe { CStr::from_ptr(path) };
			(PathBuf::from(OsStr::from_bytes(path.to_bytes())), flags)
		})
		.collect();
	if delivery.batches.try_send(batch).is_err() {
		delivery.dropped.store(true, Ordering::Release);
	}
}

const unsafe extern "C" fn nothing(_context: *mut c_void) {}

/// A new CF string the caller releases; null unless `bytes` is UTF-8.
fn cf_string(bytes: &[u8]) -> CFStringRef {
	// SAFETY: `bytes` is readable for its length; a failure returns null.
	unsafe {
		CFStringCreateWithBytes(
			kCFAllocatorDefault,
			bytes.as_ptr(),
			bytes.len() as CFIndex,
			kCFStringEncodingUTF8,
			0,
		)
	}
}

/// `name` without case and Unicode form, which APFS ignores by default.
pub fn fold(name: &str) -> Vec<u16> {
	let original = cf_string(name.as_bytes());
	// SAFETY: a `str` is UTF-8, so `original` is a string; the copy is changed
	// and read only here, `units` has room for all of it, and both are released
	// once.
	unsafe {
		let folded = CFStringCreateMutableCopy(kCFAllocatorDefault, 0, original);
		CFRelease(original.cast());
		CFStringNormalize(folded, kCFStringNormalizationFormD);
		CFStringFold(folded, kCFCompareCaseInsensitive, std::ptr::null());
		let length = CFStringGetLength(folded);
		let mut units = vec![0; length as usize];
		CFStringGetCharacters(folded, CFRange { location: 0, length }, units.as_mut_ptr());
		CFRelease(folded.cast());
		units
	}
}

/// A started `FSEvents` stream on its own serial queue.
struct Stream {
	raw:      *mut c_void,
	queue:    *mut c_void,
	delivery: Box<Delivery>,
}

// SAFETY: the stream and queue are owned by this value alone, and their
// functions may be called from any thread.
unsafe impl Send for Stream {}

impl Stream {
	fn start(root: &Path, batches: mpsc::Sender<Batch>) -> io::Result<Self> {
		// SAFETY: no preconditions.
		let since = unsafe { FSEventsGetCurrentEventId() };
		let delivery = Box::new(Delivery { batches, dropped: AtomicBool::new(false), since });
		let path = cf_string(root.as_os_str().as_bytes());
		if path.is_null() {
			return Err(io::Error::new(io::ErrorKind::InvalidInput, "path is not UTF-8"));
		}
		let values = [path.cast::<c_void>()];
		// SAFETY: one CF object, retained by the array through these callbacks.
		let paths =
			unsafe { CFArrayCreate(kCFAllocatorDefault, values.as_ptr(), 1, &kCFTypeArrayCallBacks) };
		let context = StreamContext {
			version:          0,
			info:             std::ptr::from_ref::<Delivery>(&delivery).cast_mut().cast(),
			retain:           std::ptr::null(),
			release:          std::ptr::null(),
			copy_description: std::ptr::null(),
		};
		// SAFETY: the context is copied by the call; `delivery` stays boxed for
		// as long as the stream exists.
		let stream = unsafe {
			FSEventStreamCreate(
				kCFAllocatorDefault,
				deliver,
				&context,
				paths,
				SINCE_NOW,
				LATENCY,
				CREATE_FLAGS,
			)
		};
		// SAFETY: both were created above and the stream holds its own reference.
		unsafe {
			CFRelease(paths.cast());
			CFRelease(path.cast());
		}
		if stream.is_null() {
			return Err(io::Error::other("FSEventStreamCreate failed"));
		}
		// SAFETY: the label is NUL-terminated; a null attribute means serial.
		let queue =
			unsafe { dispatch_queue_create(c"dev.vibemon.agent.watch".as_ptr(), std::ptr::null()) };
		let this = Self { raw: stream, queue, delivery };
		// SAFETY: a new stream and queue, scheduled once.
		let started = unsafe {
			FSEventStreamSetDispatchQueue(this.raw, this.queue);
			FSEventStreamStart(this.raw)
		};
		if started == 0 {
			return Err(io::Error::other("FSEventStreamStart failed"));
		}
		Ok(this)
	}
}

impl Drop for Stream {
	fn drop(&mut self) {
		// SAFETY: the stream is torn down once, in the order FSEvents requires.
		// The empty work item on the serial queue returns only after callbacks
		// already running have finished, so `delivery` is no longer in use.
		unsafe {
			FSEventStreamStop(self.raw);
			FSEventStreamInvalidate(self.raw);
			FSEventStreamRelease(self.raw);
			dispatch_sync_f(self.queue, std::ptr::null_mut(), nothing);
			dispatch_release(self.queue);
		}
	}
}

/// An armed watch.
pub struct Backend {
	stream:    Stream,
	batches:   mpsc::Receiver<Batch>,
	/// Locked by the one comparison running, and between them.
	snapshot:  Arc<Mutex<Snapshot>>,
	/// The watched directory as `FSEvents` names it (symlinks resolved).
	root:      PathBuf,
	poll:      Interval,
	/// The comparison running on the blocking pool. Kept here, so a caller that
	/// stops waiting loses none of its events.
	comparing: Option<JoinHandle<io::Result<Events>>>,
}

impl Backend {
	/// Arm the watch. It reads the whole tree, so call it off the async workers.
	pub fn arm(root: &Path, recursive: bool) -> Result<Self, RpcError> {
		let fail =
			|e: io::Error| RpcError::internal(format!("error watching {}: {e}", root.display()));
		let canonical = std::fs::canonicalize(root).map_err(fail)?;
		let (tx, batches) = mpsc::channel(QUEUE_DEPTH);
		// Started before the snapshot, so no change falls between the two.
		let stream = Stream::start(&canonical, tx).map_err(fail)?;
		let snapshot = Snapshot::take(&canonical, recursive).map_err(fail)?;
		let mut poll = tokio::time::interval_at(tokio::time::Instant::now() + WRITE_POLL, WRITE_POLL);
		poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
		Ok(Self {
			stream,
			batches,
			snapshot: Arc::new(Mutex::new(snapshot)),
			root: canonical,
			poll,
			comparing: None,
		})
	}

	/// Wait for one batch of notifications (which may amount to no change).
	pub async fn next_changes(&mut self) -> io::Result<Events> {
		if self.comparing.is_none() {
			self.comparing = tokio::select! {
				batch = self.batches.recv() => {
					let batch = batch.ok_or_else(|| io::Error::other("FSEvents stream ended"))?;
					Some(self.compare(batch))
				},
				_ = self.poll.tick() => {
					let snapshot = self.snapshot.clone();
					Some(tokio::task::spawn_blocking(move || Ok(snapshot.lock().written())))
				},
			};
		}
		let Some(comparing) = &mut self.comparing else {
			return Ok(Vec::new());
		};
		let events = comparing.await;
		self.comparing = None;
		events.map_err(io::Error::other)?
	}

	/// Start comparing what `batch` names with the snapshot.
	fn compare(&mut self, mut batch: Batch) -> JoinHandle<io::Result<Events>> {
		let mut lost = self.stream.delivery.dropped.swap(false, Ordering::Acquire);
		if lost || batch.iter().any(|&(_, flags)| flags & LOST_EVENTS != 0) {
			// One rescan answers for every batch already waiting.
			while let Ok(more) = self.batches.try_recv() {
				batch.extend(more);
			}
		}
		let mut changes = Vec::with_capacity(batch.len());
		for (path, flags) in batch {
			if flags & LOST_EVENTS != 0 {
				lost = true;
			} else if flags & ROOT_CHANGED != 0 {
				// The watched directory itself was moved or deleted.
				changes.push((PathBuf::new(), ITEM_RENAMED | (flags & ITEM_REMOVED)));
			} else if let Some(rel) = relative(&self.root, &path) {
				changes.push((rel.to_owned(), flags));
			}
		}
		let snapshot = self.snapshot.clone();
		tokio::task::spawn_blocking(move || {
			let mut snapshot = snapshot.lock();
			let mut events = snapshot.apply(&changes)?;
			if lost {
				events.extend(snapshot.rescan()?);
			}
			Ok(events)
		})
	}
}

/// `path` below `root`. Events can name the data volume rather than the
/// firmlink a path was reached through.
fn relative<'a>(root: &Path, path: &'a Path) -> Option<&'a Path> {
	path.strip_prefix(root).ok().or_else(|| {
		let data = path.strip_prefix("/System/Volumes/Data").ok()?;
		data.strip_prefix(root.strip_prefix("/").ok()?).ok()
	})
}

pub fn is_network_mount(path: &Path) -> bool {
	let Ok(path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
		return false;
	};
	// SAFETY: zeroed statfs is a valid out-parameter.
	let mut st: libc::statfs = unsafe { std::mem::zeroed() };
	// SAFETY: valid path and out-pointer.
	if unsafe { libc::statfs(path.as_ptr(), &mut st) } != 0 {
		return false;
	}
	// SAFETY: the kernel NUL-terminates the type name within its array.
	let kind = unsafe { CStr::from_ptr(st.f_fstypename.as_ptr()) };
	st.f_flags & libc::MNT_LOCAL as u32 == 0 || NETWORK_FS.contains(&kind.to_bytes())
}

#[cfg(test)]
mod tests {
	use super::fold;

	#[test]
	fn names_fold_as_apfs_compares_them() {
		for (a, b) in [
			("é", "e\u{301}"),
			("É", "e\u{301}"),
			("ß", "SS"),
			("Σ", "ς"),
			("İ", "i\u{307}"),
			("ﬁ", "FI"),
			("Ω", "\u{2126}"),
			("ᾳ", "αι"),
		] {
			assert_eq!(fold(a), fold(b), "{a} {b}");
		}
		for (a, b) in [("日", "本"), ("é", "è"), ("é", "e"), ("ı", "I"), ("ア", "あ"), ("Ａ", "A")]
		{
			assert_ne!(fold(a), fold(b), "{a} {b}");
		}
	}
}
