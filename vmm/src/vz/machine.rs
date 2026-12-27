//! One `VZVirtualMachine`: configuration, lifecycle and the guest vsock.
//!
//! The framework requires every call on a machine to run on its serial queue.
//! [`Machine`] owns that queue and is the only code that touches the object.

use std::{
	fmt, fs,
	os::fd::{FromRawFd, IntoRawFd, OwnedFd},
	path::{Path, PathBuf},
	time::Duration,
};

use block2::{DynBlock, RcBlock};
use dispatch2::{DispatchQueue, DispatchRetained};
use flume::{Receiver, Sender};
use objc2::{
	AnyThread, DefinedClass, define_class, msg_send,
	rc::{Retained, autoreleasepool},
	runtime::{NSObject, NSObjectProtocol, ProtocolObject},
};
use objc2_foundation::{
	NSArray, NSData, NSDataBase64DecodingOptions, NSDataBase64EncodingOptions, NSError,
	NSFileHandle, NSString, NSURL,
};
use objc2_virtualization::{
	VZDiskImageCachingMode, VZDiskImageStorageDeviceAttachment, VZDiskImageSynchronizationMode,
	VZErrorCode, VZFileHandleNetworkDeviceAttachment, VZMACAddress, VZMacAuxiliaryStorage,
	VZMacGraphicsDeviceConfiguration, VZMacGraphicsDisplayConfiguration, VZMacHardwareModel,
	VZMacKeyboardConfiguration, VZMacMachineIdentifier, VZMacOSBootLoader,
	VZMacPlatformConfiguration, VZMacTrackpadConfiguration, VZSharedDirectory,
	VZSingleDirectoryShare, VZVirtioBlockDeviceConfiguration, VZVirtioFileSystemDeviceConfiguration,
	VZVirtioNetworkDeviceConfiguration, VZVirtioSocketConnection, VZVirtioSocketDevice,
	VZVirtioSocketDeviceConfiguration, VZVirtualMachine, VZVirtualMachineConfiguration,
	VZVirtualMachineDelegate, VZVirtualMachineState,
};
use serde::{Deserialize, Serialize};

use crate::result::{Error, Result, err};

/// Longest wait for the framework to answer one vsock connect.
const DIAL_TIMEOUT: Duration = Duration::from_secs(2);

/// Why the guest is no longer running, when nobody asked it to stop.
#[derive(Debug)]
pub enum GuestStop {
	/// The guest shut down.
	Shutdown,
	/// The framework gave up on it.
	Failed(String),
}

/// Platform identity of a guest (`--identity`), base64 of the framework's
/// opaque representations.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Identity {
	/// Fixed by the macOS installation on the disk.
	hardware_model: String,
	/// Unique per running guest; created on first boot when absent.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	machine_id:     Option<String>,
}

/// A host directory the guest can mount by `tag` (virtio-fs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Share {
	pub tag:       String,
	pub dir:       PathBuf,
	pub read_only: bool,
}

/// What a machine is built from. A restore needs the same values the state was
/// saved with.
pub struct Spec<'a> {
	pub shares:   &'a [Share],
	pub cpus:     usize,
	pub mem_mib:  u64,
	pub disk:     &'a Path,
	pub aux:      &'a Path,
	pub identity: &'a Path,
	pub mac:      [u8; 6],
	/// Guest end of the NIC's datagram socket pair.
	pub net:      OwnedFd,
}

fn describe(error: &NSError) -> String {
	let mut text = error.localizedDescription().to_string();
	if let Some(reason) = error.localizedFailureReason() {
		text.push(' ');
		text.push_str(&reason.to_string());
	}
	format!("{text} ({} {})", error.domain(), error.code())
}

/// macOS would not save or restore a guest's memory: it hands out the key only
/// to a logged-in session, and to restore only while its screen is unlocked.
#[derive(Debug)]
pub struct PermissionDenied(String);

impl PermissionDenied {
	/// Stable code for the node, which reads it from a control reply (save) or
	/// the VMM log (restore).
	pub const CODE: &str = "macos_permission_denied";
}

impl fmt::Display for PermissionDenied {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{}; this user must be logged in on the Mac with the screen unlocked", self.0)
	}
}

impl std::error::Error for PermissionDenied {}

/// The error of a failed operation, `what`.
fn failure(what: &str, error: &NSError) -> Error {
	let reason = describe(error);
	let text = format!("{what} the macOS guest failed: {reason}");
	// The framework has no code for the refusal, only this phrase. An
	// unwritable file is the system's "Permission denied".
	if matches!(VZErrorCode(error.code()), VZErrorCode::Save | VZErrorCode::Restore)
		&& reason.contains("permission denied")
	{
		PermissionDenied(text).into()
	} else {
		err(text)
	}
}

fn file_url(path: &Path) -> Result<Retained<NSURL>> {
	let path = path
		.to_str()
		.ok_or_else(|| err(format!("path {} is not UTF-8", path.display())))?;
	Ok(NSURL::fileURLWithPath(&NSString::from_str(path)))
}

fn decode(field: &str, value: &str) -> Result<Retained<NSData>> {
	NSData::initWithBase64EncodedString_options(
		NSData::alloc(),
		&NSString::from_str(value),
		NSDataBase64DecodingOptions::empty(),
	)
	.ok_or_else(|| err(format!("identity field {field} is not base64")))
}

/// Reads the identity, giving a guest that has none its own machine ID first.
fn load_identity(
	path: &Path,
) -> Result<(Retained<VZMacHardwareModel>, Retained<VZMacMachineIdentifier>)> {
	let bytes =
		fs::read(path).map_err(|e| err(format!("reading identity {}: {e}", path.display())))?;
	let mut identity: Identity = serde_json::from_slice(&bytes)
		.map_err(|e| err(format!("parsing identity {}: {e}", path.display())))?;

	let model = decode("hardwareModel", &identity.hardware_model)?;
	// SAFETY: plain initializers and a getter without threading requirements.
	let model = unsafe {
		VZMacHardwareModel::initWithDataRepresentation(VZMacHardwareModel::alloc(), &model)
			.filter(|model| model.isSupported())
	}
	.ok_or_else(|| err("this Mac cannot run the guest's hardware model (host macOS too old?)"))?;

	let machine_id = if let Some(id) = &identity.machine_id {
		let data = decode("machineId", id)?;
		// SAFETY: a plain initializer.
		unsafe {
			VZMacMachineIdentifier::initWithDataRepresentation(VZMacMachineIdentifier::alloc(), &data)
		}
		.ok_or_else(|| err("identity field machineId is not a machine identifier"))?
	} else {
		// SAFETY: `new` creates a random identifier; the getter returns a copy.
		let (id, data) = unsafe {
			let id = VZMacMachineIdentifier::new();
			let data = id.dataRepresentation();
			(id, data)
		};
		identity.machine_id = Some(
			data
				.base64EncodedStringWithOptions(NSDataBase64EncodingOptions::empty())
				.to_string(),
		);
		// Persisted before the first boot: a later restore must present it.
		let mut temporary = PathBuf::from(path).into_os_string();
		temporary.push(".tmp");
		fs::write(&temporary, serde_json::to_vec(&identity)?)
			.and_then(|()| fs::rename(&temporary, path))
			.map_err(|e| err(format!("saving identity {}: {e}", path.display())))?;
		id
	};
	Ok((model, machine_id))
}

/// A device tag the framework takes; its initializer aborts on any other.
fn share_tag(tag: &str) -> Result<Retained<NSString>> {
	let name = NSString::from_str(tag);
	// SAFETY: a class method that only looks at the string.
	unsafe { VZVirtioFileSystemDeviceConfiguration::validateTag_error(&name) }
		.map_err(|e| err(format!("share tag {tag:?}: {}", describe(&e))))?;
	Ok(name)
}

fn configure(spec: Spec<'_>) -> Result<Retained<VZVirtualMachineConfiguration>> {
	let (model, machine_id) = load_identity(spec.identity)?;
	let disk = file_url(spec.disk)?;
	let aux = file_url(spec.aux)?;
	let mac = spec.mac.map(|byte| format!("{byte:02x}")).join(":");
	let mac = NSString::from_str(&mac);
	let shares = spec
		.shares
		.iter()
		.map(|share| Ok((share_tag(&share.tag)?, file_url(&share.dir)?, share.read_only)))
		.collect::<Result<Vec<_>>>()?;

	// SAFETY: configuration objects are plain values owned by this thread until
	// the machine copies them; the network descriptor is open and its ownership
	// moves to the file handle.
	unsafe {
		let platform = VZMacPlatformConfiguration::new();
		platform.setHardwareModel(&model);
		platform.setMachineIdentifier(&machine_id);
		platform.setAuxiliaryStorage(Some(&VZMacAuxiliaryStorage::initWithURL(
			VZMacAuxiliaryStorage::alloc(),
			&aux,
		)));

		let disk = VZDiskImageStorageDeviceAttachment::initWithURL_readOnly_cachingMode_synchronizationMode_error(
			VZDiskImageStorageDeviceAttachment::alloc(),
			&disk,
			false,
			VZDiskImageCachingMode::Automatic,
			VZDiskImageSynchronizationMode::Fsync,
		)
		.map_err(|e| err(format!("opening disk {}: {}", spec.disk.display(), describe(&e))))?;
		let disk = VZVirtioBlockDeviceConfiguration::initWithAttachment(
			VZVirtioBlockDeviceConfiguration::alloc(),
			&disk,
		);

		let wire = NSFileHandle::initWithFileDescriptor_closeOnDealloc(
			NSFileHandle::alloc(),
			spec.net.into_raw_fd(),
			true,
		);
		let nic = VZVirtioNetworkDeviceConfiguration::new();
		nic.setAttachment(Some(&VZFileHandleNetworkDeviceAttachment::initWithFileHandle(
			VZFileHandleNetworkDeviceAttachment::alloc(),
			&wire,
		)));
		nic.setMACAddress(
			&*VZMACAddress::initWithString(VZMACAddress::alloc(), &mac)
				.ok_or_else(|| err(format!("invalid MAC address {mac}")))?,
		);

		// macOS needs a display to start its window server, which Xcode's
		// simulators use.
		let display =
			VZMacGraphicsDisplayConfiguration::initWithWidthInPixels_heightInPixels_pixelsPerInch(
				VZMacGraphicsDisplayConfiguration::alloc(),
				1920,
				1200,
				80,
			);
		let graphics = VZMacGraphicsDeviceConfiguration::new();
		graphics.setDisplays(&NSArray::from_retained_slice(&[display]));

		let config = VZVirtualMachineConfiguration::new();
		config.setPlatform(&platform);
		config.setBootLoader(Some(&VZMacOSBootLoader::new()));
		config.setCPUCount(spec.cpus);
		config.setMemorySize(spec.mem_mib * 1024 * 1024);
		config.setStorageDevices(&NSArray::from_retained_slice(&[Retained::into_super(disk)]));
		config.setNetworkDevices(&NSArray::from_retained_slice(&[Retained::into_super(nic)]));
		config.setSocketDevices(&NSArray::from_retained_slice(&[Retained::into_super(
			VZVirtioSocketDeviceConfiguration::new(),
		)]));
		config.setGraphicsDevices(&NSArray::from_retained_slice(&[Retained::into_super(graphics)]));
		// The Mac input devices, not the USB ones: USB devices cannot be saved.
		config.setKeyboards(&NSArray::from_retained_slice(&[Retained::into_super(
			VZMacKeyboardConfiguration::new(),
		)]));
		config.setPointingDevices(&NSArray::from_retained_slice(&[Retained::into_super(
			VZMacTrackpadConfiguration::new(),
		)]));
		let shares: Vec<_> = shares
			.iter()
			.map(|(tag, dir, read_only)| {
				let dir =
					VZSharedDirectory::initWithURL_readOnly(VZSharedDirectory::alloc(), dir, *read_only);
				let share =
					VZSingleDirectoryShare::initWithDirectory(VZSingleDirectoryShare::alloc(), &dir);
				let device = VZVirtioFileSystemDeviceConfiguration::initWithTag(
					VZVirtioFileSystemDeviceConfiguration::alloc(),
					tag,
				);
				device.setShare(Some(&share));
				Retained::into_super(device)
			})
			.collect();
		config.setDirectorySharingDevices(&NSArray::from_retained_slice(&shares));
		config
			.validateWithError()
			.map_err(|e| err(format!("invalid macOS guest configuration: {}", describe(&e))))?;
		config
			.validateSaveRestoreSupportWithError()
			.map_err(|e| err(format!("macOS guest configuration cannot pause: {}", describe(&e))))?;
		Ok(config)
	}
}

define_class!(
	// SAFETY: `NSObject` has no subclassing requirements and `Delegate` does not
	// implement `Drop`.
	#[unsafe(super(NSObject))]
	#[name = "VmonMacGuestDelegate"]
	#[ivars = Sender<GuestStop>]
	struct Delegate;

	// SAFETY: `NSObjectProtocol` has no safety requirements.
	unsafe impl NSObjectProtocol for Delegate {}

	// SAFETY: the methods have the signatures the protocol declares.
	unsafe impl VZVirtualMachineDelegate for Delegate {
		#[unsafe(method(guestDidStopVirtualMachine:))]
		fn guest_did_stop(&self, _machine: &VZVirtualMachine) {
			let _ = self.ivars().send(GuestStop::Shutdown);
		}

		#[unsafe(method(virtualMachine:didStopWithError:))]
		fn did_stop_with_error(&self, _machine: &VZVirtualMachine, error: &NSError) {
			let _ = self.ivars().send(GuestStop::Failed(describe(error)));
		}
	}
);

impl Delegate {
	fn new(stops: Sender<GuestStop>) -> Retained<Self> {
		let this = Self::alloc().set_ivars(stops);
		// SAFETY: `NSObject`'s `init` takes no arguments and returns the object.
		unsafe { msg_send![super(this), init] }
	}
}

/// An object only used on the machine's queue.
struct Confined<T>(T);

#[allow(
	clippy::non_send_fields_in_send_ty,
	reason = "wrapping values that are not Send is the type's purpose"
)]
// SAFETY: `Machine` hands the value out only inside `on_queue`, which runs on
// one serial queue, so no two threads use it at the same time.
unsafe impl<T> Send for Confined<T> {}
// SAFETY: as above.
unsafe impl<T> Sync for Confined<T> {}

impl<T> Confined<T> {
	const fn get(&self) -> &T {
		&self.0
	}
}

/// Runs `work` on `queue` and returns its result.
fn run_on<R: Send>(queue: &DispatchQueue, work: impl FnOnce() -> R + Send) -> R {
	let mut result = None;
	// A synchronous block runs on the calling thread. Those here live as long as
	// the guest and have no pool, so that nothing autoreleased would be freed.
	queue.exec_sync(|| result = Some(autoreleasepool(|_| work())));
	result.expect("exec_sync returns after the work ran")
}

/// A configured macOS guest.
pub struct Machine {
	vm:       Confined<Retained<VZVirtualMachine>>,
	/// Kept alive here: the machine references its delegate weakly.
	delegate: Confined<Retained<Delegate>>,
	queue:    DispatchRetained<DispatchQueue>,
	stops:    Receiver<GuestStop>,
}

impl Machine {
	pub fn new(spec: Spec<'_>) -> Result<Self> {
		let config = configure(spec)?;
		let queue = DispatchQueue::new("vmon.macos-guest", None);
		let (tx, stops) = flume::unbounded();
		let delegate = Delegate::new(tx);
		// SAFETY: the configuration was validated, the queue is serial, and the
		// machine is not shared with its queue until this returns.
		let vm = unsafe {
			VZVirtualMachine::initWithConfiguration_queue(VZVirtualMachine::alloc(), &config, &queue)
		};
		let machine = Self { vm: Confined(vm), delegate: Confined(delegate), queue, stops };
		let delegate = &machine.delegate;
		// SAFETY: runs on the machine's queue; `Machine` keeps the delegate
		// alive.
		machine.on_queue(|vm| unsafe {
			vm.setDelegate(Some(ProtocolObject::from_ref(&**delegate.get())));
		});
		Ok(machine)
	}

	/// Stops nobody asked for.
	pub const fn stops(&self) -> &Receiver<GuestStop> {
		&self.stops
	}

	fn on_queue<R: Send>(&self, work: impl FnOnce(&VZVirtualMachine) -> R + Send) -> R {
		let vm = &self.vm;
		run_on(&self.queue, move || work(vm.get()))
	}

	/// Runs one asynchronous machine operation to its end.
	fn finish(
		&self,
		what: &'static str,
		begin: impl FnOnce(&VZVirtualMachine, &DynBlock<dyn Fn(*mut NSError)>) + Send,
	) -> Result<()> {
		let (tx, rx) = flume::bounded(1);
		self.on_queue(move |vm| {
			let done = RcBlock::new(move |error: *mut NSError| {
				// SAFETY: the framework passes null or an error valid for the call.
				let failed = unsafe { error.as_ref() }.map(|error| failure(what, error));
				let _ = tx.send(failed);
			});
			begin(vm, &done);
		});
		match rx.recv() {
			Ok(None) => Ok(()),
			Ok(Some(error)) => Err(error),
			Err(_) => Err(err(format!("{what} the macOS guest was abandoned by the framework"))),
		}
	}

	pub fn start(&self) -> Result<()> {
		// SAFETY: on the machine's queue, with a block the framework copies.
		self.finish("starting", |vm, done| unsafe { vm.startWithCompletionHandler(done) })
	}

	pub fn pause(&self) -> Result<()> {
		// SAFETY: as in `start`.
		self.finish("pausing", |vm, done| unsafe { vm.pauseWithCompletionHandler(done) })
	}

	pub fn resume(&self) -> Result<()> {
		// SAFETY: as in `start`.
		self.finish("resuming", |vm, done| unsafe { vm.resumeWithCompletionHandler(done) })
	}

	/// Ends the guest without a shutdown; fine for one that already stopped.
	pub fn stop(&self) -> Result<()> {
		// SAFETY: a getter on the machine's queue.
		if !self.on_queue(|vm| unsafe { vm.canStop() }) {
			return Ok(());
		}
		// SAFETY: as in `start`.
		self.finish("stopping", |vm, done| unsafe { vm.stopWithCompletionHandler(done) })
	}

	/// Saves a paused guest's memory and devices.
	pub fn save(&self, path: &Path) -> Result<()> {
		let path = path.to_owned();
		let url = Confined(file_url(&path)?);
		self.finish("saving", move |vm, done| {
			// SAFETY: as in `start`; the URL is retained by the framework.
			unsafe { vm.saveMachineStateToURL_completionHandler(url.get(), done) }
		})
	}

	/// Loads a saved state into this not yet started machine and leaves it
	/// paused.
	pub fn restore(&self, path: &Path) -> Result<()> {
		let url = Confined(file_url(path)?);
		self.finish("restoring", move |vm, done| {
			// SAFETY: as in `save`.
			unsafe { vm.restoreMachineStateFromURL_completionHandler(url.get(), done) }
		})
	}

	/// Connects to a vsock port of the guest; `None` while nothing listens.
	pub fn dial(&self, port: u32) -> Option<OwnedFd> {
		let (tx, rx) = flume::bounded(1);
		self.on_queue(move |vm| {
			// SAFETY: getters on the machine's queue.
			let device = unsafe {
				if vm.state() != VZVirtualMachineState::Running {
					return;
				}
				vm.socketDevices().firstObject()
			};
			let Some(device) =
				device.and_then(|device| device.downcast::<VZVirtioSocketDevice>().ok())
			else {
				return;
			};
			let done =
				RcBlock::new(move |connection: *mut VZVirtioSocketConnection, _error: *mut NSError| {
					// SAFETY: null or a connection valid for the call.
					let fd = unsafe { connection.as_ref() }.and_then(|connection| {
						// The connection closes its own descriptor when released, so
						// the relay gets a duplicate.
						// SAFETY: the descriptor is open while `connection` lives.
						let fd =
							unsafe { libc::fcntl(connection.fileDescriptor(), libc::F_DUPFD_CLOEXEC, 0) };
						// SAFETY: a nonnegative result is a new descriptor nobody
						// else owns.
						(fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd) })
					});
					let _ = tx.send(fd);
				});
			// SAFETY: on the machine's queue, with a block the framework copies.
			unsafe { device.connectToPort_completionHandler(port, &done) };
		});
		rx.recv_timeout(DIAL_TIMEOUT).ok().flatten()
	}
}

#[cfg(test)]
mod tests {
	use objc2::rc::Weak;
	use objc2_foundation::{NSDictionary, NSLocalizedFailureReasonErrorKey};

	use super::*;

	fn framework_error(code: VZErrorCode, reason: &str) -> Retained<NSError> {
		let reason = NSString::from_str(reason);
		// SAFETY: the key is a constant, and its value a string as documented.
		unsafe {
			let info =
				NSDictionary::from_slices(&[NSLocalizedFailureReasonErrorKey], &[reason.as_ref()]);
			NSError::initWithDomain_code_userInfo(
				NSError::alloc(),
				&NSString::from_str("VZErrorDomain"),
				code.0,
				Some(&info),
			)
		}
	}

	#[test]
	fn only_macos_own_refusal_is_a_permission_problem() {
		let refused =
			|code, reason| failure("saving", &framework_error(code, reason)).is::<PermissionDenied>();
		let denied = "The virtual machine failed to save with error “permission denied”.";
		assert!(refused(VZErrorCode::Save, denied));
		assert!(refused(VZErrorCode::Restore, denied));
		assert!(!refused(
			VZErrorCode::Save,
			"The save file could not be created at URL file:///x. Creating the file failed with \
			 error “Permission denied”."
		));
		assert!(!refused(VZErrorCode::Save, "The virtual machine failed to save."));
	}

	#[test]
	fn a_tag_the_framework_would_abort_on_is_an_error() {
		assert!(share_tag("").is_err());
		assert!(share_tag(&"x".repeat(37)).is_err());
		assert_eq!(share_tag("context").unwrap().to_string(), "context");
	}

	#[test]
	fn work_on_the_queue_leaves_nothing_autoreleased() {
		let queue = DispatchQueue::new("vmon.test", None);
		let left = run_on(&queue, || {
			let object = NSObject::new();
			let left = Weak::from_retained(&object);
			let _ = Retained::autorelease_ptr(object);
			Confined(left)
		});
		assert!(left.get().load().is_none(), "the object outlived the call");
	}
}
