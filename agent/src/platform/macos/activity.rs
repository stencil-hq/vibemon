//! The `activity` counters: CPU ticks from Mach, disk bytes from the I/O
//! registry, network bytes from the routing sysctl.

use std::{ffi::c_char, io, mem::size_of};

use core_foundation_sys::{
	base::{CFAllocatorRef, CFRelease, CFTypeRef, kCFAllocatorDefault},
	dictionary::{CFDictionaryGetValue, CFDictionaryRef, CFMutableDictionaryRef},
	number::{CFNumberGetValue, kCFNumberSInt64Type},
	string::{CFStringCreateWithBytes, CFStringRef, kCFStringEncodingUTF8},
};
use serde_json::{Value, json};
use vmon_agent::os;

#[link(name = "IOKit", kind = "framework")]
unsafe extern "C" {
	fn IOServiceMatching(name: *const c_char) -> CFMutableDictionaryRef;
	/// Consumes a reference to `matching`.
	fn IOServiceGetMatchingServices(
		main_port: u32,
		matching: CFDictionaryRef,
		iterator: *mut u32,
	) -> libc::kern_return_t;
	fn IOIteratorNext(iterator: u32) -> u32;
	fn IORegistryEntryCreateCFProperty(
		entry: u32,
		key: CFStringRef,
		allocator: CFAllocatorRef,
		options: u32,
	) -> CFTypeRef;
	fn IOObjectRelease(object: u32) -> libc::kern_return_t;
}

/// Cumulative counters in the units Linux guests report: 100 Hz CPU ticks,
/// 512-byte sectors, and bytes over every interface.
pub fn activity_sample() -> io::Result<Value> {
	let (busy, _) = os::cpu_ticks().map_err(io::Error::other)?;
	Ok(json!({
		"ok": true,
		"cpu_ticks": busy,
		"disk_sectors": disk_bytes()? / 512,
		"network_bytes": network_bytes()?,
	}))
}

/// An owned CF object.
struct Owned(CFTypeRef);

impl Drop for Owned {
	fn drop(&mut self) {
		if !self.0.is_null() {
			// SAFETY: non-null and owned by this value.
			unsafe { CFRelease(self.0) };
		}
	}
}

fn cf_string(text: &str) -> Owned {
	// SAFETY: `text` is UTF-8 and readable for its length.
	let string = unsafe {
		CFStringCreateWithBytes(
			kCFAllocatorDefault,
			text.as_ptr(),
			text.len() as _,
			kCFStringEncodingUTF8,
			0,
		)
	};
	Owned(string.cast())
}

/// The number under `key`, or 0.
fn number(dictionary: CFDictionaryRef, key: &Owned) -> u64 {
	// SAFETY: `dictionary` is a live dictionary and `key` a CF string; the
	// value is borrowed from the dictionary.
	let value = unsafe { CFDictionaryGetValue(dictionary, key.0) };
	let mut out = 0i64;
	if !value.is_null() {
		// SAFETY: a non-null value of these statistics is a CFNumber, and `out`
		// is an SInt64.
		unsafe {
			CFNumberGetValue(value.cast(), kCFNumberSInt64Type, std::ptr::from_mut(&mut out).cast());
		}
	}
	u64::try_from(out).unwrap_or(0)
}

/// Bytes read and written by every block storage driver.
fn disk_bytes() -> io::Result<u64> {
	// SAFETY: the class name is NUL-terminated.
	let matching = unsafe { IOServiceMatching(c"IOBlockStorageDriver".as_ptr()) };
	let mut iterator = 0;
	// SAFETY: `matching` is consumed; 0 is the default main port.
	let rc = unsafe { IOServiceGetMatchingServices(0, matching.cast_const(), &mut iterator) };
	if rc != libc::KERN_SUCCESS {
		return Err(io::Error::other(format!("IOServiceGetMatchingServices: {rc}")));
	}
	let (statistics, read, written) =
		(cf_string("Statistics"), cf_string("Bytes (Read)"), cf_string("Bytes (Write)"));
	let mut total = 0u64;
	loop {
		// SAFETY: a live iterator; 0 ends it.
		let driver = unsafe { IOIteratorNext(iterator) };
		if driver == 0 {
			break;
		}
		// SAFETY: a live registry entry and CF string key; the result is owned.
		let property = Owned(unsafe {
			IORegistryEntryCreateCFProperty(driver, statistics.0.cast(), kCFAllocatorDefault, 0)
		});
		if !property.0.is_null() {
			let dictionary: CFDictionaryRef = property.0.cast();
			total = total
				.saturating_add(number(dictionary, &read))
				.saturating_add(number(dictionary, &written));
		}
		// SAFETY: the entry was returned by the iterator and is owned here.
		unsafe { IOObjectRelease(driver) };
	}
	// SAFETY: the iterator is owned here.
	unsafe { IOObjectRelease(iterator) };
	Ok(total)
}

/// Bytes received and sent by every interface (64-bit counters).
fn network_bytes() -> io::Result<u64> {
	let mut mib = [libc::CTL_NET, libc::PF_ROUTE, 0, 0, libc::NET_RT_IFLIST2, 0];
	let mut len = 0;
	// SAFETY: a null buffer asks for the size.
	let rc = unsafe {
		libc::sysctl(
			mib.as_mut_ptr(),
			mib.len() as _,
			std::ptr::null_mut(),
			&mut len,
			std::ptr::null_mut(),
			0,
		)
	};
	if rc != 0 {
		return Err(io::Error::last_os_error());
	}
	let mut table = vec![0u8; len];
	// SAFETY: `table` is writable for `len` bytes.
	let rc = unsafe {
		libc::sysctl(
			mib.as_mut_ptr(),
			mib.len() as _,
			table.as_mut_ptr().cast(),
			&mut len,
			std::ptr::null_mut(),
			0,
		)
	};
	if rc != 0 {
		return Err(io::Error::last_os_error());
	}
	let mut total = 0u64;
	let mut rest = &table[..len];
	// Every record starts with its length (u16), version, and type.
	while let Some(&[low, high, _, kind]) = rest.first_chunk::<4>() {
		let length = usize::from(u16::from_ne_bytes([low, high]));
		if length == 0 || length > rest.len() {
			break;
		}
		if i32::from(kind) == libc::RTM_IFINFO2 && length >= size_of::<libc::if_msghdr2>() {
			// SAFETY: the record holds a whole if_msghdr2, read unaligned.
			let message =
				unsafe { std::ptr::read_unaligned(rest.as_ptr().cast::<libc::if_msghdr2>()) };
			let data = message.ifm_data;
			total = total
				.saturating_add(data.ifi_ibytes)
				.saturating_add(data.ifi_obytes);
		}
		rest = &rest[length..];
	}
	Ok(total)
}
