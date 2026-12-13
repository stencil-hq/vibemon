//! Compressed guest swap: a zram device as large as guest RAM.
//!
//! The agent enables it when it starts. A workload whose memory briefly peaks
//! past the sandbox's RAM then has its coldest pages compressed in place
//! (slower) instead of being OOM-killed, and the host commits no memory beyond
//! the VM's RAM: zram stores its pages in guest RAM.

use std::{ffi::CString, fs, io};

/// Swap priority: above any disk swap a template adds (those default to
/// negative priorities), so compressed RAM fills first.
const PRIORITY: libc::c_int = 100;
/// `<linux/swap.h>`: the priority bits of the flags are valid.
const SWAP_FLAG_PREFER: libc::c_int = 0x8000;
const SWAP_FLAG_PRIO_MASK: libc::c_int = 0x7fff;
/// The `hot_add` control: reading it creates a zram device and returns its
/// index. A fresh device leaves the boot-time `zram0` to the template's own
/// zram setup (`zram-generator`, `zram-tools`).
const HOT_ADD: &str = "/sys/class/zram-control/hot_add";
const HOT_REMOVE: &str = "/sys/class/zram-control/hot_remove";

/// The enabled swap device.
#[derive(Debug)]
pub struct Swap {
	pub device: String,
	/// Uncompressed capacity.
	pub bytes:  u64,
}

/// Enables zram swap sized to guest RAM.
///
/// Skipped when a zram swap is already on (a restarted agent, or a template
/// that sets up its own). Its compressed store may take up to half of RAM, so
/// incompressible data cannot turn the device into a second copy of memory.
///
/// # Errors
/// `NotFound` when the kernel has no zram; any sysfs, device or `swapon`
/// error. A device created before the error is removed again.
pub fn enable() -> io::Result<Option<Swap>> {
	if has_zram_swap(&fs::read_to_string("/proc/swaps")?) {
		return Ok(None);
	}
	let total = mem_total().ok_or_else(|| io::Error::other("no MemTotal in /proc/meminfo"))?;
	let page = page_size()?;
	let bytes = total / page * page;
	let index: u32 = fs::read_to_string(HOT_ADD)?
		.trim()
		.parse()
		.map_err(io::Error::other)?;
	let device = format!("/dev/zram{index}");
	match configure(index, &device, bytes, page) {
		Ok(()) => Ok(Some(Swap { device, bytes })),
		Err(error) => {
			let _ = fs::write(HOT_REMOVE, index.to_string());
			Err(error)
		},
	}
}

fn configure(index: u32, device: &str, bytes: u64, page: u64) -> io::Result<()> {
	let sys = format!("/sys/block/zram{index}");
	fs::write(format!("{sys}/mem_limit"), (bytes / 2).to_string())?;
	fs::write(format!("{sys}/disksize"), bytes.to_string())?;
	// Closing the device (last opener) writes the header through to zram,
	// where `swapon` reads it.
	fs::write(device, swap_header(page, bytes / page)?)?;
	let path = CString::new(device).map_err(io::Error::other)?;
	// SAFETY: `path` is a valid C string that outlives the call.
	if unsafe { libc::swapon(path.as_ptr(), SWAP_FLAG_PREFER | (PRIORITY & SWAP_FLAG_PRIO_MASK)) }
		!= 0
	{
		return Err(io::Error::last_os_error());
	}
	Ok(())
}

/// Whether `/proc/swaps` lists a zram device.
fn has_zram_swap(proc_swaps: &str) -> bool {
	proc_swaps
		.lines()
		.skip(1)
		.any(|line| line.starts_with("/dev/zram"))
}

/// Guest RAM in bytes (`MemTotal`).
pub fn mem_total() -> Option<u64> {
	let kb: u64 = fs::read_to_string("/proc/meminfo")
		.ok()?
		.lines()
		.find_map(|line| line.strip_prefix("MemTotal:"))?
		.split_whitespace()
		.next()?
		.parse()
		.ok()?;
	Some(kb * 1024)
}

fn page_size() -> io::Result<u64> {
	// SAFETY: `sysconf` has no memory-safety preconditions.
	let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
	u64::try_from(page).map_err(|_| io::Error::last_os_error())
}

/// The first page of a swap area (`union swap_header` in `<linux/swap.h>`,
/// version 1, no bad pages) for a device of `pages` pages.
fn swap_header(page: u64, pages: u64) -> io::Result<Vec<u8>> {
	let size = usize::try_from(page).map_err(io::Error::other)?;
	let last_page = u32::try_from(pages.saturating_sub(1)).map_err(io::Error::other)?;
	if pages < 2 || size < 1024 + 12 + 10 {
		return Err(io::Error::new(io::ErrorKind::InvalidInput, "swap area too small"));
	}
	let mut header = vec![0; size];
	header[1024..1028].copy_from_slice(&1u32.to_ne_bytes());
	header[1028..1032].copy_from_slice(&last_page.to_ne_bytes());
	header[size - 10..].copy_from_slice(b"SWAPSPACE2");
	Ok(header)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn header_is_a_version_1_swap_area_without_bad_pages() {
		let header = swap_header(4096, 4 << 20).unwrap();
		assert_eq!(header.len(), 4096);
		assert_eq!(&header[4086..], b"SWAPSPACE2");
		assert_eq!(header[1024..1028], 1u32.to_ne_bytes());
		assert_eq!(header[1028..1032], ((4u32 << 20) - 1).to_ne_bytes());
		assert!(header[1032..4086].iter().all(|&b| b == 0), "no bad pages, uuid or label");
		assert!(header[..1024].iter().all(|&b| b == 0), "boot block left empty");
	}

	#[test]
	fn header_rejects_areas_the_kernel_cannot_use() {
		assert!(swap_header(4096, 1).is_err());
		assert!(swap_header(4096, 1 << 33).is_err(), "last_page overflows u32");
	}

	#[test]
	fn only_an_existing_zram_swap_counts() {
		let header = "Filename\t\t\t\tType\t\tSize\t\tUsed\t\tPriority\n";
		assert!(!has_zram_swap(header));
		assert!(!has_zram_swap(&format!("{header}/swapfile  file  1048572  0  -2\n")));
		assert!(has_zram_swap(&format!("{header}/dev/zram0  partition  8388604  0  100\n")));
	}
}
