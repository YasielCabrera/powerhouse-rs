//! The allocator of the programs, and how much memory they use.
use std::{
    alloc::{GlobalAlloc, Layout},
    sync::atomic::{AtomicIsize, Ordering::Relaxed},
};

// glibc keeps the memory of closed connections. After 14,000 clients, a server
// with 60 MB of data had 760 MB of it, and with mimalloc 280 MB.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
use mimalloc::MiMalloc as Inner;
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
use std::alloc::System as Inner;

/// Each thread counts in one of these, so that threads rarely wait for each
/// other. One alone can be negative, because another thread can free a block.
#[repr(align(128))]
struct Part(AtomicIsize);
static PARTS: [Part; 64] = [const { Part(AtomicIsize::new(0)) }; 64];

fn count(bytes: isize) {
    thread_local!(static PLACE: u8 = const { 0 });
    // The address differs for each thread. Nothing here allocates.
    let address = PLACE.with(|place| std::ptr::from_ref(place) as usize as u64);
    let part = (address >> 6).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58;
    PARTS[part as usize].0.fetch_add(bytes, Relaxed);
}

/// The allocator of the programs in this repository. It counts the bytes in
/// use. The process itself has more memory, because an allocator keeps free
/// blocks for the next requests.
///
/// ```
/// #[global_allocator]
/// static MEMORY: ph_switchboard::Memory = ph_switchboard::Memory;
///
/// let before = ph_switchboard::Memory::used().unwrap();
/// let block = vec![1_u8; 1 << 20];
/// assert!(ph_switchboard::Memory::used().unwrap() >= before + (1 << 20));
/// drop(block);
/// ```
pub struct Memory;

impl Memory {
    /// The bytes in use, or `None` if the program has another allocator.
    pub fn used() -> Option<u64> {
        let sum: isize = PARTS.iter().map(|part| part.0.load(Relaxed)).sum();
        u64::try_from(sum).ok().filter(|sum| *sum > 0)
    }
}

// SAFETY: `Inner` does all of the work and gets each argument unchanged.
unsafe impl GlobalAlloc for Memory {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { Inner.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { Inner.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        unsafe { Inner.dealloc(block, layout) }
    }
    unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(size as isize - layout.size() as isize);
        unsafe { Inner.realloc(block, layout, size) }
    }
}
