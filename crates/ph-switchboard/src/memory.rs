//! The allocator of the programs, and how much memory they use.
use std::{
    alloc::{GlobalAlloc, Layout},
    sync::atomic::{AtomicIsize, Ordering::Relaxed},
};

#[cfg(all(feature = "jemalloc", target_os = "linux", target_env = "gnu"))]
use jemalloc::Jemalloc as Inner;
#[cfg(not(all(feature = "jemalloc", target_os = "linux", target_env = "gnu")))]
use std::alloc::System as Inner;

/// The blocks of a server are small, live for different times and come from many
/// threads. mimalloc gives each thread pages of its own, so a few living blocks
/// kept most pages, and more of them each hour. glibc keeps the memory of closed
/// connections. "What holds memory" in `docs/operations.md` has the numbers.
///
/// It also serves SQLite and the other C code of the program, and it does so in
/// a program that has another global allocator.
#[cfg(all(feature = "jemalloc", target_os = "linux", target_env = "gnu"))]
mod jemalloc {
    use std::ffi::{CStr, c_char};
    pub use tikv_jemallocator::Jemalloc;

    /// - All threads share four arenas. Otherwise there are four for each
    ///   processor.
    /// - A thread of jemalloc gives free pages back after a second, also when
    ///   no other thread works.
    /// - A thread keeps free blocks of up to 4 KB for itself, and not of up to
    ///   32 KB. It keeps them while it sleeps too, and each connection to SQLite
    ///   has a thread.
    /// - No huge pages. One does not go back while a small part of it is in use.
    const SETTINGS: &CStr = c"narenas:4,dirty_decay_ms:1000,muzzy_decay_ms:0,background_thread:true,max_background_threads:1,tcache_max:4096,thp:never";

    /// jemalloc reads this before the first allocation. `MALLOC_CONF` in the
    /// environment is stronger.
    #[unsafe(export_name = "malloc_conf")]
    static POINTER: Pointer = Pointer(SETTINGS.as_ptr());

    #[repr(transparent)]
    struct Pointer(*const c_char);
    // SAFETY: nobody writes to the text.
    unsafe impl Sync for Pointer {}
}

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
/// With the feature `jemalloc`, a default one, it is jemalloc on Linux with
/// glibc. Other systems use their own allocator.
///
/// ```
/// #[global_allocator]
/// static MEMORY: ph_switchboard::Memory = ph_switchboard::Memory;
///
/// let block = vec![1_u8; 1 << 20];
/// assert!(ph_switchboard::Memory::used().unwrap() >= 1 << 20);
/// drop(block);
/// ```
pub struct Memory;

impl Memory {
    /// The bytes in use. `None` if there are none, for example because the
    /// program has another allocator.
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
