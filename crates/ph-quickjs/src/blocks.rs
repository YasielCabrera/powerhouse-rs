//! Counts the blocks of C code that run. A function of the engine can read a
//! long text or list, and the engine asks nobody in between. So the build
//! of `crates/ph-worker/js/build.mjs` lets clang call [`__sanitizer_cov_trace_pc`] in each block.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// The blocks that count as one step of [`crate::Budget::Work`]. A block takes
/// much less time.
pub const IN_A_STEP: u64 = 10;

/// These functions read or write so many bytes in the time of a block.
const BYTES: u64 = 32;

/// How many blocks may still run. It stays at 0 after the trap.
static LEFT: AtomicU64 = AtomicU64::new(u64::MAX);

pub fn allow(blocks: u64) {
    LEFT.store(blocks.max(1), Relaxed);
}

pub fn left() -> u64 {
    LEFT.load(Relaxed)
}

/// Whether the last trap came from here.
pub fn used_up() -> bool {
    LEFT.load(Relaxed) == 0
}

fn count(blocks: u64) {
    let left = LEFT.load(Relaxed).saturating_sub(blocks);
    LEFT.store(left, Relaxed);
    if left == 0 {
        // Nothing can leave the C code in an orderly way here.
        core::arch::wasm32::unreachable();
    }
}

/// The name that clang gives to it.
#[unsafe(no_mangle)]
extern "C" fn __sanitizer_cov_trace_pc() {
    count(1);
}

/// `build.rs` lets the C code call these instead of the functions of the
/// library, which have the names with `__real_`.
macro_rules! counted {
    ($($wrap:ident $real:ident ($($arg:ident: $kind:ty),*) -> $result:ty;)*) => {
        unsafe extern "C" {
            $(fn $real($($arg: $kind),*, size: usize) -> $result;)*
        }
        $(#[unsafe(no_mangle)]
        unsafe extern "C" fn $wrap($($arg: $kind),*, size: usize) -> $result {
            count(size as u64 / BYTES);
            // SAFETY: the caller keeps the rules of the same function.
            unsafe { $real($($arg),*, size) }
        })*
    };
}
counted! {
    __wrap_memcmp __real_memcmp(one: *const u8, other: *const u8) -> i32;
    __wrap_memcpy __real_memcpy(to: *mut u8, from: *const u8) -> *mut u8;
    __wrap_memmove __real_memmove(to: *mut u8, from: *const u8) -> *mut u8;
    __wrap_memset __real_memset(to: *mut u8, byte: i32) -> *mut u8;
}

unsafe extern "C" {
    fn __real_memchr(text: *const u8, byte: i32, size: usize) -> *const u8;
}
/// Many callers know only where the text ends at the latest.
#[unsafe(no_mangle)]
unsafe extern "C" fn __wrap_memchr(text: *const u8, byte: i32, size: usize) -> *const u8 {
    // SAFETY: the caller keeps the rules of the same function.
    let found = unsafe { __real_memchr(text, byte, size) };
    let read = match found.is_null() {
        true => size,
        false => found.addr() - text.addr(),
    };
    count(read as u64 / BYTES);
    found
}
