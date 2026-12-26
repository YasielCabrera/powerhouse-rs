use crate::Watch;
use rquickjs::allocator::{Allocator, RustAllocator};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Enforces the heap limit and records when a request reached it. JavaScript
/// can catch the failure, and the engine may report it as a thrown `null`, so
/// the exception alone does not tell it from a reducer's own.
pub struct Heap {
    used: usize,
    limit: usize,
    exhausted: Arc<AtomicBool>,
    watch: Watch,
}

impl Heap {
    pub fn new(limit: usize, exhausted: Arc<AtomicBool>, watch: Watch) -> Self {
        Self {
            used: 0,
            limit,
            exhausted,
            watch,
        }
    }
    /// Allocate when `size` more bytes fit, and count the bytes really used.
    fn grow(&mut self, size: usize, allocate: impl FnOnce() -> *mut u8) -> *mut u8 {
        if !self.watch.allocates(size) {
            return std::ptr::null_mut();
        }
        let fits = self
            .used
            .checked_add(size)
            .is_some_and(|total| total <= self.limit);
        let block = if fits {
            allocate()
        } else {
            std::ptr::null_mut()
        };
        if block.is_null() {
            self.exhausted.store(true, Ordering::Relaxed);
        } else {
            // SAFETY: `RustAllocator` returned this block just now.
            self.used += unsafe { RustAllocator::usable_size(block) };
        }
        block
    }
}

// SAFETY: every block comes from `RustAllocator` and returns to it unchanged.
unsafe impl Allocator for Heap {
    fn alloc(&mut self, size: usize) -> *mut u8 {
        self.grow(size, || RustAllocator.alloc(size))
    }
    fn calloc(&mut self, count: usize, size: usize) -> *mut u8 {
        let total = count.saturating_mul(size);
        self.grow(total, || RustAllocator.calloc(count, size))
    }
    unsafe fn dealloc(&mut self, block: *mut u8) {
        unsafe {
            self.used -= RustAllocator::usable_size(block);
            RustAllocator.dealloc(block);
        }
    }
    unsafe fn realloc(&mut self, block: *mut u8, size: usize) -> *mut u8 {
        let before = unsafe { RustAllocator::usable_size(block) };
        self.used -= before;
        let moved = self.grow(size, || unsafe { RustAllocator.realloc(block, size) });
        if moved.is_null() {
            // The old block is still in use.
            self.used += before;
        }
        moved
    }
    unsafe fn usable_size(block: *mut u8) -> usize {
        unsafe { RustAllocator::usable_size(block) }
    }
}
