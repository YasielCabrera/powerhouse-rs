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
        let granted = self.watch.grants(size);
        if !granted && !self.watch.allocates(size) {
            return std::ptr::null_mut();
        }
        let fits = self
            .used
            .checked_add(size)
            .is_some_and(|total| granted || total <= self.limit);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Budget, ERROR, ERRORS};
    use std::time::Duration;

    /// The bytes that the heap gives in pages of the engine, and frees at the end.
    fn given(heap: &mut Heap) -> usize {
        let pages = std::iter::from_fn(|| Some(heap.alloc(4096)));
        let pages: Vec<_> = pages.take_while(|page| !page.is_null()).collect();
        let given = pages.len() * 4096;
        for page in pages {
            unsafe { heap.dealloc(page) }
        }
        given
    }

    #[test]
    fn only_a_stop_gives_bytes_for_its_error() {
        for budget in [Budget::Time(Duration::ZERO), Budget::Work(20_000)] {
            let watch = Watch::new(budget);
            let exhausted = Arc::default();
            let mut heap = Heap::new(1 << 20, exhausted, watch.clone());
            watch.begin(1.0);
            // A function had to stop, but the engine did not ask yet.
            watch.stops();
            while !watch.is_over() {
                assert!(watch.allocates(4096) || watch.is_over());
            }
            assert_eq!(given(&mut heap), 0, "{budget:?}");
            for _ in 0..ERRORS / ERROR {
                assert!(watch.step());
                assert!(heap.alloc(ERROR as usize + 1).is_null());
                assert_eq!(given(&mut heap), ERROR as usize, "{budget:?}");
                assert_eq!(given(&mut heap), 0, "{budget:?}");
            }
            assert!(watch.step());
            assert_eq!(given(&mut heap), 0, "{budget:?}");
            watch.begin(1.0);
            assert!(!watch.grants(1));
        }
    }

    #[test]
    fn a_full_heap_has_space_for_the_error_of_a_stop() {
        let watch = Watch::new(Budget::Work(1_000_000));
        let mut heap = Heap::new(8192, Arc::default(), watch.clone());
        watch.begin(1.0);
        let full = heap.alloc(8000);
        assert!(!full.is_null() && heap.alloc(4096).is_null());
        while !watch.step() {
            assert!(heap.alloc(4096).is_null());
        }
        let page = heap.alloc(4096);
        assert!(!page.is_null());
        unsafe {
            heap.dealloc(page);
            heap.dealloc(full);
        }
        assert_eq!(heap.used, 0);
    }
}
