//! QuickJS as a WebAssembly module of its own, for a host that has no C code,
//! such as `ph-worker`. One instance runs one bundle.
//!
//! The host writes the bundle or a request to the address that `reserve`
//! gives, and calls `start` or `call`. Both return a status. Then `output` and
//! `output_size` name the answer, or the reason of a failure. A trap leaves an
//! instance that nobody may use again.
#![cfg_attr(not(target_arch = "wasm32"), allow(unused))]

/// What `start` and `call` return. `ph-model-js` reads it.
#[repr(u32)]
enum Status {
    Answered = 0,
    OutOfMemory = 1,
    Interrupted = 2,
    Broken = 3,
}

#[cfg(target_arch = "wasm32")]
mod guest {
    use super::Status;
    use ph_quickjs::{Budget, Failure, Limits, Session};
    use std::cell::{Cell, RefCell};

    #[link(wasm_import_module = "env")]
    unsafe extern "C" {
        /// Fills this part of the memory with random bytes.
        safe fn random(address: *mut u8, size: usize);
    }

    thread_local! {
        static BUFFER: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
        static SESSION: RefCell<Option<Session>> = const { RefCell::new(None) };
        static LEFT: Cell<f64> = const { Cell::new(0.0) };
    }

    fn fill(bytes: &mut [u8]) -> bool {
        random(bytes.as_mut_ptr(), bytes.len());
        true
    }

    fn answer(work: impl FnOnce(&str) -> Result<String, Failure>) -> Status {
        // The memory never shrinks, so the input goes before the output comes.
        let input = BUFFER.take();
        let result = match std::str::from_utf8(&input) {
            Ok(text) => work(text),
            Err(error) => Err(Failure::Broken(error.to_string())),
        };
        drop(input);
        let (status, output) = match result {
            Ok(text) => (Status::Answered, text),
            Err(Failure::OutOfMemory) => (Status::OutOfMemory, String::new()),
            Err(Failure::Interrupted) => (Status::Interrupted, String::new()),
            Err(Failure::Broken(reason)) => (Status::Broken, reason),
        };
        BUFFER.set(output.into_bytes());
        status
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn reserve(size: usize) -> *mut u8 {
        BUFFER.with_borrow_mut(|buffer| {
            *buffer = vec![0; size];
            buffer.as_mut_ptr()
        })
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn start(work: u64, heap_bytes: usize, stack_bytes: usize) -> u32 {
        let limits = Limits {
            budget: Budget::Work(work),
            heap_bytes,
            stack_bytes,
        };
        answer(|bundle| {
            let (session, descriptions) = Session::start(bundle, limits, fill)?;
            SESSION.set(Some(session));
            Ok(descriptions)
        }) as u32
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn call(time: f64, mut part: f64) -> u32 {
        let status = answer(|request| {
            SESSION.with_borrow(|session| match session {
                Some(session) => session.call_within(request, time, &mut part),
                None => Err(Failure::Broken("no bundle".into())),
            })
        });
        LEFT.set(part);
        status as u32
    }

    /// The part of the work that the last call left over.
    #[unsafe(no_mangle)]
    pub extern "C" fn left() -> f64 {
        LEFT.get()
    }

    /// After a trap: whether the call had used up its work.
    #[unsafe(no_mangle)]
    pub extern "C" fn used_up() -> bool {
        ph_quickjs::blocks::used_up()
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn output() -> *const u8 {
        BUFFER.with_borrow(|buffer| buffer.as_ptr())
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn output_size() -> usize {
        BUFFER.with_borrow(Vec::len)
    }
}
