//! The allocator keeps the memory that a start or a long scroll no longer
//! needs. The app gives it back to the system while the person does nothing.
use std::{sync::Arc, time::Duration};
use tokio::{runtime::Handle, sync::watch, time::timeout};

/// Without input for this time, the person does not scroll or type.
const PAUSE: Duration = Duration::from_secs(2);

/// True while there can be unused memory.
pub(crate) struct Unused(Arc<watch::Sender<bool>>);
impl Unused {
    /// A start leaves some. `give_back` runs on a thread of the `executor`.
    pub fn new(executor: &Handle, mut give_back: impl FnMut() + Send + 'static) -> Self {
        let due = Arc::new(watch::Sender::new(true));
        let this = Self(due.clone());
        let mut changes = due.subscribe();
        executor.spawn(async move {
            while changes.wait_for(|due| *due).await.is_ok() {
                while timeout(PAUSE, changes.changed()).await.is_ok() {}
                due.send_replace(false);
                give_back();
            }
        });
        this
    }
    /// This work can leave memory that nothing needs.
    pub fn expect(&self) {
        self.0.send_replace(true);
    }
    /// Wait for the next pause.
    pub fn postpone(&self) {
        self.0.send_if_modified(|due| *due);
    }
}

/// It takes less than a millisecond for the lists of 10,000 documents.
#[cfg(windows)]
pub(crate) fn give_back() {
    use windows_sys::Win32::System::{
        Memory::{HeapOptimizeResources, HeapSetInformation},
        SystemServices::{
            HEAP_OPTIMIZE_RESOURCES_CURRENT_VERSION, HEAP_OPTIMIZE_RESOURCES_INFORMATION,
        },
    };
    let all = std::ptr::null_mut();
    let information = HEAP_OPTIMIZE_RESOURCES_INFORMATION {
        Version: HEAP_OPTIMIZE_RESOURCES_CURRENT_VERSION,
        Flags: 0,
    };
    // SAFETY: the size belongs to the value, and the heaps lock themselves. An
    // error changes nothing.
    unsafe {
        HeapSetInformation(
            all,
            HeapOptimizeResources,
            (&raw const information).cast(),
            size_of_val(&information),
        )
    };
}
/// It takes one to four milliseconds for the lists of 10,000 documents.
/// In a program with another allocator, such as jemalloc, it does nothing. The
/// nightly check of the memory measures the real app.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) fn give_back() {
    // SAFETY: it has no conditions, and the allocator locks itself.
    unsafe { libc::malloc_trim(0) };
}
/// On macOS 26 `malloc_zone_pressure_relief` gives nothing back.
#[cfg(not(any(windows, all(target_os = "linux", target_env = "gnu"))))]
pub(crate) fn give_back() {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::time::sleep;

    #[tokio::test(start_paused = true)]
    async fn memory_goes_back_once_in_each_pause_and_never_during_input() {
        let times = Arc::new(AtomicUsize::new(0));
        let counter = times.clone();
        let count = move || {
            counter.fetch_add(1, SeqCst);
        };
        let unused = Unused::new(&Handle::current(), count);
        let long = 10 * PAUSE;
        sleep(long).await;
        assert_eq!(times.load(SeqCst), 1, "after the start");

        // Typing alone leaves nothing to give back.
        unused.postpone();
        sleep(long).await;
        assert_eq!(times.load(SeqCst), 1);

        let frame = Duration::from_millis(8);
        for _ in 0..2_000 {
            unused.expect();
            sleep(frame).await;
        }
        for _ in 0..2_000 {
            unused.postpone();
            sleep(frame).await;
        }
        assert_eq!(times.load(SeqCst), 1, "during the scroll and the typing");
        sleep(long).await;
        assert_eq!(times.load(SeqCst), 2, "after the scroll");
    }
}
