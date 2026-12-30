use crate::{in_runtime, spawn};
use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll},
};

/// Do this work to its end, also if the caller goes away after the work called
/// [`Begun::note`]. Before that it ends with its caller, so a caller that gives
/// up leaves nothing behind that still waits.
///
/// The work belongs to the caller as long as the caller waits, so it costs no
/// task. Only when the caller drops it, the rest goes on in a task of its own.
/// That task has nothing of the task of the caller, so the work must bring what
/// it needs from there, such as its [`Holder`]. Nothing here limits how many of
/// them there are, so the work needs a limit before it begins.
///
/// [`Holder`]: crate::duty::Holder
pub fn finish<F>(work: impl FnOnce(Begun) -> F) -> Finishing<F>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    let begun = Begun::default();
    Finishing {
        work: Some(Box::pin(work(begun.clone()))),
        begun,
    }
}

/// Whether the work of [`finish`] did something that needs the rest of it.
#[derive(Clone, Debug, Default)]
pub struct Begun(Arc<AtomicBool>);
impl Begun {
    /// From here on the work goes on without its caller.
    pub fn note(&self) {
        self.0.store(true, SeqCst);
    }
}

/// See [`finish`].
#[must_use = "it does nothing until somebody waits for it"]
pub struct Finishing<F>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    /// None after its end.
    work: Option<Pin<Box<F>>>,
    begun: Begun,
}
impl<F> Future for Finishing<F>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        // Work that panics does not come back.
        let mut work = self.work.take().expect("this work has ended");
        let polled = work.as_mut().poll(context);
        if polled.is_pending() {
            self.work = Some(work);
        }
        polled
    }
}
impl<F> Drop for Finishing<F>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    fn drop(&mut self) {
        let begun = self.begun.0.load(SeqCst);
        // At the end of a program there can be no runtime.
        if let Some(work) = self.work.take().filter(|_| begun && in_runtime()) {
            spawn(work);
        }
    }
}
