use crate::{in_runtime, spawn};
use std::{
    pin::Pin,
    task::{Context, Poll},
};

/// Do this work to its end, also if the caller goes away in the middle.
///
/// The work belongs to the caller as long as the caller waits, so it costs no
/// task. Only when the caller drops it after the first poll, the rest goes on in
/// a task of its own. That task has nothing of the task of the caller, so the
/// work must bring what it needs from there, such as its [`Holder`].
///
/// [`Holder`]: crate::duty::Holder
pub fn finish<F>(work: F) -> Finishing<F>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    Finishing {
        work: Some(Box::pin(work)),
        begun: false,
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
    begun: bool,
}
impl<F> Future for Finishing<F>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        self.begun = true;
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
        // At the end of a program there can be no runtime.
        if let Some(work) = self.work.take().filter(|_| self.begun && in_runtime()) {
            spawn(work);
        }
    }
}
