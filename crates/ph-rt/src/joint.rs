use crate::spawn;
use std::{
    fmt,
    sync::{Arc, Mutex, PoisonError, Weak},
};
use tokio::sync::watch;

/// One look at a time for all who need its result, such as a read of the store.
///
/// A task of its own does the look, so nobody who waits has to have a task, and
/// a caller that goes away does not stop it. There is never more than one task,
/// however many callers come and go while the look is slow. Nothing stays of a
/// result after the last caller has it.
#[derive(Debug)]
pub struct Joint<T, E> {
    /// The task has the other end. It is gone as soon as the task ends.
    running: Mutex<Weak<Answer<T, E>>>,
}
type Answer<T, E> = watch::Sender<Option<Result<T, E>>>;

impl<T, E> Default for Joint<T, E> {
    fn default() -> Self {
        Self {
            running: Mutex::new(Weak::new()),
        }
    }
}
impl<T, E> Joint<T, E>
where
    T: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
{
    /// Wait for a look, and start one with `look` if none runs.
    ///
    /// A look that runs already began before this question. Its result counts
    /// only if it `covers` the question, and its error never does. After it the
    /// caller waits for the next look, together with all others who need one.
    /// A result of that one has to cover the question too, unless this caller
    /// started it.
    pub async fn ask<F>(
        &self,
        covers: impl Fn(&T) -> bool,
        look: impl Fn() -> F,
    ) -> Result<Result<T, E>, Stopped>
    where
        F: Work<Output = Result<T, E>>,
    {
        let mut is_older = true;
        loop {
            let (mut answer, is_mine) = self.join(&look);
            let result = match answer.wait_for(Option::is_some).await {
                Ok(result) => result.clone().ok_or(Stopped(())),
                Err(_) => Err(Stopped(())),
            };
            let counts = match &result {
                Ok(Ok(found)) => covers(found),
                _ => !is_older,
            };
            if is_mine || counts {
                return result;
            }
            is_older = false;
        }
    }
    /// The answer of the look that runs, and whether this call started it.
    fn join<F>(&self, look: impl Fn() -> F) -> (watch::Receiver<Option<Result<T, E>>>, bool)
    where
        F: Work<Output = Result<T, E>>,
    {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        // One with a result has ended, also if its task still exists.
        if let Some(answer) = running.upgrade().filter(|one| one.borrow().is_none()) {
            return (answer.subscribe(), false);
        }
        let (tell, answer) = watch::channel(None);
        let tell = Arc::new(tell);
        *running = Arc::downgrade(&tell);
        let look = look();
        spawn(async move {
            let result = look.await;
            tell.send_replace(Some(result));
        });
        (answer, true)
    }
}

/// What [`spawn`] takes. On WebAssembly it does not have to be `Send`.
#[cfg(not(target_arch = "wasm32"))]
pub trait Work: Future + Send + 'static {}
#[cfg(not(target_arch = "wasm32"))]
impl<F: Future + Send + 'static> Work for F {}
/// What [`spawn`] takes. On WebAssembly it does not have to be `Send`.
#[cfg(target_arch = "wasm32")]
pub trait Work: Future + 'static {}
#[cfg(target_arch = "wasm32")]
impl<F: Future + 'static> Work for F {}

/// The look of a [`Joint`] ended without a result, because it panicked or the
/// runtime ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stopped(());
impl fmt::Display for Stopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the work that several callers wait for ended without a result")
    }
}
impl std::error::Error for Stopped {}
