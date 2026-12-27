//! Work with models that run far away.
//!
//! The reducer of a model is a function without `await`, and so is the work
//! that calls it. A model on another computer therefore answers from a script:
//! it has the answers that arrived, and notes each call that has none. The work
//! then ends without a result, its caller asks for the answers, and the same
//! work starts again. It must give the same calls each time, and it may change
//! nothing outside before its last run.
use crate::Result;
use std::{any::Any, cell::RefCell, pin::Pin};

/// Waits for the answers of a script.
pub type Answers<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// The calls and the answers of one distant host.
pub trait Script: Any + Send {
    /// The work starts again, so the next call is the first one.
    fn begin(&mut self);
    /// Whether the work made a call that has no answer.
    fn asks(&self) -> bool;
    /// Get at least the first answer that is missing.
    fn ask(&mut self) -> Answers<'_>;
}

/// The scripts of one piece of work.
#[derive(Default)]
pub struct Run {
    scripts: Vec<(usize, Box<dyn Script>)>,
}

thread_local! {
    static RUN: RefCell<Option<Run>> = const { RefCell::new(None) };
}

/// Puts the outer run back, also after a panic.
struct Inside<'a> {
    run: &'a mut Run,
    outer: Option<Run>,
}
impl<'a> Inside<'a> {
    fn enter(run: &'a mut Run) -> Self {
        let own = std::mem::take(run);
        let outer = RUN.with_borrow_mut(|now| now.replace(own));
        Self { run, outer }
    }
}
impl Drop for Inside<'_> {
    fn drop(&mut self) {
        let outer = self.outer.take();
        if let Some(own) = RUN.with_borrow_mut(|now| std::mem::replace(now, outer)) {
            *self.run = own;
        }
    }
}

impl Run {
    /// Start the scripts again. Call it before the work begins anew.
    pub fn begin(&mut self) {
        for (_, script) in &mut self.scripts {
            script.begin();
        }
    }
    /// Do a part of the work. Its result counts only if nothing [asks](Self::asks)
    /// afterwards.
    pub fn go<T>(&mut self, work: impl FnOnce() -> T) -> T {
        let _inside = Inside::enter(self);
        work()
    }
    /// Whether an answer is missing.
    pub fn asks(&self) -> bool {
        self.scripts.iter().any(|(_, script)| script.asks())
    }
    /// Wait for answers. After an error, the work cannot go on now.
    pub async fn ask(&mut self) -> Result<()> {
        for (_, script) in &mut self.scripts {
            if script.asks() {
                script.ask().await?;
            }
        }
        Ok(())
    }
    /// Do the work until it has every answer.
    pub async fn complete<T>(work: impl Fn() -> Result<T>) -> Result<T> {
        let mut run = Self::default();
        loop {
            run.begin();
            let result = run.go(&work);
            if !run.asks() {
                return result;
            }
            run.ask().await?;
        }
    }
    /// The script of a host in the work that runs on this thread. `host` is a
    /// number that no other host has. `None` if nobody waits for the answers,
    /// or if the script of another host asks already.
    pub fn with<S: Script, T>(
        host: usize,
        new: impl FnOnce() -> S,
        play: impl FnOnce(&mut S) -> T,
    ) -> Option<T> {
        RUN.with_borrow_mut(|run| {
            let scripts = &mut run.as_mut()?.scripts;
            let found = scripts.iter().position(|(other, _)| *other == host);
            let others = scripts.iter().filter(|(other, _)| *other != host);
            if others.into_iter().any(|(_, script)| script.asks()) {
                return None;
            }
            let place = found.unwrap_or_else(|| {
                scripts.push((host, Box::new(new())));
                scripts.len() - 1
            });
            let script: &mut dyn Any = scripts[place].1.as_mut();
            script.downcast_mut().map(play)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ModelError;

    /// Answers a number with its double, one call at a time.
    #[derive(Default)]
    struct Doubles {
        answers: Vec<u32>,
        next: usize,
        open: Option<u32>,
        asked: usize,
    }
    impl Script for Doubles {
        fn begin(&mut self) {
            self.next = 0;
        }
        fn asks(&self) -> bool {
            self.open.is_some()
        }
        fn ask(&mut self) -> Answers<'_> {
            self.asked += 1;
            self.answers.extend(self.open.take().map(|n| n * 2));
            Box::pin(async { Ok(()) })
        }
    }
    fn double(host: usize, n: u32) -> Result<u32> {
        let missing = || ModelError::Unavailable("no answer".into());
        let answer = Run::with(host, Doubles::default, |script| {
            let answer = script.answers.get(script.next).copied();
            script.next += 1;
            if answer.is_none() && script.open.is_none() {
                script.open = Some(n);
            }
            answer
        });
        answer.flatten().ok_or_else(missing)
    }

    #[test]
    fn the_work_runs_until_it_has_each_answer() {
        let runs = std::cell::Cell::new(0);
        let work = || {
            runs.set(runs.get() + 1);
            let first = double(1, 3)?;
            double(2, first)
        };
        let done = Run::complete(work);
        assert_eq!(futures_now(done), Ok(12));
        assert_eq!(runs.get(), 3);
        assert!(double(1, 3).is_err(), "nobody waits for this answer");
    }

    /// None of these futures waits.
    fn futures_now<T>(future: impl Future<Output = T>) -> T {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        match std::pin::pin!(future).poll(&mut context) {
            std::task::Poll::Ready(value) => value,
            std::task::Poll::Pending => panic!("it waits"),
        }
    }
}
