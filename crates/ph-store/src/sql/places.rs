//! Who gets the next connection of the pool.
//!
//! The pool alone would serve everybody in one line. Here each connection needs
//! a place first, and the places go to the work in the order of [`Kind`]:
//!
//! - One place is only for commits and leases, and they come first.
//! - Edits come next. A read gets its turn after a few of them.
//! - The reads and the edits each leave one more place to the other.
//! - Between callers, the one with the fewest places is next. No caller can
//!   have all places for reads, or all for edits.
//! - Only few places are for work that keeps one for long, such as an export.
//!   The rules above then divide the others.
//!
//! A pool with fewer connections than these rules need has only the order. Every
//! place comes back when its work ends, so somebody who waits for a place must
//! not have one. In this module that is so: a call of the store takes one place
//! for all its statements, and calls nothing outside meanwhile. Only an export
//! keeps its place between two calls.
use crate::share::{Kind, Share};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::sync::oneshot;

/// So many edits can pass a read that waits.
const PASSES: usize = 4;

/// One connection of the pool. Dropping it lets the next one in.
#[derive(Debug)]
pub struct Place {
    places: Arc<Places>,
    share: Share,
}
impl Drop for Place {
    fn drop(&mut self) {
        let next = {
            let mut state = self.places.state();
            state.leave(&self.share);
            state.next()
        };
        self.places.give(next);
    }
}

type Teller = oneshot::Sender<Place>;
/// Those with the same share, in their order.
#[derive(Debug, Default)]
struct Line {
    used: usize,
    /// When it got its last place, or came here. So equal ones take turns, and
    /// one that comes back again and again does not pass the others.
    last: u64,
    waits: VecDeque<Teller>,
}

#[derive(Debug, Default)]
struct State {
    /// The connections of the pool.
    size: usize,
    first: usize,
    edits: usize,
    reads: usize,
    long: usize,
    lines: HashMap<Share, Line>,
    turns: u64,
    passed: usize,
}
impl State {
    fn used(&mut self, kind: Kind) -> &mut usize {
        match kind {
            Kind::First => &mut self.first,
            Kind::Edit => &mut self.edits,
            Kind::Read => &mut self.reads,
            Kind::Long => &mut self.long,
        }
    }
    /// Whether the rules have a place for this now.
    fn fits(&self, share: &Share) -> bool {
        // What an export keeps is no part of the others for a long time.
        let size = self.size - self.long;
        let shared = self.edits + self.reads;
        if self.first + shared >= size {
            return false;
        }
        let used = match share.kind {
            Kind::First => return true,
            _ if shared >= size.saturating_sub(1).max(1) => return false,
            Kind::Long => return self.long < (self.size / 4).max(1),
            Kind::Edit => self.edits,
            Kind::Read => self.reads,
        };
        let part = size.saturating_sub(2).max(1);
        let own = self.lines.get(share).map_or(0, |line| line.used);
        used < part && own < (part - (part / 4).max(1)).max(1)
    }
    fn enter(&mut self, share: &Share) {
        self.turns += 1;
        let turn = self.turns;
        *self.used(share.kind) += 1;
        let line = self.lines.entry(share.clone()).or_default();
        line.used += 1;
        line.last = turn;
    }
    fn leave(&mut self, share: &Share) {
        *self.used(share.kind) -= 1;
        if let Some(line) = self.lines.get_mut(share) {
            line.used -= 1;
        }
    }
    /// The next one of these kinds that has a place.
    fn line(&self, kinds: &[Kind]) -> Option<Share> {
        let ready = self.lines.iter().filter(|(share, line)| {
            !line.waits.is_empty() && kinds.contains(&share.kind) && self.fits(share)
        });
        let next = ready.min_by_key(|(_, line)| (line.used, line.last));
        next.map(|(share, _)| share.clone())
    }
    /// All who can come in now. They have their places already.
    fn next(&mut self) -> Vec<(Share, Teller)> {
        let mut next = vec![];
        loop {
            self.lines.retain(|_, line| {
                // Their callers went away.
                while line.waits.front().is_some_and(Teller::is_closed) {
                    line.waits.pop_front();
                }
                line.used > 0 || !line.waits.is_empty()
            });
            let first = self.line(&[Kind::First]);
            let edit = self.line(&[Kind::Edit]);
            let read = self.line(&[Kind::Read, Kind::Long]);
            let share = match (first, edit, read) {
                (Some(first), ..) => first,
                (_, Some(_), Some(read)) if self.passed >= PASSES => {
                    self.passed = 0;
                    read
                }
                (_, Some(edit), read) => {
                    self.passed += usize::from(read.is_some());
                    edit
                }
                (_, None, Some(read)) => {
                    self.passed = 0;
                    read
                }
                (_, None, None) => return next,
            };
            let line = self.lines.get_mut(&share);
            let Some(teller) = line.and_then(|line| line.waits.pop_front()) else {
                return next;
            };
            self.enter(&share);
            next.push((share, teller));
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Places {
    state: Mutex<State>,
}
impl Places {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Nobody has the lock here, because the place of a caller that just went
    /// away comes back at once.
    fn give(self: &Arc<Self>, next: Vec<(Share, Teller)>) {
        for (share, teller) in next {
            let places = self.clone();
            drop(teller.send(Place { places, share }));
        }
    }
    /// A place of a pool with this size, if there is one now. Nobody waits for
    /// a place that is free, so this passes nobody.
    pub fn try_enter(self: &Arc<Self>, size: u32, share: &Share) -> Option<Place> {
        let mut state = self.state();
        state.size = size as usize;
        state.fits(share).then(|| {
            state.enter(share);
            Place {
                places: self.clone(),
                share: share.clone(),
            }
        })
    }
    /// A place, after those who come before. Dropping this leaves the line.
    pub async fn enter(self: &Arc<Self>, size: u32, share: Share) -> Place {
        loop {
            if let Some(place) = self.try_enter(size, &share) {
                return place;
            }
            let (teller, told) = oneshot::channel();
            let next = {
                let mut state = self.state();
                state.turns += 1;
                let new = Line {
                    last: state.turns,
                    ..Line::default()
                };
                let line = state.lines.entry(share.clone()).or_insert(new);
                line.waits.push_back(teller);
                // Somebody can have left since the look above.
                state.next()
            };
            self.give(next);
            // Nobody drops the teller of somebody who still waits.
            if let Ok(place) = told.await {
                return place;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        pin::Pin,
        task::{Context, Poll, Waker},
    };

    type Waiting = Pin<Box<dyn Future<Output = Place>>>;
    struct Pool(Arc<Places>, u32);
    impl Pool {
        fn new(size: u32) -> Self {
            Self(Arc::default(), size)
        }
        /// Asks for a place, and stands in the line if there is none now.
        fn ask(&self, share: Share) -> Result<Place, Waiting> {
            let places = self.0.clone();
            let size = self.1;
            let mut waiting: Waiting = Box::pin(async move { places.enter(size, share).await });
            now(&mut waiting).ok_or(waiting)
        }
        /// As many places as this work can have now.
        fn all(&self, share: impl Fn() -> Share) -> (Vec<Place>, Waiting) {
            let mut found = vec![];
            loop {
                match self.ask(share()) {
                    Ok(place) => found.push(place),
                    Err(waiting) => return (found, waiting),
                }
            }
        }
        fn is_empty(&self) -> bool {
            let state = self.0.state();
            let used = state.first + state.edits + state.reads + state.long;
            used == 0 && state.lines.values().all(|line| line.used == 0)
        }
    }
    fn now(waiting: &mut Waiting) -> Option<Place> {
        match waiting
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(place) => Some(place),
            Poll::Pending => None,
        }
    }

    #[test]
    fn a_caller_leaves_places_to_the_others() {
        for (size, own, all) in [
            (12, 8, 10),
            (8, 5, 6),
            (5, 2, 3),
            (4, 1, 2),
            (3, 1, 1),
            (2, 1, 1),
        ] {
            let pool = Pool::new(size);
            let (one, _waits) = pool.all(|| Share::reads("a"));
            assert_eq!(one.len(), own, "{size}");
            let (other, _waits) = pool.all(|| Share::reads("b"));
            assert_eq!(one.len() + other.len(), all, "{size}");
            // One place more is for edits, and the last one is for commits.
            let (edits, _waits) = pool.all(|| Share::edits("a"));
            assert_eq!(edits.len(), usize::from(size > 2), "{size}");
            assert!(pool.ask(Share::first()).is_ok(), "{size}");
        }
    }
    #[test]
    fn one_connection_goes_first_to_the_commits_and_then_to_the_edits() {
        let pool = Pool::new(1);
        let export = pool.ask(Share::long()).ok();
        let mut read = pool.ask(Share::reads("a")).err().unwrap();
        let mut edit = pool.ask(Share::edits("a")).err().unwrap();
        let mut commit = pool.ask(Share::first()).err().unwrap();
        drop(export);
        assert!(now(&mut edit).is_none() && now(&mut read).is_none());
        drop(now(&mut commit).unwrap());
        assert!(now(&mut read).is_none());
        drop(now(&mut edit).unwrap());
        drop(now(&mut read).unwrap());
        assert!(pool.is_empty());
    }
    #[test]
    fn callers_take_turns_and_a_read_does_not_wait_for_all_edits() {
        let pool = Pool::new(1);
        let mut held = pool.ask(Share::reads("a")).ok();
        let of_a = [(); 3].map(|()| pool.ask(Share::reads("a")).err().unwrap());
        let of_b = pool.ask(Share::reads("b")).err().unwrap();
        let edits = [(); 6].map(|()| pool.ask(Share::needed()).err().unwrap());
        let mut waits: Vec<_> = of_a.into_iter().map(|one| ("a", one)).collect();
        waits.push(("b", of_b));
        waits.extend(edits.into_iter().map(|one| ("edit", one)));
        let mut order = vec![];
        while !waits.is_empty() {
            drop(held.take());
            let ready = waits.iter_mut().enumerate();
            let mut ready = ready.filter_map(|(n, (_, one))| Some((n, now(one)?)));
            let (n, place) = ready.next().unwrap();
            assert!(ready.next().is_none());
            held = Some(place);
            order.push(waits.remove(n).0);
        }
        let edits = ["edit"; 4];
        // A caller that just came is behind each other one, but only once.
        assert_eq!(order[..5], [&edits[..], &["a"]].concat());
        assert_eq!(order[5..], ["edit", "edit", "b", "a", "a"]);
    }
    /// Twelve callers always have one read. Another one has four, and gets its
    /// turn as often as each of them.
    #[test]
    fn callers_that_come_back_do_not_pass_the_others() {
        let pool = Pool::new(8);
        let ask = |caller: usize| match caller {
            0 => pool.ask(Share::default()),
            n => pool.ask(Share::reads(&n.to_string())),
        };
        let callers = [0, 0, 0].into_iter().chain(0..=12);
        let (mut held, mut waits) = (VecDeque::new(), vec![]);
        for caller in callers {
            match ask(caller) {
                Ok(place) => held.push_back((caller, place)),
                Err(wait) => waits.push((caller, wait)),
            }
        }
        let mut served = [0; 13];
        for _ in 0..1300 {
            let (caller, place) = held.pop_front().unwrap();
            served[caller] += 1;
            drop(place);
            match ask(caller) {
                Ok(place) => held.push_back((caller, place)),
                Err(wait) => waits.push((caller, wait)),
            }
            let mut n = 0;
            while n < waits.len() {
                match now(&mut waits[n].1) {
                    Some(place) => held.push_back((waits.remove(n).0, place)),
                    None => n += 1,
                }
            }
        }
        assert!(served.iter().all(|times| *times >= 90), "{served:?}");
    }
    #[test]
    fn an_export_keeps_no_part_of_the_others() {
        let pool = Pool::new(8);
        let (exports, _waits) = pool.all(Share::long);
        assert_eq!(exports.len(), 2);
        // The rules divide the other six.
        let (reads, _waits) = pool.all(|| Share::reads("a"));
        assert_eq!(reads.len(), 3);
        assert!(pool.ask(Share::edits("a")).is_ok());
    }
    #[test]
    fn a_caller_that_goes_away_loses_no_place() {
        let pool = Pool::new(1);
        let held = pool.ask(Share::reads("a")).ok();
        let gone = pool.ask(Share::reads("a")).err();
        let told = pool.ask(Share::reads("b")).err();
        let mut last = pool.ask(Share::reads("c")).err().unwrap();
        // One before its turn, and one that has its place and does not know.
        drop(gone);
        drop(held);
        assert!(now(&mut last).is_none());
        drop(told);
        drop(now(&mut last).unwrap());
        assert!(pool.is_empty());
    }
}
