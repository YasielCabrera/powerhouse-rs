//! The tokens whose signature this process checked already. A signature depends
//! only on the text of its token, so one check is enough. Nothing else about a
//! token is here: its end, its audience and the rights of its account are
//! checked for each request.
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    mem::take,
    sync::{LazyLock, Mutex, MutexGuard, PoisonError},
};

/// Each entry needs about 50 bytes.
const LIMIT: usize = 10_000;

/// The SHA-256 of the complete token.
pub(crate) type Name = [u8; 32];
pub(crate) fn name(token: &str) -> Name {
    Sha256::digest(token.as_bytes()).into()
}

/// Two halves. When the new one is full, it replaces the old one. So a token
/// that somebody uses stays, also if many others come.
#[derive(Default)]
pub(crate) struct Signed {
    new: HashMap<Name, i64>,
    old: HashMap<Name, i64>,
}
impl Signed {
    /// Whether the signature of this token is right.
    pub fn has(&mut self, name: &Name, now: i64) -> bool {
        if self.new.contains_key(name) {
            return true;
        }
        let Some(end) = self.old.remove(name) else {
            return false;
        };
        self.add(*name, end, now);
        true
    }
    /// Only for a token whose signature was checked. `end` is its last second.
    pub fn add(&mut self, name: Name, end: i64, now: i64) {
        if self.new.len() >= LIMIT / 2 {
            self.old = take(&mut self.new);
            self.old.retain(|_, end| *end > now);
        }
        self.new.insert(name, end);
    }
}

pub(crate) fn signed() -> MutexGuard<'static, Signed> {
    static SIGNED: LazyLock<Mutex<Signed>> = LazyLock::new(Mutex::default);
    SIGNED.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_tokens_never_need_more_places_than_the_limit() {
        const NOW: i64 = 1_800_000_000;
        let mut signed = Signed::default();
        let used = name("used");
        signed.add(used, NOW + 60, NOW);
        for n in 0..LIMIT * 3 {
            signed.add(name(&n.to_string()), NOW + 60, NOW);
            assert!(signed.new.len() + signed.old.len() <= LIMIT);
            if n % 1000 == 0 {
                assert!(signed.has(&used, NOW));
            }
        }
        assert!(!signed.has(&name("0"), NOW));
        // The ended ones leave first.
        for n in 0..LIMIT / 2 {
            signed.add(name(&format!("later {n}")), NOW + 120, NOW + 60);
        }
        assert!(signed.old.values().all(|end| *end > NOW + 60));
    }
}
