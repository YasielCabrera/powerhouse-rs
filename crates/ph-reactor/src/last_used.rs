//! The values that somebody used last, up to a limit.
use std::collections::HashMap;

/// A cache that never holds more than its limit. Each value has a size, so one
/// long list counts as much as many short ones.
pub struct LastUsed<T> {
    limit: usize,
    size: usize,
    /// Moves with each use.
    clock: u64,
    values: HashMap<String, Kept<T>>,
}
struct Kept<T> {
    value: T,
    size: usize,
    used: u64,
}
impl<T> LastUsed<T> {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            size: 0,
            clock: 0,
            values: HashMap::new(),
        }
    }
    pub fn get(&mut self, key: &str) -> Option<&mut T> {
        self.clock += 1;
        let kept = self.values.get_mut(key)?;
        kept.used = self.clock;
        Some(&mut kept.value)
    }
    /// A value above the limit is not kept.
    pub fn insert(&mut self, key: &str, value: T, size: usize) {
        self.remove(key);
        if size > self.limit {
            return;
        }
        if self.size + size > self.limit {
            self.shrink(size);
        }
        self.size += size;
        self.clock += 1;
        let used = self.clock;
        let kept = Kept { value, size, used };
        self.values.insert(key.to_owned(), kept);
    }
    /// Make room for this size. It removes a quarter more, so that not every
    /// insertion has to look for the oldest value.
    fn shrink(&mut self, needed: usize) {
        let goal = (self.limit - needed).min(self.limit - self.limit / 4);
        let mut uses: Vec<_> = self.values.values().map(|k| (k.used, k.size)).collect();
        uses.sort_unstable();
        let mut last = 0;
        for (used, size) in uses {
            if self.size <= goal {
                break;
            }
            self.size -= size;
            last = used;
        }
        self.values.retain(|_, kept| kept.used > last);
    }
    pub fn remove(&mut self, key: &str) {
        if let Some(kept) = self.values.remove(key) {
            self.size -= kept.size;
        }
    }
    pub fn clear(&mut self) {
        self.values.clear();
        self.size = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_values_that_nobody_used_go_first() {
        let mut recent = LastUsed::new(8);
        for n in 0..8 {
            recent.insert(&n.to_string(), n, 1);
        }
        assert_eq!(recent.get("0"), Some(&mut 0));
        recent.insert("8", 8, 1);
        assert_eq!(recent.get("0"), Some(&mut 0));
        assert_eq!(recent.get("8"), Some(&mut 8));
        assert_eq!(recent.get("1"), None);
        assert!(recent.values.len() <= 8);
    }
    #[test]
    fn the_size_never_passes_the_limit() {
        let mut recent = LastUsed::new(8);
        for n in 0..100_usize {
            recent.insert(&(n % 13).to_string(), n, n % 9);
            let size: usize = recent.values.values().map(|kept| kept.size).sum();
            assert_eq!(size, recent.size);
            assert!(size <= 8);
        }
        recent.insert("large", 1, 9);
        assert_eq!(recent.get("large"), None);
        recent.clear();
        recent.insert("large", 1, 8);
        assert_eq!(recent.get("large"), Some(&mut 1));
    }
}
