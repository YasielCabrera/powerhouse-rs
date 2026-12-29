//! A map for the few accounts that have a right on one document. A `BTreeMap`
//! reserves places for 11 entries, and most documents have one.
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, Visitor},
};
use std::{fmt, marker::PhantomData, slice};

/// Sorted by the key, without free places. As JSON it is an object with its keys
/// in this order.
#[derive(Clone, PartialEq, Eq)]
pub struct Few<V>(Vec<(String, V)>);

impl<V> Default for Few<V> {
    fn default() -> Self {
        Self(vec![])
    }
}
impl<V: fmt::Debug> fmt::Debug for Few<V> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_map().entries(self).finish()
    }
}
impl<V> Few<V> {
    fn place(&self, key: &str) -> Result<usize, usize> {
        self.0.binary_search_by(|(own, _)| own.as_str().cmp(key))
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn get(&self, key: &str) -> Option<&V> {
        self.place(key).ok().map(|place| &self.0[place].1)
    }
    pub fn contains_key(&self, key: &str) -> bool {
        self.place(key).is_ok()
    }
    /// The value that the key had before.
    pub fn insert(&mut self, key: String, value: V) -> Option<V> {
        match self.place(&key) {
            Ok(place) => Some(std::mem::replace(&mut self.0[place].1, value)),
            Err(place) => {
                self.0.reserve_exact(1);
                self.0.insert(place, (key, value));
                None
            }
        }
    }
    pub fn remove(&mut self, key: &str) -> Option<V> {
        let (_, value) = self.0.remove(self.place(key).ok()?);
        self.0.shrink_to_fit();
        Some(value)
    }
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.0.iter().map(|(_, value)| value)
    }
    pub fn iter(&self) -> Iter<'_, V> {
        self.into_iter()
    }
}

type Iter<'a, V> = std::iter::Map<slice::Iter<'a, (String, V)>, fn(&(String, V)) -> (&String, &V)>;
impl<'a, V> IntoIterator for &'a Few<V> {
    type Item = (&'a String, &'a V);
    type IntoIter = Iter<'a, V>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter().map(|(key, value)| (key, value))
    }
}

impl<V: Serialize> Serialize for Few<V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self)
    }
}
impl<'de, V: Deserialize<'de>> Deserialize<'de> for Few<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Entries<V>(PhantomData<V>);
        impl<'de, V: Deserialize<'de>> Visitor<'de> for Entries<V> {
            type Value = Few<V>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a map")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Few<V>, A::Error> {
                let mut all = vec![];
                while let Some(entry) = map.next_entry::<String, V>()? {
                    all.push(entry);
                }
                // As in any map, the last one of a repeated key counts.
                all.reverse();
                all.sort_by(|(a, _), (b, _)| a.cmp(b));
                all.dedup_by(|(next, _), (first, _)| next == first);
                all.shrink_to_fit();
                Ok(Few(all))
            }
        }
        deserializer.deserialize_map(Entries(PhantomData))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn it_behaves_as_a_map_and_has_no_free_places() {
        let mut few = Few::default();
        let mut map = BTreeMap::new();
        // Each key comes several times, in no order.
        for n in 0..3_000_u32 {
            let key = format!("0x{:03}", n * 7_919 % 1_009);
            if n % 3 == 2 {
                assert_eq!(few.remove(&key), map.remove(&key));
            } else {
                assert_eq!(few.insert(key.clone(), n), map.insert(key.clone(), n));
            }
            assert_eq!(few.get(&key), map.get(&key));
            assert_eq!(few.contains_key(&key), map.contains_key(&key));
            assert_eq!((few.len(), few.0.capacity()), (map.len(), map.len()));
        }
        assert!(few.iter().eq(&map) && few.values().eq(map.values()));
        let text = serde_json::to_string(&few).unwrap();
        assert_eq!(text, serde_json::to_string(&map).unwrap());
        let read: Few<u32> = serde_json::from_str(&text).unwrap();
        assert_eq!((read.0.capacity(), &read), (map.len(), &few));
        let mixed: Few<u32> = serde_json::from_str(r#"{"b":1,"a":2,"b":3}"#).unwrap();
        assert_eq!(serde_json::to_string(&mixed).unwrap(), r#"{"a":2,"b":3}"#);
        assert!(serde_json::from_str::<Few<u32>>("[]").is_err());
    }
}
