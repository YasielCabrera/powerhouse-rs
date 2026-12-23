//! Where documents, collections and jobs are. A route is only a hint: every
//! write asks its backend first.
use crate::{DocumentKey, Options, Result, Route, cap};
use lru::LruCache;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

#[derive(Clone)]
pub(crate) struct Learned {
    pub backend: String,
    pub expires: Option<Instant>,
}
impl Learned {
    fn is_fresh(&self) -> bool {
        self.expires.is_none_or(|end| Instant::now() < end)
    }
}

pub(crate) struct Table {
    /// Another backend accepted what the known one refused.
    corrected: LruCache<String, String>,
    /// Placements that the application made while it ran.
    runtime: BTreeMap<String, String>,
    learned: LruCache<String, Learned>,
    documents: LruCache<String, Learned>,
    pub jobs: LruCache<String, String>,
    /// A backend that proved to hold a document, by backend and document.
    owned: LruCache<(String, String), ()>,
}

impl Table {
    pub fn new(options: &Options) -> Result<Self> {
        let documents = cap(options.document_capacity)?;
        let mut table = Self {
            corrected: LruCache::new(documents),
            runtime: BTreeMap::new(),
            learned: LruCache::new(documents),
            documents: LruCache::new(documents),
            jobs: LruCache::new(cap(options.job_capacity)?),
            owned: LruCache::new(documents),
        };
        table.seed(options);
        Ok(table)
    }
    fn seed(&mut self, options: &Options) {
        for (id, backend) in &options.documents {
            let route = Learned {
                backend: backend.clone(),
                expires: None,
            };
            self.documents
                .put(DocumentKey::main(id).storage_key(), route);
        }
    }

    /// A placement changes where the documents of the drive belong, and the
    /// table does not know which ones these are. So it forgets all of them.
    pub fn place(&mut self, key: &str, backend: Option<&str>, options: &Options) {
        match backend {
            Some(name) => self.runtime.insert(key.into(), name.into()),
            None => self.runtime.remove(key),
        };
        self.corrected.pop(key);
        self.learned.pop(key);
        self.documents.clear();
        self.seed(options);
    }
    pub fn known(
        &mut self,
        key: &str,
        configured: Option<&String>,
        excluded: &BTreeSet<String>,
    ) -> Option<Route> {
        let runtime = self.runtime.get(key).cloned();
        let learned = fresh(&mut self.learned, key);
        let layers = [
            (self.corrected.get(key).cloned(), "corrected"),
            (runtime.clone(), "override"),
            (configured.cloned(), "override"),
            (learned.map(|route| route.backend.clone()), "learned"),
        ];
        let mut usable = layers
            .into_iter()
            .filter_map(|(name, source)| Some((name?, source)))
            .filter(|(name, _)| !excluded.contains(name));
        let (backend, source) = usable.next()?;
        Some(Route {
            backend,
            source: source.into(),
            configured: runtime,
        })
    }
    /// When a learned route of this collection ends.
    pub fn expiry(&mut self, key: &str) -> Option<Instant> {
        self.learned.get(key)?.expires
    }
    pub fn correct(&mut self, key: &str, backend: &str) {
        self.corrected.put(key.into(), backend.into());
    }
    pub fn learn(&mut self, key: &str, backend: &str, expires: Option<Instant>) {
        remember(&mut self.learned, key, backend, expires);
    }
    pub fn forget_collection(&mut self, key: &str) {
        self.corrected.pop(key);
        self.learned.pop(key);
        self.runtime.remove(key);
    }
    /// A backend refused this collection, so only a placement may still name it.
    pub fn refused_collection(&mut self, key: &str, backend: &str) {
        if self.corrected.get(key).is_some_and(|name| name == backend) {
            self.corrected.pop(key);
        }
        if self.learned.get(key).is_some_and(|r| r.backend == backend) {
            self.learned.pop(key);
        }
    }

    pub fn document(&mut self, key: &str) -> Option<String> {
        fresh(&mut self.documents, key).map(|route| route.backend)
    }
    /// The backend of the earlier route, also of an expired one.
    pub fn remember(
        &mut self,
        key: &str,
        backend: &str,
        expires: Option<Instant>,
    ) -> Option<String> {
        remember(&mut self.documents, key, backend, expires)
    }
    pub fn forget_document(&mut self, key: &str) {
        self.documents.pop(key);
        let proven = self.owned.iter().filter(|((_, id), _)| id == key);
        for entry in proven.map(|(entry, _)| entry.clone()).collect::<Vec<_>>() {
            self.owned.pop(&entry);
        }
    }
    pub fn owns(&mut self, backend: &str, key: &str) -> bool {
        self.owned.get(&(backend.into(), key.into())).is_some()
    }
    pub fn proven(&mut self, backend: &str, key: &str) {
        self.owned.put((backend.into(), key.into()), ());
    }

    pub fn documents(&self) -> impl Iterator<Item = (&String, &String)> {
        let fresh = self.documents.iter().filter(|(_, route)| route.is_fresh());
        fresh.map(|(key, route)| (key, &route.backend))
    }
    /// The collections that this table knows.
    pub fn collections(&self) -> BTreeSet<String> {
        let learned = self.learned.iter().map(|(key, _)| key);
        let corrected = self.corrected.iter().map(|(key, _)| key);
        let keys = learned.chain(corrected).chain(self.runtime.keys());
        keys.cloned().collect()
    }
}

/// A lookup drops a route after its end, so that the backends are asked again.
fn fresh(routes: &mut LruCache<String, Learned>, key: &str) -> Option<Learned> {
    if !routes.get(key)?.is_fresh() {
        routes.pop(key);
        return None;
    }
    routes.get(key).cloned()
}
/// A route that already names this backend keeps its end, also when it passed
/// during the operation. An answer of the backend proves that it holds the
/// document, not that it is the right one.
fn remember(
    routes: &mut LruCache<String, Learned>,
    key: &str,
    backend: &str,
    expires: Option<Instant>,
) -> Option<String> {
    let previous = routes.get(key).cloned();
    if previous
        .as_ref()
        .is_none_or(|route| route.backend != backend)
    {
        let route = Learned {
            backend: backend.into(),
            expires,
        };
        routes.put(key.into(), route);
    }
    previous.map(|route| route.backend)
}
