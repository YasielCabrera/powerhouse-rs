//! What an error report says, for both forms of the reporter. An event says
//! where something failed, never why: the text of an error can hold a token or
//! a part of a document. The log has that text beside the ID of the event.
use ph_reactor::Failure;
use ph_rt::time::Instant;
use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

/// A failure that repeats must not fill the quota of the service, or keep
/// another failure from being reported.
const PER_MINUTE: u32 = 60;
const SAME_PER_MINUTE: u32 = 10;

#[derive(Clone, Debug)]
pub(crate) struct Report {
    pub message: String,
    pub names: BTreeMap<String, String>,
}
impl Report {
    pub fn new(message: &str, kind: &str, tags: &[(&str, &str)]) -> Self {
        let tags = [("kind", kind)].into_iter().chain(tags.iter().copied());
        Self {
            message: message.to_owned(),
            names: tags.map(|(k, v)| (k.into(), v.into())).collect(),
        }
    }
    /// The server panicked at this place in its source.
    pub fn panic(place: &str) -> Self {
        Self::new("The server panicked", "panic", &[("place", place)])
    }
    /// None for a failure that is not reported.
    pub fn of(failure: &Failure<'_>) -> Option<Self> {
        Some(match *failure {
            Failure::Resolver {
                graph,
                package,
                parent,
                field,
            } => {
                let mut tags = vec![("subgraph", graph), ("type", parent), ("field", field)];
                tags.extend(package.map(|name| ("package", name)));
                let message = format!("The resolver of {parent}.{field} failed");
                Self::new(&message, "resolver", &tags)
            }
            Failure::Route { package } => {
                let message = format!("An HTTP route of {package} failed");
                Self::new(&message, "route", &[("package", package)])
            }
            Failure::Worker { package, part } => {
                let message = format!("A worker of {package} ended unexpectedly");
                Self::new(&message, "worker", &[("package", package), ("part", part)])
            }
            _ => return None,
        })
    }
    /// Events with the same names are one issue.
    pub fn group(&self) -> impl Iterator<Item = String> {
        self.names.values().cloned()
    }
}

pub(crate) struct Window {
    since: Instant,
    sent: u32,
    /// By the names in the event.
    same: HashMap<BTreeMap<String, String>, u32>,
}
impl Window {
    pub fn new() -> Self {
        Self {
            since: Instant::now(),
            sent: 0,
            same: HashMap::new(),
        }
    }
    pub fn admit(&mut self, names: &BTreeMap<String, String>) -> bool {
        if self.since.elapsed() >= Duration::from_secs(60) {
            *self = Self::new();
        }
        if self.sent == PER_MINUTE {
            return false;
        }
        let same = self.same.entry(names.clone()).or_default();
        if *same == SAME_PER_MINUTE {
            return false;
        }
        *same += 1;
        self.sent += 1;
        true
    }
}

/// A source path without the folders of the machine that built the server.
pub(crate) fn source(path: &str) -> String {
    let path = path.replace('\\', "/");
    for folder in ["/registry/src/", "/checkouts/", "/crates/"] {
        if let Some((_, rest)) = path.split_once(folder) {
            return rest.to_owned();
        }
    }
    if path.starts_with('/') || path.contains(':') {
        return path.rsplit('/').next().unwrap_or_default().to_owned();
    }
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_source_path_has_no_folder_of_a_person() {
        for (path, expected) in [
            ("crates/ph-api/src/http.rs", "crates/ph-api/src/http.rs"),
            ("/home/a/work/crates/ph-api/src/lib.rs", "ph-api/src/lib.rs"),
            (
                "/home/a/.cargo/registry/src/index-1/tokio-1/src/lib.rs",
                "index-1/tokio-1/src/lib.rs",
            ),
            (r"C:\Users\a\work\main.rs", "main.rs"),
            ("/home/a/main.rs", "main.rs"),
        ] {
            assert_eq!(source(path), expected);
        }
    }
    #[test]
    fn a_failure_that_repeats_leaves_room_for_others() {
        let mut window = Window::new();
        let mut admit = |name: String| window.admit(&BTreeMap::from([("field".into(), name)]));
        let first = (0..100).filter(|_| admit("first".into())).count();
        assert_eq!(first, SAME_PER_MINUTE as usize);
        let others = (0..100).filter(|n| admit(n.to_string())).count();
        assert_eq!(first + others, PER_MINUTE as usize);
    }
}
