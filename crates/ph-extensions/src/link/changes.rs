//! Tell a process about the changes of analytics that other processes make.
//! It names the paths that it watches, and it gets no other changes.
use super::*;
use futures::StreamExt;
use ph_api::Change;
use std::{
    collections::BTreeSet,
    sync::{Mutex as StdMutex, MutexGuard, PoisonError},
};

/// What one process watches.
#[derive(Default)]
pub(crate) struct Watched(StdMutex<State>);
#[derive(Default)]
struct State {
    /// The name of the process in its own changes. It already knows these.
    origin: Option<String>,
    paths: BTreeSet<String>,
}
fn segments(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').filter(|part| !part.is_empty())
}
/// The rule of TypeScript: a path shows the changes below it, and a segment
/// that is `*` or begins with `*:` stands for any other.
fn shows(watched: &str, changed: &str) -> bool {
    let mut changed = segments(changed).peekable();
    let mut watched = segments(watched).peekable();
    if watched.peek().is_none() {
        return changed.peek().is_none();
    }
    watched.all(|part| {
        let other = changed.next();
        other.is_some_and(|other| part == other || part == "*" || part.starts_with("*:"))
    })
}
impl Watched {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The process has the first or no more listeners for a path.
    pub fn update(&self, packet: &Value) -> Result<()> {
        let path = packet["path"].as_str().context("missing path")?.to_owned();
        let mut state = self.state();
        state.origin = packet["origin"].as_str().map(str::to_owned);
        match packet["on"].as_bool().context("invalid watch")? {
            true => state.paths.insert(path),
            false => state.paths.remove(&path),
        };
        Ok(())
    }
    pub fn paths(&self) -> usize {
        self.state().paths.len()
    }
    /// Whether the process listens to anything.
    #[cfg(feature = "native")]
    pub fn any(&self) -> bool {
        !self.state().paths.is_empty()
    }
    /// The changed paths that the process has to hear about.
    fn select(&self, change: Change) -> Vec<String> {
        let state = self.state();
        match change {
            Change::At { origin, .. } if origin.is_some() && origin == state.origin => vec![],
            Change::At { path, .. } if state.paths.iter().any(|w| shows(w, &path)) => vec![path],
            Change::At { .. } => vec![],
            // Any of them can have changed.
            Change::Missed => state.paths.iter().cloned().collect(),
        }
    }
}

/// Run until the process ends. A process that is busy delays only itself.
pub(super) fn forward(connection: &Arc<Connection>, host: &ph_api::Host, limit: Duration) {
    let Some(mut changes) = host.changes("analytics") else {
        return;
    };
    let ended = connection.ended();
    let watched = connection.watched();
    let connection = Arc::downgrade(connection);
    ph_rt::spawn(async move {
        loop {
            let change = tokio::select! {
                _ = ended.cancelled() => return,
                change = changes.next() => change,
            };
            let Some(change) = change else { return };
            let sources = watched.select(change);
            if sources.is_empty() {
                continue;
            }
            let Some(connection) = connection.upgrade() else {
                return;
            };
            let request = json!({"method":"changed","sources":sources});
            let notice = async {
                let _turn = connection.turn().await?;
                connection.exchange(request, None, false, None).await
            };
            let failure = match ph_rt::time::timeout(limit, notice).await {
                Ok(Ok(_)) => continue,
                Ok(Err(error)) => format!("{error:#}"),
                Err(_) => "it did not answer in time".into(),
            };
            if connection.alive() {
                let package = connection.package();
                tracing::warn!(
                    package,
                    "a change of analytics did not reach the package: {failure}"
                );
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_gets_only_what_it_watches() -> Result<()> {
        for (watched, changed, expected) in [
            ("/a/b", "a/b", true),
            ("/a/b", "a/b/c", true),
            ("/a/b", "a", false),
            ("/a/b", "a/bc", false),
            ("/a/*", "a/b/c", true),
            ("/a/*", "a", false),
            ("/*:any/b", "a/b", true),
            ("/*/b", "a/c", false),
            ("/", "a", false),
            ("/", "/", true),
        ] {
            assert_eq!(shows(watched, changed), expected, "{watched} {changed}");
        }
        let watched = Watched::default();
        let packet = |path: &str, on| json!({"path": path, "on": on, "origin": "me"});
        let by = |origin: Option<&str>| Change::At {
            path: "a/b".into(),
            origin: origin.map(str::to_owned),
        };
        assert!(watched.select(by(None)).is_empty());
        watched.update(&packet("/a", true))?;
        watched.update(&packet("/c", true))?;
        assert_eq!(watched.select(by(None)), ["a/b"]);
        assert_eq!(watched.select(by(Some("other"))), ["a/b"]);
        assert!(watched.select(by(Some("me"))).is_empty());
        assert_eq!(watched.select(Change::Missed), ["/a", "/c"]);
        watched.update(&packet("/a", false))?;
        assert!(watched.select(by(None)).is_empty());
        Ok(())
    }
}
