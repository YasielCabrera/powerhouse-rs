//! What a dialog or a page asks a server. The answer goes only to the one who
//! asked, and the question ends when nobody waits for it.
use crate::egui;
use anyhow::{Result, ensure};
use ph_runtime::Peer;
use ph_sync::SyncManager;
use ph_sync_graphql::{DriveInfo, Graphql, Refused};
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};
use tokio::{runtime::Handle, sync::oneshot, task::AbortHandle};

/// Work of another thread that a frame waits for.
pub(crate) struct Pending<T> {
    task: AbortHandle,
    answer: oneshot::Receiver<T>,
    value: Option<T>,
}
impl<T: Send + 'static> Pending<T> {
    /// The window draws a frame when the answer is there.
    pub fn new(
        executor: &Handle,
        ctx: &egui::Context,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Self {
        let (sender, answer) = oneshot::channel();
        let ctx = ctx.clone();
        let task = executor.spawn(async move {
            let _ = sender.send(work.await);
            ctx.request_repaint();
        });
        Self {
            task: task.abort_handle(),
            answer,
            value: None,
        }
    }
    pub fn get(&mut self) -> Option<&T> {
        if self.value.is_none() {
            self.value = self.answer.try_recv().ok();
        }
        self.value.as_ref()
    }
    pub fn take(&mut self) -> Option<T> {
        self.get();
        self.value.take()
    }
}
impl<T> Drop for Pending<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type Token = Arc<dyn Fn() -> Result<String> + Send + Sync>;
/// The connections of the account that is signed in now.
#[derive(Clone)]
pub(crate) struct Online {
    pub sync: SyncManager,
    /// The packages that the store of the account has installed.
    pub manager: ph_runtime::PackageManager,
    /// Only for a person who signed in, as in Connect.
    pub token: Option<Token>,
    /// The database of the account, if the store is a file of SQLite.
    pub database: Option<std::path::PathBuf>,
}
impl Online {
    pub fn new(ws: &crate::Workspace) -> Self {
        let runtime = &ws.runtime;
        let signed = crate::account::Account::from_runtime(runtime).signed_in();
        Self {
            sync: ws.sync.clone(),
            manager: runtime.manager.clone(),
            token: signed.then(|| Arc::new(runtime.token_provider(60, None)) as Token),
            database: runtime.config.sqlite_file(),
        }
    }
    /// The connection to a drive that a person adds. It has no ID of a drive
    /// before `find`.
    pub fn peer(&self, url: &str, drive: &str) -> Peer {
        let mut peer = Peer::new(&crate::workspace::peer_id(), url, drive);
        peer.authenticated = self.token.is_some();
        peer
    }
    /// The drive behind a link, or the message of Connect for the field.
    pub fn find(
        &self,
        url: &str,
    ) -> impl Future<Output = Result<DriveInfo, String>> + Send + use<> {
        let (url, token) = (url.to_owned(), self.token.clone());
        async move {
            let found = async {
                ensure!(
                    Graphql::is_drive_link(&url),
                    "This is not the link of a drive. It looks like https://example.com/d/my-drive"
                );
                let mut graph = Graphql::new(&url)?;
                if let Some(token) = token {
                    graph = graph.authenticated(move || token());
                }
                Ok(graph.discover_drive().await?.1)
            };
            found.await.map_err(|error| message(&url, &error))
        }
    }
}
/// A browser has the second text for a server that does not answer.
fn message(url: &str, error: &anyhow::Error) -> String {
    if let Some(refused) = refusal(error) {
        let status = refused.status;
        return format!("Failed to resolve drive info from {url}: HTTP {status}");
    }
    if ph_sync_graphql::is_outage(error) {
        return "Failed to fetch".into();
    }
    format!("{error:#}")
}
fn refusal(error: &anyhow::Error) -> Option<&Refused> {
    error.chain().find_map(|cause| cause.downcast_ref())
}
/// Whether the server does not permit this to the account. `isDriveAuthError`
/// of TypeScript has the same rule.
pub(crate) fn is_forbidden(error: &anyhow::Error) -> bool {
    refusal(error).is_some_and(|refused| {
        let text = refused.to_string();
        matches!(refused.status, 401 | 403)
            || text.contains("Forbidden: insufficient permissions")
            || text.contains("Forbidden: authentication required")
    })
}

/// What a server tells about itself.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct About {
    pub version: String,
    pub git_hash: String,
}
/// The page of the server next to the one that exchanges documents.
fn system(url: &str) -> Result<String> {
    let mut url = url::Url::parse(url)?;
    let start = url.path().strip_suffix("/graphql/r").unwrap_or_default();
    let path = format!("{start}/graphql/system");
    url.set_path(&path);
    Ok(url.into())
}
async fn about(peer: Peer) -> Result<About, String> {
    let ask = async {
        let graph = Graphql::for_peer(&system(&peer.url)?, peer.allow_insecure_http)?;
        let query = "{ system { version gitHash } }";
        graph.request(query, json!({}), "system").await
    };
    ask.await
        .map_err(|error: anyhow::Error| format!("{error:#}"))
}
struct Asked {
    answer: Pending<Result<About, String>>,
    /// The last frame that showed it.
    frame: u64,
}
/// The versions of the servers that a page or a dialog shows. It asks each
/// one once. After an error it asks again when a person opens the page again.
#[derive(Default)]
pub(crate) struct Servers(BTreeMap<String, Asked>);
impl Servers {
    pub fn about(
        &mut self,
        executor: &Handle,
        ctx: &egui::Context,
        peer: &Peer,
    ) -> Option<&Result<About, String>> {
        let frame = ctx.cumulative_frame_nr();
        let ask = || Asked {
            answer: Pending::new(executor, ctx, about(peer.clone())),
            frame,
        };
        let asked = self.0.entry(peer.url.clone()).or_insert_with(ask);
        let opened = frame > asked.frame + 1;
        if opened && matches!(asked.answer.get(), Some(Err(_))) {
            *asked = ask();
        }
        asked.frame = frame;
        asked.answer.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_version_of_a_server_is_next_to_its_exchange() -> Result<()> {
        for (url, wanted) in [
            ("https://a.test/graphql/r", "https://a.test/graphql/system"),
            (
                "https://a.test/x/graphql/r",
                "https://a.test/x/graphql/system",
            ),
            ("https://a.test/other", "https://a.test/graphql/system"),
        ] {
            assert_eq!(system(url)?, wanted);
        }
        Ok(())
    }
}
