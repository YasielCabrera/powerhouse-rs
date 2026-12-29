//! What the log says about a refusal of a peer.
use anyhow::{Result, bail};
use async_trait::async_trait;
use ph_sdk::{Reactor, Subject};
use ph_sync::{Envelope, LocalPeer, Page, Poll, Remote, SyncManager, Touch, Touched, Transport};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

/// Collects the log of the test.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Log {
    fn write(&mut self, part: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend(part);
        Ok(part.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Refuses each push, with secrets in the text.
struct Refuses(LocalPeer);
#[async_trait]
impl Transport for Refuses {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.0.poll(input).await
    }
    async fn push(&self, _: &[Envelope], _: Option<String>) -> Result<bool> {
        bail!(
            "Forbidden: no access with Bearer zq7zq7zq7.def-123 at http://a:zq7zq7zq7@c/r?jwt=zq7zq7zq7"
        )
    }
}

#[tokio::test]
async fn the_log_of_a_refused_push_has_the_reason_without_the_token() -> Result<()> {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    let host = Reactor::builder(ph_examples::registry()?).build()?;
    let server = SyncManager::new(host.clone());
    let hub = ph_sdk::Client::from(host)
        .create_named(ph_examples::DRIVE, "Hub")
        .await?
        .key();
    let reactor = Reactor::builder(ph_examples::registry()?).build()?;
    let sync = SyncManager::new(reactor.clone());
    let remote = Remote::drive("laptop", &hub.document_id);
    let peer = Refuses(server.peer(Subject::default()));
    let time = Duration::from_secs(20);
    sync.sync(&remote, &peer, time).await?;
    ph_sdk::Client::from(reactor).rename(&hub, "Mine").await?;
    sync.sync(&remote, &peer, time).await?;

    let text = String::from_utf8(log.0.lock().unwrap().clone())?;
    assert!(text.contains("no access with Bearer"), "{text}");
    assert!(!text.contains("zq7zq7zq7"), "{text}");
    Ok(())
}
