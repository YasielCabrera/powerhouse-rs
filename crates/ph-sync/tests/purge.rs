use anyhow::Result;
use ph_reactor::{PurgeOptions, Reactor, Subject, validate_marker};
use ph_sdk::{Client, GLOBAL, Propagation};
use ph_sync::{LocalPeer, Remote, Role, SyncManager};
use std::{sync::Mutex, time::Duration};
const LIMIT: Duration = Duration::from_secs(6);
fn node() -> Result<(Client, SyncManager)> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    Ok((Client::new(r.clone()), SyncManager::new(r)))
}
/// The channel of each peer, its state and whether it refused.
fn states(peers: Vec<ph_sync::Unconfirmed>) -> Vec<(String, &'static str, bool)> {
    let peers = peers.into_iter();
    peers.map(|p| (p.channel, p.state, p.refused)).collect()
}

#[tokio::test]
async fn negotiated_marker_releases_a_hold_scrubs_every_copy_and_prevents_revival() -> Result<()> {
    let (a, hub) = node()?;
    let (b, old) = node()?;
    let source = hub.peer(Subject::default());
    let drive = a.create_named(ph_examples::DRIVE, "drive").await?;
    let file = a
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Private file", None)
        .await?;
    let id = &file.header.id;
    a.apply(
        &file.key(),
        ph_sdk::Action::new("SET_GOAL", serde_json::json!({"goal":"do not retain"})),
    )
    .await?;
    let remote = Remote::drive("erase", &drive.header.id);
    old.sync(&remote, &source, LIMIT).await?;
    assert_eq!(
        b.read().require(&file.key()).await?.state[GLOBAL]["goal"],
        "do not retain"
    );
    let stale = b
        .read()
        .operations(&file.key(), &Default::default())
        .await?;
    assert!(a.reactor().purge(id).await.is_err());
    a.delete(&file.key(), Propagation::Orphan).await?;
    let options = PurgeOptions {
        max_operations: 1,
        ..Default::default()
    };
    assert!(a.reactor().purge_with(id, options.clone()).await.is_err());
    let record = a
        .reactor()
        .purge_with(
            id,
            PurgeOptions {
                allow_large: true,
                ..options
            },
        )
        .await?;
    validate_marker(id, &record.marker)?;
    assert!(record.collections.contains(&drive.header.id));
    assert!(
        !serde_json::to_string(&a.reactor().store().export().await?)?.contains("do not retain")
    );
    old.sync(&remote, &source, LIMIT).await?;
    let channel = hub.load(Role::Serve, "erase").await?;
    let holds = hub.holds_of(&channel).await?;
    assert_eq!((holds.len(), &holds[0].document_id), (1, id));
    assert_eq!(holds[0].reason.protocol, "document-purge");
    assert!(b.read().get(&file.key()).await?.is_some());
    assert_eq!(
        states(hub.marker_pending(id).await?),
        [("serve:erase".into(), "held", false)]
    );
    let new = old.with_purge_authorities([a.reactor().identity().did().into()])?;
    let result = new.sync(&remote, &source, LIMIT).await?;
    assert_eq!(result.received, 1);
    assert!(b.reactor().store().is_purged(id).await?);
    assert!(b.read().get(&file.key()).await?.is_none());
    assert_eq!(b.reactor().marker(id).await?.unwrap().marker, record.marker);
    assert!(
        !serde_json::to_string(&b.reactor().store().export().await?)?.contains("do not retain")
    );
    assert!(hub.marker_pending(id).await?.is_empty());
    assert!(b.reactor().ingest("stale", &stale).await.is_err());
    assert_eq!(new.sync(&remote, &source, LIMIT).await?.received, 0);

    let (c, fresh) = node()?;
    let fresh = fresh.with_purge_authorities([a.reactor().identity().did().into()])?;
    fresh
        .sync(&Remote::drive("cold", &drive.header.id), &source, LIMIT)
        .await?;
    assert!(c.reactor().store().is_purged(id).await?);
    assert!(c.reactor().history(&file.key()).await?.streams.is_empty());
    assert!(c.read().get(&file.key()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn wrong_authority_never_deletes_a_live_replica_or_counts_as_verified_delivery() -> Result<()>
{
    let (a, hub) = node()?;
    let (b, target) = node()?;
    let hub = hub.with_purge_authorities([b.reactor().identity().did().into()])?;
    let peer = hub.peer(Subject::default());
    let target = target.with_purge_authorities([b.reactor().identity().did().into()])?;
    let doc = a.create_named(ph_examples::DRIVE, "shared").await?;
    let id = &doc.header.id;
    let remote = Remote::drive("peer", id);
    target.sync(&remote, &peer, LIMIT).await?;
    a.delete(&doc.key(), Propagation::Orphan).await?;
    a.reactor().purge(id).await?;
    let result = target.sync(&remote, &peer, LIMIT).await?;
    assert_eq!(result.rejected, 1);
    assert!(b.read().get(&doc.key()).await?.is_some());
    assert!(!b.reactor().store().is_purged(id).await?);
    let refused = states(hub.marker_pending(id).await?);
    assert_eq!(refused.len(), 1);
    assert!(refused[0].0 == "serve:peer" && refused[0].2);
    assert!(
        hub.load(Role::Serve, "peer")
            .await?
            .marker_refusals
            .contains(id)
    );
    assert_eq!(
        target.load(Role::Request, "peer").await?.dead_letters[0].error_type,
        "MARKER_REFUSED"
    );
    Ok(())
}

#[tokio::test]
async fn push_to_a_trusted_peer_and_hold_while_offline() -> Result<()> {
    let (a, hub) = node()?;
    let (b, client) = node()?;
    let hub = hub.with_purge_authorities([b.reactor().identity().did().into()])?;
    let peer = hub.peer(Subject::default());
    let doc = a.create_named(ph_examples::DRIVE, "shared").await?;
    let remote = Remote::drive("offline", &doc.header.id);
    client.sync(&remote, &peer, LIMIT).await?;
    b.delete(&doc.key(), Propagation::Orphan).await?;
    b.reactor().purge(&doc.header.id).await?;
    assert_eq!(
        states(client.marker_pending(&doc.header.id).await?),
        [("request:offline".into(), "connected", false)]
    );
    let exchange = client.sync(&remote, &peer, LIMIT).await?;
    assert_eq!(exchange.pushed, 1);
    assert!(client.marker_pending(&doc.header.id).await?.is_empty());
    assert!(a.reactor().store().is_purged(&doc.header.id).await?);
    Ok(())
}

/// How many refusals each poll has.
struct Polls(LocalPeer, Mutex<Vec<usize>>);
#[async_trait::async_trait]
impl ph_sync::Transport for Polls {
    async fn touch(&self, input: ph_sync::Touch) -> Result<ph_sync::Touched> {
        self.0.touch(input).await
    }
    async fn push(&self, page: &[ph_sync::Envelope], revision: Option<String>) -> Result<bool> {
        self.0.push(page, revision).await
    }
    async fn poll(&self, input: ph_sync::Poll) -> Result<ph_sync::Page> {
        let refusals = input.refusals.as_ref().map_or(0, Vec::len);
        self.1.lock().unwrap().push(refusals);
        self.0.poll(input).await
    }
}

/// A TypeScript server reads the first 100 of a poll and drops the others.
#[tokio::test]
async fn a_poll_has_no_more_refusals_than_typescript_reads() -> Result<()> {
    let (a, hub) = node()?;
    let (b, client) = node()?;
    let drive = a.create_named(ph_examples::DRIVE, "shared").await?;
    let remote = Remote::drive("peer", &drive.header.id);
    let peer = Polls(hub.peer(Subject::default()), Mutex::default());
    client.sync(&remote, &peer, LIMIT).await?;

    let mut state = client.load(Role::Request, "peer").await?;
    state.refusals = (0..150)
        .map(|i| ph_wire::Refusal {
            document_id: format!("erased-{i}"),
            branch: "main".into(),
            kind: Some("marker".into()),
        })
        .collect();
    let mut batch = ph_store::Commit::default();
    batch.put(
        "sync.channel",
        state.storage_key(),
        serde_json::json!(state),
    );
    b.reactor().store().commit(batch).await?;
    let client = SyncManager::new(b.reactor().clone());
    peer.1.lock().unwrap().clear();
    for _ in 0..3 {
        client.sync(&remote, &peer, LIMIT).await?;
    }
    let polls = peer.1.lock().unwrap().clone();
    let polls: Vec<_> = polls.into_iter().filter(|n| *n > 0).collect();
    assert_eq!(polls, [100, 50]);
    Ok(())
}
