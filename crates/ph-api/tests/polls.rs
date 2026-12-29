//! A channel remembers which documents it exchanges. Each change that can
//! affect them must take effect on the next poll.
use crate::common;
use anyhow::Result;
use ph_api::{Api, FieldRequest, Host, Identity, ReactorGraph, Refusal, Request, Subgraph, sdk};
use ph_identity::{Authorization, AuthorizationPolicy, Credentials, PermissionLevel};
use ph_reactor::{PurgeOptions, Subject};
use ph_store::{MemoryStore, Store};
use ph_sync::{LocalPeer, Remote, Role, SyncManager};
use sdk::{
    Action, Client, Creation, DocumentKey, GLOBAL, Grant, Principal, Propagation, Relationship,
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

use crate::watched;
use watched::Watched;

const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
const BOB: &str = "0x000000000000000000000000000000000000bbbb";
const SPRINT: &str = ph_examples::SPRINT;

fn models() -> Result<ph_model::Registry> {
    let mut models = ph_examples::registry()?;
    ph_system_models::register(&mut models)?;
    Ok(models)
}
fn bob() -> Subject {
    Subject {
        address: Some(BOB.into()),
        key: None,
    }
}

/// A server that protects every document, and a peer of Bob's.
struct Peers {
    host: Host,
    server: Client,
    source: LocalPeer,
    peer: SyncManager,
    drive: DocumentKey,
}
impl Peers {
    async fn open(store: Arc<dyn Store>, policy: AuthorizationPolicy) -> Result<Self> {
        Self::with(store, policy, common::config()).await
    }
    async fn with(
        store: Arc<dyn Store>,
        policy: AuthorizationPolicy,
        config: ph_reactor::Config,
    ) -> Result<Self> {
        let builder = common::builder(models()?).config(config);
        let reactor = builder.store(store).build()?;
        let protect = policy != AuthorizationPolicy::Open;
        let admins = protect.then(|| ADMIN.to_owned());
        let settings = Authorization::new(policy, admins, protect);
        let host = Host::new(reactor.clone(), settings, Credentials::default());
        host.recover().await?;
        let server = Client::new(reactor);
        let drive = server.create_named(ph_examples::DRIVE, "Drive").await?;
        let peers = Self {
            source: host.sync.peer(bob()),
            peer: SyncManager::new(common::memory(models()?)?),
            drive: drive.key(),
            host,
            server,
        };
        if protect {
            peers.grant(&peers.drive).await?;
        }
        Ok(peers)
    }
    async fn file(&self, name: &str) -> Result<DocumentKey> {
        let drive = self.server.drive(&self.drive);
        Ok(drive.create(SPRINT, name, None).await?.key())
    }
    async fn grant(&self, key: &DocumentKey) -> Result<()> {
        let id = &key.document_id;
        let update = |rules: &mut Authorization| rules.grant(id, BOB, PermissionLevel::Read);
        self.host.edit_permissions(update).await
    }
    async fn revoke(&self, key: &DocumentKey) -> Result<()> {
        let update = |rules: &mut Authorization| {
            rules.revoke(&key.document_id, BOB);
        };
        self.host.edit_permissions(update).await
    }
    async fn poll(&self) -> Result<()> {
        let remote = Remote::drive("open", &self.drive.document_id);
        let limit = Duration::from_secs(20);
        self.peer.sync(&remote, &self.source, limit).await?;
        Ok(())
    }
    /// The documents of the channel after one more poll of a quiet channel.
    async fn polled(&self) -> Result<BTreeSet<String>> {
        self.poll().await?;
        let channel = self.host.sync.load(Role::Serve, "open").await?;
        Ok(channel.candidates().map(|(id, _)| id.into()).collect())
    }
    /// Expect exactly these documents, apart from the drive.
    async fn expect(&self, step: &str, files: &[&DocumentKey]) -> Result<()> {
        let mut expected: BTreeSet<_> = files.iter().map(|key| key.document_id.clone()).collect();
        expected.insert(self.drive.document_id.clone());
        assert_eq!(self.polled().await?, expected, "{step}");
        // The next poll changed nothing, and it says the same.
        assert_eq!(self.polled().await?, expected, "{step}, again");
        Ok(())
    }
    /// The goal of a document at the peer, after the server set a new one.
    async fn delivered(&self, key: &DocumentKey, goal: &str) -> Result<bool> {
        let edit = Action::new("SET_GOAL", json!({"goal":goal}));
        self.server.apply(key, edit).await?;
        self.poll().await?;
        let doc = self.peer.reactor().local().get(key).await?;
        Ok(doc.is_some_and(|doc| doc.state[GLOBAL]["goal"] == goal))
    }
}

#[tokio::test]
async fn each_change_of_the_host_rules_takes_effect_on_the_next_poll() -> Result<()> {
    let rules = AuthorizationPolicy::DocumentPermissions;
    let peers = Peers::open(Arc::new(MemoryStore::default()), rules).await?;
    let (a, b) = (peers.file("A").await?, peers.file("B").await?);
    peers.expect("nothing is shared", &[]).await?;

    peers.grant(&a).await?;
    peers.expect("a new grant", &[&a]).await?;
    assert!(peers.delivered(&a, "shared").await?);
    assert!(!peers.delivered(&b, "secret").await?);

    peers.revoke(&a).await?;
    peers.expect("a revoked document", &[]).await?;
    assert!(!peers.delivered(&a, "after the revocation").await?);

    let protect = |key: &DocumentKey, protected| {
        let id = key.document_id.clone();
        let update = move |rules: &mut Authorization| rules.set_protected(&id, protected);
        peers.host.edit_permissions(update)
    };
    protect(&b, false).await?;
    peers.expect("a document without protection", &[&b]).await?;
    protect(&b, true).await?;
    peers.expect("a protected document", &[]).await?;

    // A child of a document that Bob can read inherits the grant.
    let link = Relationship::new(&peers.drive, &a.document_id, "child");
    let linked = |kind: &str| peers.server.apply(&peers.drive, link.action(kind));
    linked("ADD_RELATIONSHIP").await?;
    peers.expect("a new parent", &[&a]).await?;
    linked("REMOVE_RELATIONSHIP").await?;
    peers.expect("a removed parent", &[]).await?;
    Ok(())
}

/// The store already has the new parent, but the host has not heard of it.
#[tokio::test]
async fn a_poll_during_the_commit_of_a_parent_does_not_hide_it_later() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let peers = Peers::open(store.clone(), AuthorizationPolicy::DocumentPermissions).await?;
    let file = peers.file("File").await?;
    peers.expect("nothing is shared", &[]).await?;
    let head = store.head().await?;
    store.silent.store(true, SeqCst);
    let link = Relationship::new(&peers.drive, &file.document_id, "child");
    let linked = async {
        let action = link.action("ADD_RELATIONSHIP");
        peers.server.apply(&peers.drive, action).await
    };
    let polled = async {
        while store.head().await? == head {
            tokio::task::yield_now().await;
        }
        let early = peers.polled().await;
        store.silent.store(false, SeqCst);
        early
    };
    let (linked, early) = tokio::join!(linked, polled);
    linked?;
    assert!(!early?.contains(&file.document_id));
    peers.expect("a new parent", &[&file]).await
}

#[tokio::test]
async fn each_change_of_the_drive_takes_effect_on_the_next_poll() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let peers = Peers::open(store, AuthorizationPolicy::Open).await?;
    let (a, b) = (peers.file("A").await?, peers.file("B").await?);
    peers.expect("two files", &[&a, &b]).await?;
    let c = peers.file("C").await?;
    peers.expect("a new file", &[&a, &b, &c]).await?;

    let drive = peers.server.read().require(&peers.drive).await?;
    let kind = &drive.relationships[0].relationship_type;
    let link = Relationship::new(&peers.drive, &c.document_id, kind);
    let remove = link.action("REMOVE_RELATIONSHIP");
    peers.server.apply(&peers.drive, remove).await?;
    peers.expect("a removed file", &[&a, &b]).await?;
    assert!(!peers.delivered(&c, "after the removal").await?);

    // The channel keeps a deleted document, which has a deletion to send.
    peers.server.delete(&b, Propagation::Orphan).await?;
    peers.expect("a deleted file", &[&a, &b]).await?;
    let copy = peers.peer.reactor().local().get(&b).await?;
    assert!(copy.is_none_or(|doc| doc.deleted()));
    let reactor = peers.server.reactor();
    let all = PurgeOptions::default();
    reactor.purge_with(&b.document_id, all).await?;
    peers.expect("a purged file", &[&a]).await?;
    Ok(())
}

#[tokio::test]
async fn each_change_of_a_document_policy_takes_effect_on_the_next_poll() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let peers = Peers::open(store, AuthorizationPolicy::Open).await?;
    let server = &peers.server;
    let group = server.create_protected(ph_system_models::GROUP, Creation::default());
    let group = group.await?.document().await?.key();
    let file = server.drive(&peers.drive);
    let file = file.create_protected(SPRINT, "Private", None).await?.key();
    let shared = async || Ok::<_, anyhow::Error>(peers.polled().await?.contains(&file.document_id));
    assert!(!shared().await?);

    let policy = server.sharing(&file);
    let member = Principal::Group(group.document_id.clone());
    for scope in [GLOBAL, sdk::LOCAL, sdk::AUTH, "document"] {
        policy
            .set(Grant::read(
                &format!("bob-{scope}"),
                Principal::Address(BOB.into()),
                scope,
            ))
            .await?;
    }
    assert!(shared().await?, "a new grant");
    for scope in [GLOBAL, sdk::LOCAL, sdk::AUTH, "document"] {
        policy.remove(&format!("bob-{scope}")).await?;
    }
    assert!(!shared().await?, "a removed grant");
    for scope in [GLOBAL, sdk::LOCAL, sdk::AUTH, "document"] {
        policy
            .set(Grant::read(&format!("team-{scope}"), member.clone(), scope))
            .await?;
    }
    assert!(!shared().await?, "Bob is no member");
    server.roster(&group).add(BOB).await?;
    assert!(shared().await?, "a new member");
    server.roster(&group).remove(BOB).await?;
    assert!(!shared().await?, "a removed member");

    // This grant depends on the content, so an ordinary edit changes it.
    let published = json!({"eq":[{"attr":"doc.global.goal"},{"lit":"public"}]});
    for scope in [GLOBAL, sdk::LOCAL, sdk::AUTH, "document"] {
        let grant = Grant::read(
            &format!("goal-{scope}"),
            Principal::Address(BOB.into()),
            scope,
        );
        let grant = if scope == GLOBAL {
            grant.when(published.clone())
        } else {
            grant
        };
        policy.set(grant).await?;
    }
    assert!(!shared().await?, "another goal");
    let goal = |goal: &str| server.apply(&file, Action::new("SET_GOAL", json!({"goal":goal})));
    goal("public").await?;
    assert!(shared().await?, "the goal of the condition");
    goal("private").await?;
    assert!(!shared().await?, "again another goal");
    Ok(())
}

/// A changed group can change a document that refers to it, without an event.
#[tokio::test]
async fn a_rebuilt_document_takes_effect_on_the_next_poll() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let peers = Peers::open(store.clone(), AuthorizationPolicy::Open).await?;
    let file = peers.file("Shared").await?;
    let private = peers.server.create_protected(SPRINT, Creation::default());
    let private = private.await?.document().await?.key();
    let head = async |key: &DocumentKey| store.get("reactor.head", &key.storage_key()).await;
    let auth = head(&private).await?.value.unwrap()["document"]["state"]["auth"].take();
    let mut stale = head(&file).await?.value.unwrap();
    stale["document"]["state"]["auth"] = auth;
    let mut batch = ph_store::Commit::default();
    batch.put("reactor.head", file.storage_key(), stale);
    store.commit(batch).await?;
    peers.expect("a stale record", &[]).await?;
    peers.server.reactor().rebuild(&file).await?;
    peers.expect("a rebuilt document", &[&file]).await?;
    Ok(())
}

/// An earlier version kept the documents in the state of the channel.
#[tokio::test]
async fn a_channel_of_an_earlier_version_continues() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let peers = Peers::open(store.clone(), AuthorizationPolicy::DocumentPermissions).await?;
    let (a, b) = (peers.file("A").await?, peers.file("B").await?);
    peers.grant(&a).await?;
    peers.grant(&b).await?;
    peers.expect("two files", &[&a, &b]).await?;

    let apart = store.scan("sync.visible", "", None, 10).await?;
    assert_eq!(apart.len(), 1);
    let entry = &apart[0];
    let record = store.get("sync.channel", &entry.key).await?;
    let mut state = record.value.unwrap();
    assert!(state.get("visible").is_none());
    state["visible"] = entry.value["documents"].clone();
    state.as_object_mut().unwrap().remove("set");
    let mut batch = ph_store::Commit::default();
    batch
        .put("sync.channel", &entry.key, state)
        .delete("sync.visible", &entry.key);
    store.commit(batch).await?;

    let reactor = common::builder(models()?).store(store.clone()).build()?;
    let rules = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true);
    let host = Host::new(reactor.clone(), rules, Credentials::default());
    host.recover().await?;
    let peers = Peers {
        source: host.sync.peer(bob()),
        server: Client::new(reactor),
        host,
        ..peers
    };
    peers.revoke(&b).await?;
    peers.expect("revoked after the upgrade", &[&a]).await?;
    assert_eq!(store.scan("sync.visible", "", None, 10).await?.len(), 1);
    assert!(peers.delivered(&a, "after the upgrade").await?);
    Ok(())
}

/// Every client polls all the time, and one of them always edits something.
#[tokio::test]
async fn an_edit_elsewhere_costs_a_poll_the_same_in_each_drive() -> Result<()> {
    // With document permissions, the host also follows the links of documents.
    let inherited = AuthorizationPolicy::DocumentPermissions;
    for policy in [AuthorizationPolicy::Open, inherited] {
        let few = work_after_an_edit_elsewhere(policy, 5).await?;
        let many = work_after_an_edit_elsewhere(policy, 60).await?;
        assert_eq!(few, many);
        assert_eq!(few.1, 0, "nothing changed for this channel");
    }
    Ok(())
}
/// The records that one poll reads and writes.
async fn work_after_an_edit_elsewhere(
    policy: AuthorizationPolicy,
    files: usize,
) -> Result<(usize, usize)> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let peers = Peers::open(store.clone(), policy).await?;
    for n in 0..files {
        let file = peers.file(&format!("File {n}")).await?;
        peers.grant(&file).await?;
    }
    let elsewhere = peers.server.create_named(SPRINT, "Elsewhere").await?.key();
    assert_eq!(peers.polled().await?.len(), files + 1);
    let edit = Action::new("SET_GOAL", json!({"goal":"Ship"}));
    peers.server.apply(&elsewhere, edit).await?;
    store.take();
    peers.poll().await?;
    let polled = store.take();
    Ok((polled.read, polled.written))
}

#[tokio::test]
async fn an_idle_poll_writes_nothing_and_is_still_seen() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let peers = Peers::open(store.clone(), AuthorizationPolicy::Open).await?;
    let file = peers.file("File").await?;
    peers.expect("a file", &[&file]).await?;
    let seen = async || {
        let channel = peers.host.sync.load(Role::Serve, "open").await?;
        Ok::<_, anyhow::Error>(channel.last_exchange_at.unwrap())
    };
    let before = seen().await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    store.take();
    peers.poll().await?;
    assert_eq!(store.take().written, 0);
    assert!(seen().await? > before);
    // The list of all channels tells the same time.
    let listed = peers.host.sync.states().await?;
    let listed = listed.iter().find(|ch| ch.id == "open").unwrap();
    assert_eq!(listed.last_exchange_at.unwrap(), seen().await?);
    assert!(peers.delivered(&file, "after the idle polls").await?);
    Ok(())
}

#[tokio::test]
async fn the_channels_of_closed_clients_cost_little() -> Result<()> {
    const CLIENTS: usize = 40;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let peers = Peers::open(store.clone(), AuthorizationPolicy::Open).await?;
    let file = peers.file("File").await?;
    for n in 0..CLIENTS {
        let peer = SyncManager::new(common::memory(models()?)?);
        let remote = Remote::drive(&format!("client-{n}"), &peers.drive.document_id);
        peer.sync(&remote, &peers.source, Duration::from_secs(20))
            .await?;
    }
    // The next start of the server.
    let reactor = common::builder(models()?).store(store.clone()).build()?;
    let settings = Authorization::new(AuthorizationPolicy::Open, [], false);
    let host = Host::new(reactor, settings, Credentials::default());
    host.recover().await?;
    host.recover().await?;
    store.take();
    host.recover().await?;
    assert_eq!(store.take().written, 0);
    // Each channel is one record. Its documents are another one.
    let api = Api::new(host)?;
    store.take();
    let query = Request::new("{syncHolds{documentId}}");
    let answer = api.execute("", Identity::default(), query).await?;
    assert_eq!(json!(answer), json!({"data":{"syncHolds":[]}}));
    let read = store.take().read;
    assert!(read < CLIENTS + 10, "{read}");
    assert!(peers.delivered(&file, "after the start").await?);
    Ok(())
}

/// The agreement names every peer of a drive.
#[tokio::test]
async fn only_a_peer_of_the_drive_and_an_administrator_read_its_agreement() -> Result<()> {
    const READER: &str = "0x000000000000000000000000000000000000cccc";
    let rules = AuthorizationPolicy::DocumentPermissions;
    let peers = Peers::open(Arc::new(MemoryStore::default()), rules).await?;
    let id = peers.drive.document_id.clone();
    let update = |rules: &mut Authorization| {
        rules.grant(&id, READER, PermissionLevel::Read);
    };
    peers.host.edit_permissions(update).await?;
    let collection = Remote::drive("open", &id).collection_id;
    let ask = async |address: Option<&str>| {
        let address = address.map(str::to_owned);
        let ctx = peers.host.acting_for(Subject { address, key: None });
        let request = FieldRequest {
            parent_type: "Query".into(),
            field: "peerAgreement".into(),
            arguments: json!({"collectionId": collection}),
            parent: Default::default(),
            selection: json!([]),
            ..Default::default()
        };
        ReactorGraph.resolve(&ctx, request).await
    };
    let refused = async |address| {
        let error = ask(address).await.expect_err("an agreement");
        assert_eq!(Refusal::of(&error).code(), "FORBIDDEN");
    };
    refused(Some(BOB)).await;
    peers.poll().await?;
    for address in [BOB, ADMIN] {
        let agreement = ask(Some(address)).await?;
        assert_eq!(agreement["members"][0]["remoteName"], "open");
        assert_eq!(agreement["members"].as_array().map(Vec::len), Some(1));
    }
    refused(Some(READER)).await;
    refused(None).await;
    Ok(())
}

/// Somebody else makes documents and edits them all the time.
#[tokio::test]
async fn a_new_document_elsewhere_costs_a_channel_no_search() -> Result<()> {
    let signed = AuthorizationPolicy::DocumentPermissions;
    for (policy, limit) in [
        (AuthorizationPolicy::Open, None),
        (signed, None),
        (signed, Some(64)),
    ] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let config = ph_reactor::Config {
            access_cache: limit,
            ..common::config()
        };
        let peers = Peers::with(store.clone(), policy, config).await?;
        let file = peers.file("File").await?;
        peers.grant(&file).await?;
        peers.expect("a file", &[&file]).await?;
        let alice = peers.host.acting_for(Subject {
            address: Some("0x000000000000000000000000000000000000cccc".into()),
            key: None,
        });
        let other = alice.create(ph_examples::DRIVE, Creation::default());
        let other = other.await?.key();
        assert_eq!(peers.polled().await?.len(), 2);

        // A drive with files, a folder that passes its rights on, and an edit.
        let drive = peers.server.drive(&other);
        let placed = drive.create(SPRINT, "Placed", None).await?.key();
        let own = alice.create(SPRINT, Creation::default()).await?.key();
        let link = Relationship::new(&other, &own.document_id, "child");
        let link = link.action("ADD_RELATIONSHIP");
        peers.server.apply(&other, link).await?;
        let edit = Action::new("SET_GOAL", json!({"goal":"Ship"}));
        peers.server.apply(&placed, edit).await?;
        store.take_heads();
        store.take_collections();
        peers.poll().await?;
        let read = store.take_heads();
        let own = [&peers.drive, &file].map(DocumentKey::storage_key);
        assert!(!read.iter().any(|key| own.contains(key)), "{read:?}");
        assert_eq!(store.take_collections(), 0);
        assert!(peers.delivered(&file, "still in sync").await?);
    }
    Ok(())
}

/// Neither the document nor its parent changes, and the channel knows only the
/// document.
#[tokio::test]
async fn a_right_from_a_distant_ancestor_takes_effect_on_the_next_poll() -> Result<()> {
    for limit in [None, Some(64)] {
        let store = Arc::new(MemoryStore::default());
        let config = ph_reactor::Config {
            access_cache: limit,
            ..common::config()
        };
        let policy = AuthorizationPolicy::DocumentPermissions;
        let peers = Peers::with(store, policy, config).await?;
        let file = peers.file("File").await?;
        let mut above = vec![];
        for name in ["Team", "Company"] {
            above.push(peers.server.create_named(SPRINT, name).await?.key());
        }
        let link = async |parent: &DocumentKey, child: &DocumentKey, kind: &str| {
            let link = Relationship::new(parent, &child.document_id, "child");
            peers.server.apply(parent, link.action(kind)).await
        };
        link(&above[0], &file, "ADD_RELATIONSHIP").await?;
        peers.expect("nothing is shared", &[]).await?;
        peers.grant(&above[1]).await?;
        peers.expect("another document is shared", &[]).await?;
        link(&above[1], &above[0], "ADD_RELATIONSHIP").await?;
        peers.expect("a new ancestor", &[&file]).await?;
        peers.revoke(&above[1]).await?;
        peers.expect("a revoked ancestor", &[]).await?;
        assert!(!peers.delivered(&file, "secret").await?);
        peers.grant(&above[1]).await?;
        peers.expect("a shared ancestor", &[&file]).await?;
        link(&above[1], &above[0], "REMOVE_RELATIONSHIP").await?;
        peers.expect("a removed ancestor", &[]).await?;
        link(&above[1], &above[0], "ADD_RELATIONSHIP").await?;
        peers.expect("the ancestor again", &[&file]).await?;
        peers.server.delete(&above[1], Propagation::Orphan).await?;
        peers.expect("a deleted ancestor", &[]).await?;
    }
    Ok(())
}

/// Workflows and open sockets look at this number.
#[tokio::test]
async fn the_version_of_the_permissions_moves_with_each_change() -> Result<()> {
    let policy = AuthorizationPolicy::DocumentPermissions;
    let peers = Peers::open(Arc::new(MemoryStore::default()), policy).await?;
    let file = peers.file("File").await?;
    let above = peers.server.create_named(SPRINT, "Team").await?.key();
    let mut last = None;
    let mut moved = |step: &str| {
        let now = peers.host.permission_version();
        assert!(now.is_some() && now > last, "{step}: {last:?}, {now:?}");
        assert_eq!(peers.host.access_version().1, now.unwrap());
        last = now;
    };
    moved("a server");
    peers.grant(&file).await?;
    moved("a grant");
    peers.revoke(&file).await?;
    moved("a revoked grant");
    let link = Relationship::new(&above, &file.document_id, "child");
    let link = link.action("ADD_RELATIONSHIP");
    peers.server.apply(&above, link).await?;
    moved("a parent");
    Ok(())
}

/// The channels of other drives are many, and nobody asked for them.
#[tokio::test]
async fn the_agreement_of_a_drive_reads_only_its_own_channels() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let rules = AuthorizationPolicy::DocumentPermissions;
    let peers = Peers::open(store.clone(), rules).await?;
    peers.poll().await?;
    let collection = Remote::drive("open", &peers.drive.document_id).collection_id;
    let cost = async |address: &str| {
        let address = Some(address.to_owned());
        let ctx = peers.host.acting_for(Subject { address, key: None });
        let request = FieldRequest {
            parent_type: "Query".into(),
            field: "peerAgreement".into(),
            arguments: json!({"collectionId": collection}),
            ..Default::default()
        };
        store.take();
        let answer = ReactorGraph.resolve(&ctx, request).await;
        let members = answer
            .map(|found| found["members"].as_array().map(Vec::len))
            .map_err(|error| Refusal::of(&error).code().to_owned());
        (members, store.take().read)
    };
    const STRANGER: &str = "0x000000000000000000000000000000000000cccc";
    // The first question looks whether the index of the drives is complete.
    cost(BOB).await.0.expect("an agreement");
    let (own, stranger) = (cost(BOB).await, cost(STRANGER).await);
    assert_eq!(own.0, Ok(Some(1)));
    assert_eq!(stranger.0, Err("FORBIDDEN".into()));
    let admin = Subject {
        address: Some(ADMIN.into()),
        key: None,
    };
    for n in 0..200 {
        let other = Remote::drive(&format!("other-{n}"), &format!("drive-{n}"));
        let touch = other.touch(&peers.peer);
        peers.host.sync.touch(&admin, touch).await?;
    }
    assert_eq!(cost(BOB).await, own);
    assert_eq!(cost(STRANGER).await, stranger);
    Ok(())
}
