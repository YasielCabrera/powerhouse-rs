//! Documents below one that nobody can read. Its grants and its protection can
//! both count, so nobody can use them until the repair, and everything else
//! goes on.
use crate::watched::Watched;
use anyhow::Result;
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use ph_api::{Api, Host, RequestContext, Right, router};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_reactor::{Config, MemoryStore, Reactor};
use ph_sdk::{Action, Client, Creation, DocumentKey};
use ph_store::{Commit, Store};
use ph_sync::{Envelope, Remote, Row, SyncManager};
use ph_wire::{GLOBAL, Relationship};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tower::ServiceExt;

const ADMIN: &str = "0x00000000000000000000000000000000000000ad";
const MEMBER: &str = "0x0000000000000000000000000000000000000001";

/// `limit` is for a host that keeps the parents of so many documents only.
async fn open(store: &Arc<Watched>, limit: Option<usize>) -> Result<Host> {
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .config(Config {
            access_cache: limit,
            ..Default::default()
        })
        .build()?;
    assert_eq!(reactor.access_cache(), limit);
    let policy = AuthorizationPolicy::DocumentPermissions;
    let auth = Authorization::new(policy, [ADMIN.into()], false);
    let host = Host::new(reactor, auth, Credentials::default());
    host.recover().await?;
    Ok(host)
}
fn login(host: &Host, address: &str) -> Result<RequestContext> {
    Ok(login_with_token(host, address)?.0)
}
fn login_with_token(host: &Host, address: &str) -> Result<(RequestContext, String)> {
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    let header = app.bearer(address, "eip155", 1, now, 3600, None)?;
    let ctx = host.request(host.authenticate(Some(&header))?);
    Ok((ctx, header))
}

/// A protected drive with a folder, and a file in the folder. The other two are
/// not protected, and a member has a grant for the drive alone.
struct Tree {
    store: Arc<Watched>,
    drive: DocumentKey,
    folder: DocumentKey,
    file: DocumentKey,
    /// A document without a parent.
    other: DocumentKey,
}
impl Tree {
    async fn new() -> Result<Self> {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let host = open(&store, None).await?;
        let admin = login(&host, ADMIN)?;
        let mut keys = vec![];
        for kind in [ph_examples::DRIVE, ph_examples::DRIVE]
            .into_iter()
            .chain([ph_examples::SPRINT; 2])
        {
            keys.push(admin.create(kind, Creation::default()).await?.key());
        }
        let [drive, folder, file, other] = keys.try_into().expect("four documents");
        for (parent, child) in [(&drive, &folder), (&folder, &file)] {
            let link = Relationship::new(parent, &child.document_id, "child");
            let link = vec![link.action("ADD_RELATIONSHIP")];
            let job = host.reactor.submit(parent, link).await?;
            job.readable().await?.ensure_applied()?;
        }
        host.edit_permissions(|all| {
            all.set_protected(&drive.document_id, true);
            for open in [&folder, &file, &other] {
                all.set_protected(&open.document_id, false);
            }
        })
        .await?;
        let write = ph_identity::PermissionLevel::Write;
        admin.grant(&drive.document_id, MEMBER, write).await?;
        Ok(Self {
            store,
            drive,
            folder,
            file,
            other,
        })
    }
}
/// Whether the caller may read and write it.
async fn rights(ctx: &RequestContext, key: &DocumentKey) -> Result<(bool, bool)> {
    let id = &key.document_id;
    let read = ctx.authorize(id, Right::Read).await?;
    let write = ctx.authorize(id, Right::Execute("SET_GOAL")).await?;
    assert_eq!(
        (read, write),
        (ctx.can_read(id), ctx.can_change(id, "SET_GOAL"))
    );
    Ok((read, write))
}

/// What a fault of the disk left of a record.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// No JSON any more.
    Head,
    /// The same, also in the first of its links.
    Links,
    /// The head still names its branch.
    Form,
    /// The head does not tell whether the document exists.
    State,
}
impl Fault {
    async fn hit(self, store: &Watched, key: &DocumentKey) -> Result<()> {
        let name = key.storage_key();
        match self {
            Self::Head => store.damage("reactor.head", &name),
            Self::Links => {
                store.damage("reactor.head", &name);
                store.damage("reactor.link", &format!("{name}:0000000000"));
            }
            Self::Form | Self::State => {
                let mut head = store.get("reactor.head", &name).await?.value.unwrap();
                match self {
                    Self::Form => head["targets"] = json!("nothing"),
                    _ => head["document"]["state"]["document"] = json!(null),
                }
                let mut batch = Commit::default();
                batch.put("reactor.head", name, head);
                store.commit(batch).await?;
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn documents_below_a_damaged_one_are_unavailable_until_the_repair() -> Result<()> {
    // The second index is for a host that keeps few parents in memory.
    let faults = [Fault::Head, Fault::Links, Fault::Form, Fault::State];
    for (limit, fault) in [None, Some(8)]
        .into_iter()
        .flat_map(|limit| faults.map(|f| (limit, f)))
    {
        // The parent of the file, and a drive two levels above it.
        for above in [false, true] {
            let tree = Tree::new().await?;
            let damaged = if above { &tree.drive } else { &tree.folder };
            fault.hit(&tree.store, damaged).await?;
            let host = open(&tree.store, limit).await?;
            let [stranger, member, admin] = [
                host.request(Default::default()),
                login(&host, MEMBER)?,
                login(&host, ADMIN)?,
            ];
            let case = format!("{limit:?} {fault:?} {above}");
            for ctx in [&stranger, &member] {
                assert_eq!(rights(ctx, &tree.file).await?, (false, false), "{case}");
                assert_eq!(rights(ctx, &tree.other).await?, (true, true));
                let error = ctx.require(&tree.file).await.unwrap_err();
                // As for a document that is hidden from the caller.
                assert!(
                    ph_wire::Fault::DOCUMENT_NOT_FOUND.caused(&error),
                    "{error:#}"
                );
            }
            assert_eq!(rights(&admin, &tree.file).await?, (true, true));
            // The rights of the damaged one are not in its record.
            assert_eq!(rights(&stranger, &tree.drive).await?, (false, false));
            let shown = stranger.readable_documents().await?;
            assert!(shown.contains(&tree.other.document_id), "{case}");
            assert!(!shown.contains(&tree.file.document_id), "{case}");

            // The repair needs no new start.
            host.reactor.rebuild(damaged).await?;
            for key in [&tree.folder, &tree.file] {
                assert_eq!(rights(&stranger, key).await?, (false, false), "{case}");
                assert_eq!(rights(&member, key).await?, (true, true), "{case}");
            }
        }
    }
    Ok(())
}

async fn delete(host: &Host, key: &DocumentKey) -> Result<()> {
    let action = json!({"documentId": key.document_id});
    let action = Action::scoped("document", "DELETE_DOCUMENT", action);
    let job = host.reactor.submit(key, vec![action]).await?;
    job.readable().await?.ensure_applied()?;
    Ok(())
}
async fn goal(client: &Client, key: &DocumentKey) -> Result<String> {
    let doc = client.read().require(key).await?;
    Ok(doc.state[GLOBAL]["goal"].as_str().unwrap_or("").into())
}

const CHANNEL: &str = "11111111-1111-4111-8111-111111111111";
/// The status and the answer of a request of a TypeScript peer.
async fn ask(host: &Host, token: &str, body: serde_json::Value) -> Result<(StatusCode, String)> {
    let request = Request::post("/graphql/r")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, token)
        .body(Body::from(body.to_string()))?;
    let answer = router(Api::new(host.clone())?).oneshot(request).await?;
    let status = answer.status();
    let body = to_bytes(answer.into_body(), usize::MAX).await?;
    Ok((status, String::from_utf8(body.to_vec())?))
}
fn pushed(rows: &[Row]) -> serde_json::Value {
    let envelope = Envelope::operations(CHANNEL, "0".into(), vec![], rows.to_vec());
    json!({"query": "mutation ($envelopes: [SyncEnvelopeInput!]!) { pushSyncEnvelopes(envelopes: $envelopes) }",
        "variables": {"envelopes": [envelope.transport()]}})
}

/// A refusal would be final, and then the client gives up its edit. It also
/// gives it up after an error with status 200.
#[tokio::test]
async fn a_peer_keeps_what_nobody_can_decide_about() -> Result<()> {
    for limit in [None, Some(8)] {
        let tree = Tree::new().await?;
        let host = open(&tree.store, limit).await?;
        let member = host.sync.peer(login(&host, MEMBER)?.subject.clone());
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let (client, sync) = (Client::from(reactor.clone()), SyncManager::new(reactor));
        // One for the requests as a TypeScript client sends them, and one of Rust.
        let [remote, own] =
            [CHANNEL, "laptop"].map(|id| Remote::drive(id, &tree.drive.document_id));
        let time = Duration::from_secs(20);
        for remote in [&remote, &own] {
            sync.sync(remote, &member, time).await?;
        }
        let edit = async |text: &str| {
            let action = Action::new("SET_GOAL", json!({"goal": text}));
            client.apply(&tree.file, action).await?;
            let (view, all) = (client.read(), Default::default());
            let mut row = view.operations(&tree.file, &all).await?.pop().unwrap();
            row.context.ordinal = 1;
            anyhow::Ok(pushed(&[row]))
        };
        let push = edit("mine").await?;

        tree.store.damage("reactor.head", &tree.drive.storage_key());
        let host = open(&tree.store, limit).await?;
        let (ctx, token) = login_with_token(&host, MEMBER)?;
        let member = host.sync.peer(ctx.subject.clone());
        let head = tree.store.head().await?;
        let channel = host.sync.load(ph_sync::Role::Serve, CHANNEL).await?;
        let poll = json!({"query": "query ($id: String!, $revision: String) {
                pollSyncEnvelopes(channelId: $id, outboxAck: 0, outboxLatest: 0, manifestRevision: $revision) { ackOrdinal } }",
            "variables": {"id": CHANNEL, "revision": channel.peer.unwrap().revision}});
        for body in [&push, &poll] {
            let (status, answer) = ask(&host, &token, body.clone()).await?;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
            assert!(answer.contains("SERVER_BUSY"), "{answer}");
            // It does not name the record.
            assert!(!answer.contains(&tree.drive.document_id), "{answer}");
        }
        let error = sync.sync(&own, &member, time).await.unwrap_err();
        assert!(ph_wire::Fault::SERVER_BUSY.caused(&error), "{error:#}");
        assert_eq!(tree.store.head().await?, head);
        for namespace in ["sync.inbox", "sync.quarantine"] {
            assert!(tree.store.scan(namespace, "", None, 1).await?.is_empty());
        }

        host.reactor.rebuild(&tree.drive).await?;
        let (status, answer) = ask(&host, &token, push).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer, r#"{"data":{"pushSyncEnvelopes":true}}"#);
        let server = Client::from(host.reactor.clone());
        assert_eq!(goal(&server, &tree.file).await?, "mine", "{limit:?}");
        sync.sync(&own, &member, time).await?;
        let status = sync.load(ph_sync::Role::Request, "laptop").await?;
        assert!(status.dead_letters.is_empty(), "{:?}", status.dead_letters);

        // The record of the channel itself has the same status.
        let channel = ph_sync::Role::Serve.key(CHANNEL);
        tree.store.damage("sync.channel", &channel);
        let (status, answer) = ask(&host, &token, edit("more").await?).await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert!(answer.contains("RECORD_DAMAGED"), "{answer}");
    }
    Ok(())
}

/// The damaged drive is not the one of the channel, so the search does not meet
/// it. A document that falls out of the channel never hears of its erasure.
#[tokio::test]
async fn an_erasure_reaches_the_peer_after_the_repair_of_another_drive() -> Result<()> {
    for limit in [None, Some(8)] {
        let tree = Tree::new().await?;
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let start = async || {
            let mut host = open(&tree.store, limit).await?;
            let keys = [&host.reactor, &reactor].map(|r| r.identity().did().into());
            host.sync = host.sync.with_purge_authorities(keys)?;
            let member = host.sync.peer(login(&host, MEMBER)?.subject.clone());
            anyhow::Ok((host, member))
        };
        let (host, member) = start().await?;
        let second = login(&host, ADMIN)?;
        let second = second.create(ph_examples::DRIVE, Creation::default());
        let second = second.await?.key();
        let link = Relationship::new(&second, &tree.file.document_id, "child");
        let link = link.action("ADD_RELATIONSHIP");
        Client::from(host.reactor.clone())
            .apply(&second, link)
            .await?;
        let sync = SyncManager::new(reactor.clone()).follow_erasures();
        let remote = Remote::drive(CHANNEL, &tree.drive.document_id);
        let time = Duration::from_secs(20);
        sync.sync(&remote, &member, time).await?;

        tree.store.damage("reactor.head", &second.storage_key());
        let (host, member) = start().await?;
        let exchange = || sync.sync(&remote, &member, time);
        let error = exchange().await.unwrap_err();
        assert!(ph_wire::Fault::SERVER_BUSY.caused(&error), "{error:#}");

        // Before the next exchange.
        host.reactor.rebuild(&second).await?;
        let id = &tree.file.document_id;
        delete(&host, &tree.file).await?;
        host.reactor.purge(id).await?;
        assert_eq!(host.sync.marker_pending(id).await?.len(), 1, "{limit:?}");
        exchange().await?;
        exchange().await?;
        assert!(reactor.store().is_purged(id).await?, "{limit:?}");
        assert!(host.sync.marker_pending(id).await?.is_empty());
    }
    Ok(())
}

/// The other record of a relationship, which only the second index reads.
#[tokio::test]
async fn a_damaged_link_to_a_parent_is_no_outage() -> Result<()> {
    let tree = Tree::new().await?;
    let prefix = format!("{}:", tree.file.storage_key());
    let link = tree.store.scan("reactor.link-incoming", &prefix, None, 1);
    let link = link.await?.pop().unwrap().key;
    let mut batch = Commit::default();
    batch.put("reactor.link-incoming", link, json!({}));
    tree.store.commit(batch).await?;
    let host = open(&tree.store, Some(8)).await?;
    let member = login(&host, MEMBER)?;
    assert_eq!(rights(&member, &tree.file).await?, (false, false));
    // An erasure is not refused for good.
    let error = async {
        delete(&host, &tree.file).await?;
        host.reactor.purge(&tree.file.document_id).await
    };
    let error = error.await.err().unwrap();
    assert!(ph_reactor::damage(&error).is_some(), "{error:#}");

    host.reactor.rebuild(&tree.folder).await?;
    assert_eq!(rights(&member, &tree.file).await?, (true, true));
    Ok(())
}
