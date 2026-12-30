//! Documents below one that nobody can read. Its grants and its protection can
//! both count, so nobody can use them until the repair, and everything else
//! goes on.
use crate::watched::Watched;
use anyhow::{Context, Result};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use ph_api::{Api, ApiBuilder, DriveGraph, Host, RequestContext, Right, router};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_model::Registry;
use ph_reactor::{Config, MemoryStore, Reactor};
use ph_sdk::{Action, Client, Creation, Document, DocumentKey, Filter, reactor::Page};
use ph_store::{Commit, Store};
use ph_sync::{Envelope, Remote, Row, SyncManager};
use ph_system_models::document_drive;
use ph_wire::{GLOBAL, Relationship};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tower::ServiceExt;

const ADMIN: &str = "0x00000000000000000000000000000000000000ad";
const MEMBER: &str = "0x0000000000000000000000000000000000000001";

fn with_system() -> Result<Registry> {
    let mut models = ph_examples::registry()?;
    ph_system_models::register(&mut models)?;
    Ok(models)
}
/// GraphQL has no place for the drive of TypeScript beside the examples.
fn with_drives() -> Result<Registry> {
    let mut models = with_system()?;
    models.register(document_drive::model()?)?;
    Ok(models)
}
/// `limit` is for a host that keeps the parents of so many documents only.
async fn open(store: &Arc<Watched>, limit: Option<usize>) -> Result<Host> {
    open_with(ph_examples::registry()?, store, limit).await
}
async fn open_with(models: Registry, store: &Arc<Watched>, limit: Option<usize>) -> Result<Host> {
    let reactor = Reactor::builder(models)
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
    // The record of the parent tells the same.
    assert_eq!(rights(&member, &tree.file).await?, (true, true));
    // An erasure is not refused for good.
    let error = async {
        delete(&host, &tree.file).await?;
        host.reactor.purge(&tree.file.document_id).await
    };
    let error = error.await.err().unwrap();
    assert!(ph_reactor::damage(&error).is_some(), "{error:#}");

    host.reactor.rebuild(&tree.folder).await?;
    assert_eq!(rights(&member, &tree.file).await?, (true, true));

    // Without both records nobody knows the parents.
    let (own, other) = (prefix, format!("{}:", tree.folder.storage_key()));
    let mut batch = Commit::default();
    for (namespace, prefix) in [("reactor.link-incoming", own), ("reactor.link", other)] {
        for row in tree.store.scan(namespace, &prefix, None, 9).await? {
            batch.put(namespace, row.key, json!({}));
        }
    }
    assert_eq!(batch.changes.len(), 2);
    tree.store.commit(batch).await?;
    let host = open(&tree.store, Some(8)).await?;
    let member = login(&host, MEMBER)?;
    assert_eq!(rights(&member, &tree.file).await?, (false, false));
    // The next question does not look at the relationships again.
    tree.store.take_reads();
    assert_eq!(rights(&member, &tree.file).await?, (false, false));
    assert_eq!(tree.store.take_reads(), 0);
    host.reactor.rebuild(&tree.folder).await?;
    assert_eq!(rights(&member, &tree.file).await?, (true, true));
    Ok(())
}

/// The records about the parents of the file are damaged, and so are those of
/// drives that have nothing to do with it.
#[tokio::test]
async fn damage_of_other_documents_does_not_hide_the_parents() -> Result<()> {
    let tree = Tree::new().await?;
    let host = open(&tree.store, None).await?;
    let admin = login(&host, ADMIN)?;
    let client = Client::from(host.reactor.clone());
    // The search meets some of them before the folder.
    let mut drives = vec![];
    for _ in 0..4 {
        let drive = admin.create(ph_examples::DRIVE, Creation::default());
        let drive = drive.await?.key();
        let link = Relationship::new(&drive, &tree.other.document_id, "child");
        client
            .apply(&drive, link.action("ADD_RELATIONSHIP"))
            .await?;
        drives.push(drive);
    }
    // Another kind of relationship to the file does not count.
    let link = Relationship::new(&drives[0], &tree.file.document_id, "mentions");
    let link = link.action("ADD_RELATIONSHIP");
    client.apply(&drives[0], link).await?;

    let prefix = format!("{}:", tree.file.storage_key());
    let own = tree.store.scan("reactor.link-incoming", &prefix, None, 9);
    let own = own.await?;
    assert_eq!(own.len(), 2);
    for row in own {
        tree.store.damage("reactor.link-incoming", &row.key);
    }
    for drive in &drives {
        let record = format!("{}:0000000000", drive.storage_key());
        tree.store.damage("reactor.link", &record);
    }
    let host = open(&tree.store, Some(8)).await?;
    let member = login(&host, MEMBER)?;
    assert_eq!(rights(&member, &tree.file).await?, (true, true));
    let stranger = host.request(Default::default());
    assert_eq!(rights(&stranger, &tree.file).await?, (false, false));

    // The search is over also after the index forgot the document.
    host.reactor.load_parents().await?;
    tree.store.take_namespaces();
    assert_eq!(rights(&member, &tree.file).await?, (true, true));
    let read = tree.store.take_namespaces();
    assert_eq!(read.get("reactor.link"), Some(&1), "{read:?}");
    Ok(())
}

/// The answers of both graphs to somebody without rights.
async fn answers(host: &Host, id: &str) -> Result<Vec<String>> {
    let stranger = host.request(Default::default());
    let (key, names) = (DocumentKey::main(id), [id.to_owned()]);
    let all = Filter::default();
    let mut found = vec![];
    let mut note = |name: &str, answer: Result<String>| {
        let answer = answer.unwrap_or_else(|error| format!("{error:#}"));
        found.push(format!("{name}: {}", answer.replace(id, "ID")));
    };
    let doc = stranger.read_document(&key, None).await;
    note("read", doc.map(|doc| doc.header.id));
    let doc = stranger.require(&key).await;
    note("require", doc.map(|doc| doc.header.id));
    let named = stranger.find_named(&all, &names, false, 0..1).await;
    note("named", named.map(|(docs, _)| docs.len().to_string()));
    for incoming in [false, true] {
        let edges = stranger.edge_page(&key, incoming, None, false, 0..9).await;
        note("edges", edges.map(|(edges, _)| edges.len().to_string()));
    }
    let mut api = ApiBuilder::new(host.clone());
    api.mount(Arc::new(DriveGraph))?;
    let api = api.build()?;
    for (graph, query) in [
        (
            "r",
            "query($id:String!){document(idOrSlug:$id){document{id}}}",
        ),
        (
            "reactor-drive-nodes",
            "query($id:ID!){reactorDrive(id:$id){id rootNodes(paging:{limit:9}){hasMore}}}",
        ),
        (
            "reactor-drive-nodes",
            "query($id:ID!){reactorDriveNode(driveId:$id,id:$id){__typename}}",
        ),
    ] {
        let variables = async_graphql::Variables::from_json(json!({"id": id}));
        let request = ph_api::Request::new(query).variables(variables);
        let answer = api.execute(graph, Default::default(), request).await?;
        note(graph, Ok(json!(answer).to_string()));
    }
    Ok(found)
}
/// Somebody with rights hears that it is damaged.
#[tokio::test]
async fn a_damaged_document_stays_hidden() -> Result<()> {
    let files = Files::new(ph_system_models::DRIVE).await?;
    let host = open_with(with_system()?, &files.store, None).await?;
    host.edit_permissions(|all| {
        for key in [&files.drive, &files.first] {
            all.set_protected(&key.document_id, true);
        }
    })
    .await?;
    let write = ph_identity::PermissionLevel::Write;
    let admin = login(&host, ADMIN)?;
    for key in [&files.drive, &files.first] {
        admin.grant(&key.document_id, MEMBER, write).await?;
    }
    let unknown = answers(&host, "unknown").await?;
    for key in [&files.drive, &files.first] {
        let mut errors = 0;
        for (namespace, record) in files.records_of(key).await? {
            files.store.damage(&namespace, &record);
            for limit in [None, Some(8)] {
                let host = open_with(with_system()?, &files.store, limit).await?;
                let found = answers(&host, &key.document_id).await?;
                assert_eq!(found, unknown, "{limit:?} {namespace} {record}");
                let member = login(&host, MEMBER)?;
                match member.read_document(key, None).await {
                    Ok(_) => {}
                    Err(error) if ph_reactor::damage(&error).is_some() => errors += 1,
                    // Without its parents nobody can decide about the file.
                    Err(error) => {
                        assert!(ph_wire::Fault::DOCUMENT_NOT_FOUND.caused(&error));
                        assert!(namespace.starts_with("reactor.head"), "{namespace}");
                    }
                }
            }
            files.store.damaged.lock().unwrap().clear();
        }
        assert!(errors > 0);
    }
    Ok(())
}

/// The key of a record in the index of types has all that a list needs.
#[tokio::test]
async fn a_list_does_not_depend_on_the_text_in_the_index_of_types() -> Result<()> {
    let files = Files::new(ph_examples::DRIVE).await?;
    let id = &files.first.document_id;
    let rows = files.store.scan("reactor.type", "", None, 99).await?;
    let row = rows
        .into_iter()
        .find(|row| row.value == files.first.storage_key());
    let row = row.context("no record of the type")?;
    for value in [json!("other text"), json!(null), json!({})] {
        let mut batch = Commit::default();
        batch.put("reactor.type", &row.key, value.clone());
        files.store.commit(batch).await?;
        let host = open(&files.store, None).await?;
        let kind = Filter {
            document_type: Some(ph_examples::SPRINT.into()),
            ..Default::default()
        };
        let member = login(&host, MEMBER)?;
        for include_deleted in [false, true] {
            let filter = Filter {
                include_deleted,
                ..kind.clone()
            };
            let found = member.find(&filter).await?;
            assert!(found.iter().any(|doc| doc.header.id == *id), "{value}");
        }
        let local = host.reactor.local();
        let page = local.find_after(&kind, None, 10, &|_: &str| true).await?;
        assert!(page.0.iter().any(|doc| doc.header.id == *id), "{value}");
    }
    Ok(())
}

/// A drive with two files, and a peer that has all three.
struct Files {
    store: Arc<Watched>,
    drive: DocumentKey,
    /// The one with the damage. It has no children.
    first: DocumentKey,
    other: DocumentKey,
    client: Client,
    sync: SyncManager,
}
impl Files {
    async fn new(kind: &str) -> Result<Self> {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let host = open_with(with_drives()?, &store, None).await?;
        let server = Client::from(host.reactor.clone());
        let drive = server.create_named(kind, "Drive").await?.key();
        let pages = server.drive(&drive);
        let mut keys = vec![];
        for slug in ["first", "other"] {
            // Equal names have a number, for which others with the name count.
            let file = pages.create(ph_examples::SPRINT, "File", None).await?;
            let file = file.key();
            set(&server, &file, "before").await?;
            let slug = Action::new("SET_SLUG", json!({"slug": slug}));
            server.apply(&file, slug).await?;
            keys.push(file);
        }
        let [first, other] = keys.try_into().expect("two files");
        host.edit_permissions(|all| {
            for key in [&drive, &first, &other] {
                all.set_protected(&key.document_id, false);
            }
        })
        .await?;
        let reactor = Reactor::memory(with_drives()?)?;
        let files = Self {
            store,
            drive,
            first,
            other,
            client: reactor.clone().into(),
            sync: SyncManager::new(reactor),
        };
        files.exchange(&host).await?;
        assert_eq!(goal(&files.client, &files.first).await?, "before");
        Ok(files)
    }
    async fn exchange(&self, host: &Host) -> Result<()> {
        let member = host.sync.peer(login(host, MEMBER)?.subject.clone());
        let remote = Remote::drive(CHANNEL, &self.drive.document_id);
        self.sync
            .sync(&remote, &member, Duration::from_secs(20))
            .await?;
        Ok(())
    }
    /// The records of the first file. Its ID is in their keys, or it is their
    /// value. The order is the same each time, also when a key moves.
    async fn records(&self) -> Result<Vec<(String, String)>> {
        self.records_of(&self.first).await
    }
    async fn records_of(&self, key: &DocumentKey) -> Result<Vec<(String, String)>> {
        let id = &key.document_id;
        let name = key.storage_key();
        let names = [json!(id), json!(name)];
        let records = self.store.export().await?.records.into_iter();
        // The rights of the file are in its permissions, so a server does not
        // start before their repair.
        let records = records.filter(|row| row.namespace != "switchboard.permissions");
        let records = records.filter(|row| {
            let value = row.value.as_ref();
            let own = row.key.contains(id) || row.key.contains(&name);
            value.is_some_and(|value| own || names.contains(value))
        });
        Ok(records.map(|row| (row.namespace, row.key)).collect())
    }
    /// What does not work for the other file, or for the first one too.
    async fn failures(&self, host: &Host, both: bool, text: &str) -> Result<Vec<String>> {
        use ph_sdk::reactor::Window;
        let id = &self.other.document_id;
        let ids: Vec<_> = match both {
            true => vec![id.clone(), self.first.document_id.clone()],
            false => vec![id.clone()],
        };
        let has = |found: Vec<String>| ids.iter().all(|id| found.contains(id));
        let member = login(host, MEMBER)?;
        let local = host.reactor.local();
        let kind = Filter {
            document_type: Some(ph_examples::SPRINT.into()),
            ..Default::default()
        };
        let below = Filter {
            parent_id: Some(self.drive.document_id.clone()),
            ..Default::default()
        };
        let all = Filter::default();
        let visible = |_: &str| true;
        let window = || Window {
            offset: 0,
            limit: 10,
            visible: &visible,
        };
        let names = |docs: Vec<Document>| docs.into_iter().map(|doc| doc.header.id).collect();
        let mut failed = vec![];
        let mut note = |step: &str, found: Result<Vec<String>>| match found {
            Ok(found) if has(found.clone()) => {}
            Ok(_) => failed.push(format!("{step}: missing")),
            Err(error) => failed.push(format!("{step}: {error:#}")),
        };
        for (name, filter) in [("type", &kind), ("parent", &below), ("all", &all)] {
            let find = member.find(filter).await;
            note(&format!("find {name}"), find.map(names));
            let find = member
                .find(&Filter {
                    include_deleted: true,
                    ..filter.clone()
                })
                .await;
            note(&format!("find deleted {name}"), find.map(names));
            if name != "all" {
                let page = member.find_page(filter, 0..10).await;
                note(&format!("page {name}"), page.map(|page| names(page.0)));
            }
            let page = local.find_after(filter, None, 10, &visible).await;
            if name != "parent" {
                note(&format!("after {name}"), page.map(|page| names(page.0)));
            }
        }
        // Each page has one document or none, and the next one goes on behind it.
        let pages = async {
            let (mut found, mut after) = (vec![], None);
            loop {
                let (page, next) = local
                    .find_after(&kind, after.as_deref(), 1, &visible)
                    .await?;
                found.extend(names(page));
                after = next;
                if after.is_none() {
                    return Ok(found);
                }
            }
        };
        note("small pages", pages.await);
        let pages = async {
            let pages = local.drive_pages(&self.drive, visible).await?;
            let pages = pages.context("no drive")?;
            let (mut found, mut after) = (vec![], None);
            loop {
                let page = Page {
                    folder: None,
                    kind: None,
                    after,
                    limit: 1,
                };
                let (nodes, next) = pages.page(&page).await?;
                found.extend(nodes.into_iter().map(|node| node.id));
                after = next;
                if after.is_none() {
                    return Ok(found);
                }
            }
        };
        note("small pages of the drive", pages.await);
        let edges = member
            .edge_page(&self.drive, false, None, false, 0..10)
            .await;
        let edges = edges.map(|page| page.0.into_iter().map(|edge| edge.target_id).collect());
        note("edges", edges);
        let related = member
            .related_page(&self.drive, false, None, None, 0..10)
            .await;
        note("related", related.map(|page| names(page.0)));
        note("readable", member.readable_documents().await);
        let mut after = None;
        let found = local.summaries("main", &mut after).await;
        note(
            "summaries",
            found.map(|all| all.into_iter().map(|one| one.id).collect()),
        );
        let both_ids = [self.first.document_id.clone(), id.clone()];
        let found = local.summaries_of("main", &both_ids).await;
        note(
            "summaries_of",
            found.map(|all| all.into_iter().map(|one| one.id).collect()),
        );
        let mut listed = vec![];
        let done = local.list_all("main", |one| listed.push(one.id)).await;
        note("list_all", done.map(|()| listed));
        let mut listed = vec![];
        let done = local
            .outlines(&both_ids, "main", |one| listed.push(one.header.id))
            .await;
        note("outlines", done.map(|()| listed));
        let slugs = ["first".to_owned(), "other".to_owned()];
        note("slugs", local.ids_of_slugs("main", &slugs).await);
        for (by_slug, names) in [(true, &slugs), (false, &both_ids)] {
            let found = local.named(names, by_slug, &all, &visible).await;
            note(
                "named",
                found.map(|all| all.into_iter().map(|one| one.1).collect()),
            );
        }
        let related = local.find_page(&below, &window()).await;
        note("local related", related.map(|page| names(page.0)));
        let drive = async {
            let pages = local.drive_pages(&self.drive, visible).await?;
            let pages = pages.context("no drive")?;
            let page = Page {
                folder: None,
                kind: None,
                after: None,
                limit: 10,
            };
            let mut nodes = pages.page(&page).await?.0;
            nodes.extend(pages.nodes([id.as_str()]).await?);
            let page: Vec<_> = nodes.into_iter().map(|node| node.id).collect();
            let below = pages.descendants(id).await?;
            anyhow::ensure!(below.len() == 1, "no descendants");
            let listing = pages.listing().await?;
            anyhow::ensure!(ids.iter().all(|id| listing.get(id).is_some()), "no listing");
            Ok(page)
        };
        note("drive", drive.await);
        let drive = async {
            let client = Client::from(host.reactor.clone());
            anyhow::ensure!(client.drive(&self.drive).has_file(id).await?, "no file");
            Ok(ids.clone())
        };
        note("client drive", drive.await);
        // Nobody may take the damaged one for a document that does not exist.
        let known = async {
            let key = &self.first;
            let pages = local.drive_pages(&self.drive, visible).await?;
            let pages = pages.context("no drive")?;
            let node = pages.node(&key.document_id).await;
            anyhow::ensure!(!matches!(node, Ok(None)), "the node is gone");
            anyhow::ensure!(!matches!(local.get(key).await, Ok(None)), "it is gone");
            if let Err(error) = member.read_document(key, None).await {
                anyhow::ensure!(ph_reactor::damage(&error).is_some(), "{error:#}");
            }
            let name = std::slice::from_ref(&key.document_id);
            match member.find_named(&all, name, false, 0..1).await {
                Ok((found, _)) => anyhow::ensure!(!found.is_empty(), "nobody has it"),
                Err(error) => anyhow::ensure!(ph_reactor::damage(&error).is_some(), "{error:#}"),
            }
            Ok(ids.clone())
        };
        note("known", known.await);

        let server = Client::from(host.reactor.clone());
        for key in match both {
            true => vec![&self.other, &self.first],
            false => vec![&self.other],
        } {
            let sync = async {
                set(&server, key, text).await.context("edit")?;
                self.exchange(host).await.context("poll")?;
                anyhow::ensure!(goal(&self.client, key).await? == text, "not polled");
                let back = format!("{text} back");
                set(&self.client, key, &back).await?;
                self.exchange(host).await.context("push")?;
                anyhow::ensure!(goal(&server, key).await? == back, "not pushed");
                anyhow::ensure!(
                    !self.client.read().require(&self.first).await?.deleted(),
                    "lost"
                );
                Ok(ids.clone())
            };
            note("sync", sync.await);
        }
        Ok(failed)
    }
}
async fn set(client: &Client, key: &DocumentKey, text: &str) -> Result<()> {
    let action = Action::new("SET_GOAL", json!({"goal": text}));
    client.apply(key, action).await?;
    Ok(())
}

/// Each record of the file is damaged once, and repaired after that.
async fn damage_each(kind: &str, limit: Option<usize>) -> Result<()> {
    let files = Files::new(kind).await?;
    let (mut n, mut failed) = (0, vec![]);
    while let Some((namespace, key)) = files.records().await?.get(n) {
        let case = format!("{kind} {limit:?} {namespace} {key}");
        let mut note = |step: &str, found: Vec<String>| {
            failed.extend(
                found
                    .into_iter()
                    .map(|text| format!("{case}: {step}{text}")),
            );
        };
        files.store.damage(namespace, key);
        match open_with(with_drives()?, &files.store, limit).await {
            Err(error) => {
                note("start: ", vec![format!("{error:#}")]);
                files.store.damaged.lock().unwrap().clear();
            }
            Ok(host) => {
                note("", files.failures(&host, false, &format!("{n}")).await?);
                files.exchange(&host).await.ok();
                for key in [&files.first, &files.drive] {
                    if let Err(error) = host.reactor.rebuild(key).await {
                        note("rebuild: ", vec![format!("{error:#}")]);
                    }
                }
                let after = files.failures(&host, true, &format!("{n} after")).await?;
                note("after: ", after);
                let damaged = std::mem::take(&mut *files.store.damaged.lock().unwrap());
                if !damaged.is_empty() {
                    note("not repaired", vec![String::new()]);
                }
            }
        }
        n += 1;
    }
    anyhow::ensure!(n > 8, "only {n} records");
    anyhow::ensure!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}
#[tokio::test]
async fn a_damaged_record_of_a_file_costs_only_the_file() -> Result<()> {
    let kinds = [ph_examples::DRIVE, document_drive::ID];
    let cases = kinds.map(|kind| [None, Some(8)].map(|limit| damage_each(kind, limit)));
    let failed = futures::future::join_all(cases.into_iter().flatten()).await;
    let failed = failed.into_iter().filter_map(Result::err);
    let failed: Vec<_> = failed.map(|error| format!("{error:#}")).collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}
