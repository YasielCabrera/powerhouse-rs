//! A drive moves between two objects that are one server. Each object is here a
//! server in memory. The test carries the questions between them, loses some of
//! the answers, and ends the objects.
use crate::{
    every::{Log, every},
    watched::{Pause, Watched},
};
use anyhow::{Context, Result, ensure};
use axum::{
    body::{Body, to_bytes},
    extract::Request,
    http::StatusCode,
    response::Response,
};
use ph_api::{HOME, Peers};
use ph_attachments::{Blobs, Memory, Options, Service};
use ph_extensions::{Code, NodeOptions, PackageEntry, PackageHost, isolate::TriesLater};
use ph_identity::AuthorizationPolicy;
use ph_packages::{Artifact, ExtensionEntry, PackageManifest, VerifiedPackage};
use ph_rt::duty::Budget;
use ph_runtime::{AppKey, Aside, Claims, Models, Runtime, now};
use ph_sdk::Action;
use ph_store::{MemoryStore, Store};
use ph_switchboard::{Config, Embedded, Objects, Parts, Services};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tower::ServiceExt;

const ADMIN: &str = "0x00000000000000000000000000000000000000aa";
const MEMBER: &str = "0x00000000000000000000000000000000000000bb";
const OTHER: &str = "0x00000000000000000000000000000000000000cc";
const CREATE: &str = "mutation ($type: String!, $parent: String) {
    made: createEmptyDocument(documentType: $type, parentIdOrSlug: $parent) { id }}";
const EDIT: &str = "mutation ($id: String!, $actions: [JSONObject!]!) {
    mutateDocument(documentIdentifier: $id, actions: $actions) { id }}";
const RENAME: &str = "mutation ($id: String!, $name: String!) {
    renameDocument(documentIdentifier: $id, name: $name) { id }}";
const READ: &str = "query ($id: String!) { document(identifier: $id) { document { id } }}";
const OPERATIONS: &str = r#"query ($id: String!, $cursor: String) {
    found: documentOperations(filter: { documentIdOrSlug: $id, scopes: ["global"] },
        paging: { limit: 100, cursor: $cursor }) {
    items { index skip action { input } } hasNextPage cursor }}"#;
const MOVE: &str = "mutation ($id: String!, $to: Int!) {
    moved: moveDrive(driveId: $id, toObject: $to) { state error }}";
const STATE: &str = "query ($id: String!) { move: driveMove(driveId: $id) {
    driveId object toObject state documents copied error }}";
const CANCEL: &str = "mutation ($id: String!) { cancelDriveMove(driveId: $id) }";
const DRIVE: &str = "powerhouse/reactor-drive";
const SPRINT: &str = "lab/sprint";

struct Object {
    runtime: Runtime,
    services: Embedded,
}
#[derive(Default)]
struct Wire {
    objects: [RwLock<Option<Arc<Object>>>; 2],
    /// Some steps of a move do not arrive, and the answers of some are lost.
    loses: AtomicBool,
    steps: AtomicUsize,
    /// The other object never hears that this drive stays.
    lost: Mutex<Option<String>>,
}
impl Wire {
    fn object(&self, object: usize) -> Result<Arc<Object>> {
        let object = self.objects[object].read().unwrap().clone();
        object.context("this object is down")
    }
}
#[ph_api::async_trait]
impl Peers for Wire {
    async fn ask(&self, object: usize, question: String) -> Result<String> {
        let mut luck = 0;
        if question.contains(r#""kind":"move""#) && self.loses.load(SeqCst) {
            // The same numbers in each run, without a short period.
            let step = self.steps.fetch_add(1, SeqCst) as u64;
            luck = (step * step).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 60;
        }
        ensure!(!(3..5).contains(&luck), "the step does not arrive");
        let lost = self.lost.lock().unwrap().clone();
        let lost = lost.is_some_and(|drive| question.contains(&drive));
        ensure!(
            !(lost && question.contains(r#""step":"drop""#)),
            "the other object is away"
        );
        let object = self.object(object)?;
        let answer = object.services.answer_object(&question).await?;
        ensure!(!(11..13).contains(&luck), "the answer is lost");
        Ok(answer)
    }
    async fn send(&self, object: usize, request: Request) -> Result<Response> {
        let router = self.object(object)?.services.router();
        Ok(router.oneshot(request).await?)
    }
}

/// What is wrong with a package that has tables.
#[derive(Clone, Copy)]
enum Broken {
    Files,
    Code,
    /// The platform tries it again after a while.
    Pause,
}
impl Broken {
    fn models(self) -> Result<Models> {
        let package = "lab/tables".to_owned();
        Ok(match self {
            Self::Files => Models {
                aside: Some(vec![Aside {
                    package,
                    reason: anyhow::anyhow!("the storage lost a file"),
                }]),
                ..Default::default()
            },
            Self::Code | Self::Pause => Models {
                packages: vec![with_tables(&package)?],
                ..Default::default()
            },
        })
    }
}
fn with_tables(name: &str) -> Result<VerifiedPackage> {
    const CODE: &[u8] = b"export const Entry = {};";
    let mut package = PackageManifest::new(name);
    let files = ["entry.js", "library/kysely.js"].map(|path| Artifact {
        path: path.into(),
        sha256: ph_packages::sha256(CODE),
    });
    package.artifacts.extend(files);
    package.extensions.push(ExtensionEntry {
        kind: "processor".into(),
        export: "Entry".into(),
        path: "entry.js".into(),
        options: json!({}),
    });
    let package = serde_json::to_vec(&package)?;
    Ok(ph_packages::verify_files(&package, |_| Ok(CODE.to_vec()))?)
}
/// A platform where no code starts.
struct Nothing(Broken);
#[ph_api::async_trait]
impl PackageHost for Nothing {
    async fn start(
        &self,
        _: &PackageEntry,
        _: &NodeOptions,
        _: Option<&ph_api::Host>,
    ) -> Result<Arc<dyn Code>> {
        Err(match self.0 {
            Broken::Pause => TriesLater("the code threw".into()).into(),
            _ => anyhow::anyhow!("the code threw"),
        })
    }
}

struct Server {
    wire: Arc<Wire>,
    key: AppKey,
    user: AppKey,
    stores: [Arc<dyn Store>; 2],
    files: [Arc<Memory>; 2],
    /// What the processors of both objects got.
    log: Log,
}
impl Server {
    async fn open() -> Result<Self> {
        let store = || -> Arc<dyn Store> { Arc::new(MemoryStore::default()) };
        Self::over([store(), store()]).await
    }
    async fn over(stores: [Arc<dyn Store>; 2]) -> Result<Self> {
        let server = Self {
            wire: Default::default(),
            key: AppKey::generate(),
            user: AppKey::generate(),
            stores,
            files: Default::default(),
            log: Default::default(),
        };
        for object in [0, 1] {
            server.start(object).await?;
        }
        let home = server.object(HOME);
        for address in [ADMIN, MEMBER, OTHER] {
            let account = Claims {
                address: address.into(),
                chain_id: 1,
                network_id: "eip155".into(),
                app_key: server.user.did().into(),
                expires_at: None,
            };
            let credentials = &home.services.api.host.credentials;
            credentials
                .change(move |all| all.grant(&account, None))
                .await?;
        }
        Ok(server)
    }
    /// Start an object with what its store has.
    async fn start(&self, own: usize) -> Result<()> {
        self.start_with(own, true, None).await
    }
    async fn start_with(&self, own: usize, processor: bool, broken: Option<Broken>) -> Result<()> {
        let mut config = Config::default();
        config.node.memory = true;
        config.node.examples = true;
        config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
        config.authorization.admins.push(ADMIN.into());
        config.for_object(own, 2)?;
        let (store, node) = (self.stores[own].clone(), config.node.clone());
        let models = broken.map(Broken::models).transpose()?.unwrap_or_default();
        let parts = ph_runtime::Parts::with_models(store, self.key.clone(), None, models, node);
        let runtime = Runtime::assemble(parts.await?).await?;
        let mut parts = Parts::new(config, &runtime);
        let reactor = runtime.reactor().clone();
        parts.attachments = Some(Service::over(reactor, self.files[own].clone()));
        parts.packages = broken.map(|broken| -> Arc<dyn PackageHost> { Arc::new(Nothing(broken)) });
        let files = self.files.clone();
        parts.objects = Some(Objects {
            own,
            count: 2,
            peers: self.wire.clone(),
            files: Some(Arc::new(move |object| -> Arc<dyn Blobs> {
                files[object].clone()
            })),
        });
        let log = self.log.clone();
        let parts = parts.setup(move |_, services| {
            if processor {
                services.processor(every("every", &log, json!({}))?);
            }
            Ok(())
        });
        let services = Services::build(parts).await?;
        let object = Arc::new(Object { runtime, services });
        *self.wire.objects[own].write().unwrap() = Some(object);
        Ok(())
    }
    /// End an object without a word to it, and start it again.
    async fn restart(&self, object: usize) -> Result<()> {
        self.wire.objects[object].write().unwrap().take();
        self.start(object).await
    }
    fn object(&self, object: usize) -> Arc<Object> {
        self.wire.object(object).expect("it runs")
    }
    async fn call(
        &self,
        object: usize,
        user: &str,
        query: &str,
        variables: Value,
    ) -> Result<(StatusCode, Value)> {
        let token = self.user.bearer(user, "eip155", 1, now(), 3600, None)?;
        let body = json!({ "query": query, "variables": variables });
        let request = Request::post("/graphql")
            .header("host", "localhost")
            .header("content-type", "application/json")
            .header("authorization", token)
            .body(Body::from(body.to_string()))?;
        let answer = self.wire.object(object)?.services.router();
        let answer = answer.oneshot(request).await?;
        let status = answer.status();
        let body = to_bytes(answer.into_body(), 1 << 24).await?;
        Ok((status, serde_json::from_slice(&body)?))
    }
    async fn ask(&self, user: &str, query: &str, variables: Value) -> Result<Value> {
        let (status, answer) = self.call(HOME, user, query, variables).await?;
        ensure!(
            status == 200 && answer["errors"].is_null(),
            "{status} {answer}"
        );
        Ok(answer["data"].clone())
    }
    /// The code of a refusal.
    async fn refusal(&self, query: &str, variables: Value) -> Result<(String, String)> {
        let (_, answer) = self.call(HOME, ADMIN, query, variables).await?;
        let error = &answer["errors"][0];
        let code = error["extensions"]["code"].as_str();
        let code = code.with_context(|| answer.to_string())?.to_owned();
        Ok((code, error["message"].to_string()))
    }
    async fn create(&self, kind: &str, parent: Option<&str>) -> Result<String> {
        let made = json!({ "type": kind, "parent": parent });
        let made = self.ask(MEMBER, CREATE, made).await?;
        Ok(made["made"]["id"].as_str().context("no document")?.into())
    }
    /// A drive of the member in this object.
    async fn drive(&self, object: usize) -> Result<String> {
        loop {
            let id = self.create(DRIVE, None).await?;
            if self.has(object, &id).await? {
                return Ok(id);
            }
        }
    }
    /// The document changes its drive.
    async fn reparent(&self, id: &str, from: &str, to: &str) -> Result<()> {
        let goes = "mutation ($from: String!, $to: String!, $id: String!) {
            moveRelationship(sourceParentIdentifier: $from, targetParentIdentifier: $to,
                targetIdentifier: $id, relationshipType: \"drive/child\") { source { id } }}";
        let ids = json!({ "from": from, "to": to, "id": id });
        self.ask(MEMBER, goes, ids).await?;
        Ok(())
    }
    async fn has(&self, object: usize, id: &str) -> Result<bool> {
        let object = self.object(object);
        object.runtime.reactor().is_document_id_taken(id).await
    }
    async fn state(&self, drive: &str) -> Result<Value> {
        let state = self.ask(ADMIN, STATE, json!({ "id": drive })).await?;
        Ok(state["move"].clone())
    }
    /// All processors get what they still lack.
    async fn process(&self) -> Result<()> {
        for object in [0, 1] {
            for runner in &self.object(object).services.processors {
                runner.catch_up().await?;
            }
        }
        Ok(())
    }
    /// The work of an object for its moves, one step at a time.
    async fn step(&self, object: usize) -> Result<()> {
        let object = self.object(object);
        let duties = object.services.duties();
        let moves = duties
            .iter()
            .find(|d| d.name() == "powerhouse/objects/moves");
        let budget = Budget::new(1, 1000);
        moves.context("no moves")?.pass(&budget).await?;
        Ok(())
    }
    /// Work until the drive rests or its move failed.
    async fn finish(&self, drive: &str) -> Result<Value> {
        loop {
            let state = self.state(drive).await?;
            if ["RESTS", "FAILED"].contains(&state["state"].as_str().unwrap_or_default()) {
                return Ok(state);
            }
            for object in [0, 1] {
                self.step(object).await?;
            }
        }
    }
    /// The history of names that a document got, and the number of its rows.
    /// The log has more rows than names if a write arrives after a newer one.
    /// The newer one is then written again behind it, and the `skip` of the
    /// late write takes the first copy back.
    async fn names(&self, id: &str) -> Result<(Vec<String>, usize)> {
        let (mut rows, mut cursor) = (vec![], Value::Null);
        loop {
            let page = json!({ "id": id, "cursor": cursor });
            let mut page = self.ask(MEMBER, OPERATIONS, page).await?["found"].take();
            let items = page["items"].as_array().context("no operations")?;
            rows.extend(items.iter().cloned());
            if page["hasNextPage"] != true {
                break;
            }
            cursor = page["cursor"].take();
        }
        let (mut names, mut end) = (vec![], rows.len());
        for (index, row) in rows.iter().enumerate() {
            ensure!(row["index"] == index, "{id} has {row} at {index}");
        }
        while let Some(last) = end.checked_sub(1) {
            let name = rows[last]["action"]["input"]["name"].as_str();
            names.push(name.context("no name")?.to_owned());
            let skip = rows[last]["skip"].as_u64().context("no skip")?;
            end = last - usize::try_from(skip)?;
        }
        Ok((names, rows.len()))
    }
}

/// The names that the server accepted, by document.
#[derive(Default)]
struct Written(Mutex<BTreeMap<String, Vec<String>>>, AtomicUsize);
impl Written {
    /// Write a document like a client: the same request again if the server
    /// has no time for it. Returns how often it had to wait. The server knows
    /// an action with an ID again, but not a request without one.
    async fn write(&self, server: &Server, id: &str, has_id: bool) -> Result<usize> {
        let name = format!("Write {}", self.1.fetch_add(1, SeqCst));
        let (query, edit) = if has_id {
            let action = Action::new("SET_NAME", json!({ "name": name }));
            (EDIT, json!({ "id": id, "actions": [action] }))
        } else {
            (RENAME, json!({ "id": id, "name": name }))
        };
        for waits in 0.. {
            let (status, answer) = server.call(HOME, MEMBER, query, edit.clone()).await?;
            if status == 200 && answer["errors"].is_null() {
                let mut written = self.0.lock().unwrap();
                written.entry(id.into()).or_default().push(name);
                return Ok(waits);
            }
            let code = &answer["errors"][0]["extensions"]["code"];
            ensure!(status == 503 && code == "DRIVE_MOVING", "{status} {answer}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        unreachable!()
    }
    /// Each accepted write is there once, and nothing else. Returns how many
    /// were accepted, and the rows of the log that they have.
    async fn check(&self, server: &Server) -> Result<(usize, usize)> {
        let written = self.0.lock().unwrap().clone();
        let (mut accepted, mut rows) = (0, 0);
        for (id, mut names) in written {
            let (mut found, length) = server.names(&id).await?;
            found.sort();
            names.sort();
            ensure!(found == names, "{id} has {found:?}, not {names:?}");
            accepted += names.len();
            rows += length;
        }
        Ok((accepted, rows))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drive_moves_while_clients_write() -> Result<()> {
    // More clients than documents, so that they write the same ones at once.
    const DOCUMENTS: usize = 12;
    const CLIENTS: usize = 24;
    let server = Arc::new(Server::open().await?);
    let drive = server.drive(1).await?;
    let mut documents = vec![drive.clone()];
    for _ in 0..DOCUMENTS {
        documents.push(server.create(SPRINT, Some(&drive)).await?);
    }
    let (written, end) = (
        Arc::new(Written::default()),
        Arc::new(AtomicBool::default()),
    );
    let mut clients = vec![];
    for client in 0..CLIENTS {
        let (server, documents) = (server.clone(), documents.clone());
        let (written, end, drive) = (written.clone(), end.clone(), drive.clone());
        clients.push(tokio::spawn(async move {
            let mut made = 0;
            for n in client.. {
                if end.load(SeqCst) {
                    break;
                }
                // Not the drive itself, which has another action.
                let id = &documents[1 + n % (documents.len() - 1)];
                written.write(&server, id, client % 2 == 0).await?;
                if n % 16 == 0 {
                    let new = json!({ "type": SPRINT, "parent": drive });
                    let (status, answer) = server.call(HOME, MEMBER, CREATE, new).await?;
                    ensure!(status == 200 || status == 503, "{status} {answer}");
                    made += usize::from(status == 200);
                }
            }
            anyhow::Ok(made)
        }));
    }
    // There and back, so that both objects lose and get it.
    for to in [1, 2] {
        let order = json!({ "id": drive, "to": to });
        server.ask(ADMIN, MOVE, order).await?;
        let state = server.finish(&drive).await?;
        assert_eq!(state["object"], to, "{state}");
        assert_eq!(state["state"], "RESTS", "{state}");
        for id in &documents {
            assert!(server.has(to - 1, id).await? && !server.has(2 - to, id).await?);
        }
    }
    end.store(true, SeqCst);
    let mut made = 0;
    for client in clients {
        made += client.await??;
    }
    let (count, rows) = written.check(&server).await?;
    ensure!(count > 0, "nobody wrote");
    // The processors of the drive got each row of the log once, in one of the objects.
    server.process().await?;
    let mut given = BTreeMap::<String, usize>::new();
    for call in &*server.log.lock().unwrap() {
        let rows = call["rows"].as_array().into_iter().flatten();
        for row in rows.filter(|row| call["drive"] == drive && row[1] == "SET_NAME") {
            *given.entry(row.to_string()).or_default() += 1;
        }
    }
    let twice: Vec<_> = given.iter().filter(|(_, count)| **count != 1).collect();
    ensure!(twice.is_empty(), "{twice:?}");
    assert_eq!(given.len(), rows);
    let listed = r#"query ($id: String!) { found: documentOutgoingRelationships(
        sourceIdentifier: $id, relationshipType: "drive/child", paging: { limit: 1000 }) { items { id } }}"#;
    let children = server.ask(MEMBER, listed, json!({ "id": drive })).await?;
    let children = children["found"]["items"].as_array().map(Vec::len);
    assert_eq!(children, Some(DOCUMENTS + made));
    Ok(())
}

#[tokio::test]
async fn a_move_goes_on_after_lost_answers_and_ends() -> Result<()> {
    let states = ["PREPARING", "COPYING", "SWITCHING", "CLEANING"];
    let runs = states.iter().flat_map(|state| [(*state, 0), (*state, 1)]);
    for (run, (state, object)) in runs.enumerate() {
        let run = lossy(run, state, object).await;
        run.with_context(|| format!("object {object} ends in {state}"))?;
    }
    Ok(())
}
/// End this object in this state, and lose other answers in each run.
async fn lossy(run: usize, end: &str, object: usize) -> Result<()> {
    let server = Server::open().await?;
    let drive = server.drive(1).await?;
    let mut documents = vec![];
    for _ in 0..3 {
        documents.push(server.create(SPRINT, Some(&drive)).await?);
    }
    // A file that a document names.
    let old = server.object(1);
    let service = old.services.attachments.as_ref().context("attachments")?;
    let user = Default::default();
    let mut options = Options::new("a.txt", "text/plain");
    options.document_id = Some(documents[0].clone());
    let reserved = service.reserve(&user, options).await?;
    let file = service.put(&user, &reserved.reservation_id, "a file".into());
    let file = file.await?;
    drop(old);
    let gone = server.create(SPRINT, Some(&drive)).await?;
    let erase = "mutation ($id: String!) { deleteDocument(identifier: $id) }";
    server.ask(MEMBER, erase, json!({ "id": gone })).await?;
    let reactor = server.object(1).runtime.reactor().clone();
    reactor.purge(&gone).await?;
    drop(reactor);

    let written = Written::default();
    for id in &documents {
        written.write(&server, id, true).await?;
    }
    server.wire.steps.store(run * 10, SeqCst);
    server.wire.loses.store(true, SeqCst);
    let order = json!({ "id": drive, "to": 1 });
    // An administrator repeats it too.
    while server.ask(ADMIN, MOVE, order.clone()).await.is_err() {}
    let (mut ended, mut last) = (0, String::new());
    for n in 0.. {
        ensure!(n < 200, "no end: {last}");
        server.step(1).await?;
        let state = loop {
            if let Ok(state) = server.state(&drive).await {
                break state;
            }
        };
        last = state["state"].as_str().context("no state")?.to_owned();
        ensure!(last != "FAILED", "{state}");
        if last == "RESTS" {
            assert_eq!(state["object"], 1);
            break;
        }
        if last == end && ended < 2 {
            server.restart(object).await?;
            ended += 1;
        }
        if last == "PREPARING" || last == "CLEANING" {
            written
                .write(&server, &documents[n % 3], n % 2 == 0)
                .await?;
        }
    }
    server.wire.loses.store(false, SeqCst);
    written.check(&server).await?;
    for id in documents.iter().chain([&drive]) {
        assert!(server.has(0, id).await? && !server.has(1, id).await?);
    }
    let new = server.object(0);
    let service = new.services.attachments.as_ref().context("attachments")?;
    assert_eq!(service.stat(&file.hash).await?.size_bytes, 6);
    // Only the member can read them, there as well as here.
    let read = json!({ "id": documents[0] });
    let (_, answer) = server.call(HOME, OTHER, READ, read.clone()).await?;
    assert_eq!(answer["errors"][0]["extensions"]["code"], "NOT_FOUND");
    server.ask(MEMBER, READ, read).await?;
    // An erased document stays erased.
    let erased = new.runtime.reactor().markers().await?;
    assert_eq!(erased.len(), 1);
    assert!(erased[0].hidden, "it was protected");
    // Nothing stays that could go on.
    for store in &server.stores {
        for namespace in ["runtime.leaving", "runtime.arriving"] {
            assert!(store.scan(namespace, "", None, 9).await?.is_empty());
        }
    }
    ensure!(ended > 0, "it did not end");
    Ok(())
}

/// The clients wait for everything that a move reads after it closed the drive.
#[tokio::test]
async fn a_closed_drive_does_not_wait_until_its_history_is_read_again() -> Result<()> {
    let watched = Watched::new(Arc::new(MemoryStore::default()));
    let server = Server::over([Arc::new(MemoryStore::default()), watched.clone()]).await?;
    let drive = server.drive(1).await?;
    let id = server.create(SPRINT, Some(&drive)).await?;
    let order = json!({ "id": drive, "to": 1 });
    server.ask(ADMIN, MOVE, order).await?;
    loop {
        let state = server.state(&drive).await?;
        ensure!(state["state"] != "FAILED", "{state}");
        if state["state"] == "COPYING" && state["copied"] == 2 {
            break;
        }
        server.step(1).await?;
    }
    // The last search for files asks each document only for later operations.
    watched.take_logs();
    server.step(1).await?;
    let mut read = watched.take_logs();
    read.sort();
    let mut documents = [drive.clone(), id];
    documents.sort();
    assert_eq!(read, documents);
    assert_eq!(server.state(&drive).await?["state"], "SWITCHING");
    assert_eq!(server.finish(&drive).await?["object"], 1);
    Ok(())
}

/// The new object loses a package while the drive is on its way.
#[tokio::test]
async fn a_processor_that_is_gone_stops_no_drive() -> Result<()> {
    let server = Server::open().await?;
    let drive = server.drive(1).await?;
    server.process().await?;
    let order = json!({ "id": drive, "to": 1 });
    server.ask(ADMIN, MOVE, order).await?;
    while server.state(&drive).await?["state"] != "SWITCHING" {
        server.step(1).await?;
    }
    // Neither object answers for it now, and a client has to repeat.
    let (status, answer) = server
        .call(HOME, MEMBER, READ, json!({ "id": drive }))
        .await?;
    assert_eq!(status, 503, "{answer}");
    server.wire.objects[0].write().unwrap().take();
    server.start_with(0, false, None).await?;
    assert_eq!(server.finish(&drive).await?["object"], 1);
    server.ask(MEMBER, READ, json!({ "id": drive })).await?;
    Ok(())
}

/// An object reserves the names of a new document for a while.
#[tokio::test]
async fn a_new_document_is_found_after_its_drive_moved() -> Result<()> {
    let server = Server::open().await?;
    let drive = server.drive(HOME).await?;
    let id = server.create(SPRINT, Some(&drive)).await?;
    let slug = "mutation ($id: String!, $actions: [JSONObject!]!) {
        mutateDocument(documentIdentifier: $id, actions: $actions) { slug }}";
    let action = json!({ "type": "SET_SLUG", "scope": "header", "input": { "slug": "new" } });
    let edit = json!({ "id": id, "actions": [action] });
    server.ask(MEMBER, slug, edit).await?;
    server
        .ask(ADMIN, MOVE, json!({ "id": drive, "to": 2 }))
        .await?;
    assert_eq!(server.finish(&drive).await?["object"], 2);
    let written = Written::default();
    written.write(&server, &id, true).await?;
    for name in ["new", &id] {
        let found = server.ask(MEMBER, READ, json!({ "id": name })).await?;
        assert_eq!(found["document"]["document"]["id"], id);
    }
    Ok(())
}

#[tokio::test]
async fn a_drive_stays_if_an_administrator_wants_it() -> Result<()> {
    let server = Server::open().await?;
    let drive = server.drive(1).await?;
    let id = server.create(SPRINT, Some(&drive)).await?;
    let written = Written::default();
    let order = json!({ "id": drive, "to": 1 });
    for wanted in ["PREPARING", "COPYING"] {
        server.ask(ADMIN, MOVE, order.clone()).await?;
        while server.state(&drive).await?["state"] != wanted {
            server.step(1).await?;
        }
        if wanted == "COPYING" {
            // Clients can read, and repeat what they write.
            server.ask(MEMBER, READ, json!({ "id": id })).await?;
            let action = Action::new("SET_NAME", json!({ "name": "Later" }));
            let edit = json!({ "id": id, "actions": [action] });
            let (status, answer) = server.call(HOME, MEMBER, EDIT, edit).await?;
            assert_eq!(status, 503, "{answer}");
            // The same order again changes nothing.
            let moved = server.ask(ADMIN, MOVE, order.clone()).await?;
            assert_eq!(moved["moved"]["state"], "COPYING");
        }
        server.ask(ADMIN, CANCEL, json!({ "id": drive })).await?;
        let state = server.finish(&drive).await?;
        assert_eq!(state["object"], 2);
        assert_eq!(state["state"], "FAILED");
        let reason = state["error"].to_string();
        assert!(reason.contains("cancelled"), "{reason}");
        written.write(&server, &id, true).await?;
        assert!(!server.has(0, &id).await? && !server.has(0, &drive).await?);
    }
    server.ask(ADMIN, CANCEL, json!({ "id": drive })).await?;
    assert_eq!(server.state(&drive).await?["state"], "RESTS");
    server.ask(ADMIN, MOVE, order).await?;
    assert_eq!(server.finish(&drive).await?["object"], 1);
    assert_eq!(written.check(&server).await?.0, 2);
    Ok(())
}

#[tokio::test]
async fn a_drive_that_stays_does_not_stop_the_next_move() -> Result<()> {
    let server = Server::open().await?;
    // The work goes on in the order of the names.
    let mut drives = [server.drive(1).await?, server.drive(1).await?];
    drives.sort();
    let [stays, moves] = drives;
    *server.wire.lost.lock().unwrap() = Some(stays.clone());
    let order = |id: &str| json!({ "id": id, "to": 1 });
    server.ask(ADMIN, MOVE, order(&stays)).await?;
    server.ask(ADMIN, CANCEL, json!({ "id": stays })).await?;
    server.step(1).await?;
    server.step(1).await?;
    assert_eq!(server.state(&stays).await?["state"], "UNDOING");

    server.ask(ADMIN, MOVE, order(&moves)).await?;
    for _ in 0..100 {
        if server.state(&moves).await?["state"] == "RESTS" {
            break;
        }
        server.step(1).await?;
    }
    assert_eq!(server.state(&moves).await?["object"], 1);
    assert_eq!(server.state(&stays).await?["state"], "UNDOING");
    server.wire.lost.lock().unwrap().take();
    let state = server.finish(&stays).await?;
    assert_eq!(
        (&state["state"], &state["object"]),
        (&json!("FAILED"), &json!(2))
    );
    Ok(())
}

/// The end of the first move must not remove what came with the second one.
#[tokio::test]
async fn a_document_can_leave_a_drive_that_stays() -> Result<()> {
    let server = Server::open().await?;
    let [stays, moves] = [server.drive(1).await?, server.drive(1).await?];
    let sprint = server.create(SPRINT, Some(&stays)).await?;
    *server.wire.lost.lock().unwrap() = Some(stays.clone());
    let order = |id: &str| json!({ "id": id, "to": 1 });
    server.ask(ADMIN, MOVE, order(&stays)).await?;
    // The other object hears which documents come.
    server.step(1).await?;
    server.ask(ADMIN, CANCEL, json!({ "id": stays })).await?;
    server.step(1).await?;
    assert_eq!(server.state(&stays).await?["state"], "UNDOING");

    server.reparent(&sprint, &stays, &moves).await?;
    server.ask(ADMIN, MOVE, order(&moves)).await?;
    for _ in 0..8 {
        server.step(1).await?;
    }
    server.wire.lost.lock().unwrap().take();
    let state = server.finish(&moves).await?;
    assert_eq!(
        (&state["state"], &state["object"]),
        (&json!("RESTS"), &json!(1))
    );
    assert_eq!(server.finish(&stays).await?["state"], "FAILED");
    assert!(server.has(0, &sprint).await? && !server.has(0, &stays).await?);
    let found = server.ask(MEMBER, READ, json!({ "id": sprint })).await?;
    assert_eq!(found["document"]["document"]["id"], sprint);
    Ok(())
}

/// The other object still expects the document with the first drive.
#[tokio::test]
async fn a_drive_takes_writes_while_an_earlier_move_ends() -> Result<()> {
    let server = Server::open().await?;
    let [stays, moves] = [server.drive(1).await?, server.drive(1).await?];
    let sprint = server.create(SPRINT, Some(&stays)).await?;
    *server.wire.lost.lock().unwrap() = Some(stays.clone());
    let order = |id: &str| json!({ "id": id, "to": 1 });
    server.ask(ADMIN, MOVE, order(&stays)).await?;
    server.step(1).await?;
    server.ask(ADMIN, CANCEL, json!({ "id": stays })).await?;
    server.step(1).await?;
    assert_eq!(server.state(&stays).await?["state"], "UNDOING");

    // It changes its drive after the second move began.
    server.ask(ADMIN, MOVE, order(&moves)).await?;
    server.reparent(&sprint, &stays, &moves).await?;
    for n in 0..4 {
        server.step(1).await?;
        assert_eq!(server.state(&moves).await?["state"], "PREPARING");
        let name = json!({ "id": sprint, "name": format!("Name {n}") });
        server.ask(MEMBER, RENAME, name).await?;
    }
    server.wire.lost.lock().unwrap().take();
    let state = server.finish(&moves).await?;
    assert_eq!(
        (&state["state"], &state["object"]),
        (&json!("RESTS"), &json!(1))
    );
    assert_eq!(server.finish(&stays).await?["state"], "FAILED");
    assert!(server.has(0, &sprint).await?);
    server.ask(MEMBER, READ, json!({ "id": sprint })).await?;
    Ok(())
}

/// It leaves the drive while the files of the drive go over.
#[tokio::test]
async fn a_document_that_left_its_drive_takes_writes() -> Result<()> {
    let server = Server::open().await?;
    let [moves, stays] = [server.drive(1).await?, server.drive(1).await?];
    let sprint = server.create(SPRINT, Some(&moves)).await?;
    server
        .ask(ADMIN, MOVE, json!({ "id": moves, "to": 1 }))
        .await?;
    server.reparent(&sprint, &moves, &stays).await?;
    assert_eq!(server.finish(&moves).await?["object"], 1);
    let name = json!({ "id": sprint, "name": "Later" });
    server.ask(MEMBER, RENAME, name).await?;
    assert!(server.has(1, &sprint).await? && !server.has(0, &sprint).await?);
    Ok(())
}

/// The store wrote that the drive takes no writes, but its answer is lost.
#[tokio::test]
async fn a_drive_takes_writes_after_an_outage_and_a_cancelled_move() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let server = Server::over([Arc::new(MemoryStore::default()), store.clone()]).await?;
    let drive = server.drive(1).await?;
    let sprint = server.create(SPRINT, Some(&drive)).await?;
    server
        .ask(ADMIN, MOVE, json!({ "id": drive, "to": 1 }))
        .await?;
    *store.unanswered.lock().unwrap() = Some("runtime.leaving");
    server.step(1).await?;
    assert!(store.unanswered.lock().unwrap().is_none());
    server.ask(ADMIN, CANCEL, json!({ "id": drive })).await?;
    assert_eq!(server.finish(&drive).await?["state"], "FAILED");
    let name = json!({ "id": sprint, "name": "Later" });
    server.ask(MEMBER, RENAME, name).await?;
    Ok(())
}

/// The store is slow at the moment in which the failed move is forgotten.
#[tokio::test]
async fn a_new_move_survives_the_end_of_a_failed_one() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let server = Server::over([Arc::new(MemoryStore::default()), store.clone()]).await?;
    let drive = server.drive(1).await?;
    let order = json!({ "id": drive, "to": 1 });
    let cancel = || server.ask(ADMIN, CANCEL, json!({ "id": drive }));
    server.ask(ADMIN, MOVE, order.clone()).await?;
    cancel().await?;
    assert_eq!(server.finish(&drive).await?["state"], "FAILED");

    let gate = Pause {
        namespace: "runtime.leaving",
        read: Default::default(),
        resume: Default::default(),
    };
    *store.gate.lock().unwrap() = Some(gate.clone());
    // This clock goes on as soon as everything waits.
    tokio::time::pause();
    let begins = async {
        gate.read.notified().await;
        let mut begins = std::pin::pin!(server.ask(ADMIN, MOVE, order));
        let early = tokio::time::timeout(Duration::from_secs(1), &mut begins).await;
        gate.resume.notify_one();
        match early {
            Ok(begun) => begun,
            Err(_) => begins.await,
        }
    };
    let (cancelled, begun) = tokio::join!(cancel(), begins);
    tokio::time::resume();
    cancelled?;
    begun?;
    let rows = store.scan("runtime.leaving", "", None, 10).await?;
    let state = server.state(&drive).await?;
    assert_eq!((&state["state"], rows.len()), (&json!("PREPARING"), 1));
    assert_eq!(server.finish(&drive).await?["object"], 1);
    Ok(())
}

/// Its first drive can move while it comes back with the second one.
#[tokio::test]
async fn a_drive_takes_no_document_that_still_comes_with_another() -> Result<()> {
    let server = Server::open().await?;
    let [first, second] = [server.drive(1).await?, server.drive(1).await?];
    let mut sprints = vec![];
    // More than one step brings.
    for _ in 0..70 {
        sprints.push(server.create(SPRINT, Some(&second)).await?);
    }
    sprints.sort();
    let sprint = &sprints[0];
    server.reparent(sprint, &second, &first).await?;
    server.reparent(sprint, &first, &second).await?;
    let to = |id: &str, to: usize| json!({ "id": id, "to": to });
    server.ask(ADMIN, MOVE, to(&second, 1)).await?;
    server.finish(&second).await?;
    server.ask(ADMIN, MOVE, to(&second, 2)).await?;
    while !server.has(1, sprint).await? {
        server.step(0).await?;
    }
    assert!(!server.has(1, &second).await?);

    server.ask(ADMIN, MOVE, to(&first, 1)).await?;
    for _ in 0..8 {
        server.step(1).await?;
    }
    let state = server.state(&first).await?;
    assert_eq!(
        (&state["state"], &state["object"]),
        (&json!("RESTS"), &json!(1))
    );
    assert_eq!(server.finish(&second).await?["object"], 2);
    let name = json!({ "id": sprint, "name": "Later" });
    server.ask(MEMBER, RENAME, name).await?;
    Ok(())
}

/// An object that still removes a drive takes none of its documents back.
#[tokio::test]
async fn a_document_can_come_back_while_its_first_drive_is_removed() -> Result<()> {
    let server = Server::open().await?;
    let [leaves, comes] = [server.drive(1).await?, server.drive(0).await?];
    let mut sprints = vec![];
    // More than one step removes.
    for _ in 0..70 {
        sprints.push(server.create(SPRINT, Some(&leaves)).await?);
    }
    sprints.sort();
    let sprint = &sprints[0];
    server
        .ask(ADMIN, MOVE, json!({ "id": leaves, "to": 1 }))
        .await?;
    while server.has(1, sprint).await? {
        server.step(1).await?;
    }
    assert_eq!(server.state(&leaves).await?["state"], "CLEANING");

    server.reparent(sprint, &leaves, &comes).await?;
    server
        .ask(ADMIN, MOVE, json!({ "id": comes, "to": 2 }))
        .await?;
    for _ in 0..4 {
        server.step(0).await?;
    }
    // It begins again with the first documents.
    server.restart(1).await?;
    let state = server.finish(&comes).await?;
    assert_eq!(
        (&state["state"], &state["object"]),
        (&json!("RESTS"), &json!(2))
    );
    assert_eq!(server.finish(&leaves).await?["object"], 1);
    assert!(server.has(1, sprint).await?);
    let found = server.ask(MEMBER, READ, json!({ "id": sprint })).await?;
    assert_eq!(found["document"]["document"]["id"], **sprint);
    let name = json!({ "id": sprint, "name": "Later" });
    server.ask(MEMBER, RENAME, name).await?;
    Ok(())
}

#[tokio::test]
async fn a_move_that_would_lose_something_does_not_begin() -> Result<()> {
    let server = Server::open().await?;
    let (drive, other) = (server.drive(1).await?, server.drive(1).await?);
    let order = json!({ "id": drive, "to": 1 });
    let (status, answer) = server.call(HOME, MEMBER, MOVE, order.clone()).await?;
    let code = &answer["errors"][0]["extensions"]["code"];
    assert_eq!((status.as_u16(), code), (200, &json!("FORBIDDEN")));
    let (code, _) = server
        .refusal(MOVE, json!({ "id": drive, "to": 3 }))
        .await?;
    assert_eq!(code, "BAD_USER_INPUT");
    let (code, _) = server
        .refusal(MOVE, json!({ "id": "none", "to": 1 }))
        .await?;
    assert_eq!(code, "NOT_FOUND");
    let none = server.ask(ADMIN, STATE, json!({ "id": "none" })).await?;
    assert_eq!(none["move"], Value::Null);
    // It is there already.
    let here = json!({ "id": drive, "to": 2 });
    let here = server.ask(ADMIN, MOVE, here).await?;
    assert_eq!(here["moved"]["state"], "RESTS");

    // Two administrators at once begin one move.
    let start = |to| server.ask(ADMIN, MOVE, json!({ "id": other, "to": to }));
    let (one, again) = tokio::join!(start(1), start(1));
    assert_eq!(one?["moved"]["state"], "PREPARING");
    assert_eq!(again?["moved"]["state"], "PREPARING");
    server.ask(ADMIN, CANCEL, json!({ "id": other })).await?;
    assert_eq!(server.finish(&other).await?["state"], "FAILED");

    // Another drive has it too.
    let shared = server.create(SPRINT, Some(&drive)).await?;
    let link = "mutation ($from: String!, $to: String!) {
        addRelationship(sourceIdentifier: $from, targetIdentifier: $to,
            relationshipType: \"drive/child\") { id }}";
    let link = server.ask(MEMBER, link, json!({ "from": other, "to": shared }));
    link.await?;
    let (code, reason) = server.refusal(MOVE, order).await?;
    assert_eq!(code, "BAD_USER_INPUT");
    assert!(reason.contains(&shared), "{reason}");
    Ok(())
}

/// Nobody can ask a package that does not run for its tables.
#[tokio::test]
async fn a_drive_stays_while_a_package_with_tables_does_not_run() -> Result<()> {
    let server = Server::open().await?;
    let drive = server.drive(HOME).await?;
    let order = json!({ "id": drive, "to": 2 });
    for (broken, expected) in [
        (Broken::Files, "BAD_USER_INPUT"),
        (Broken::Code, "BAD_USER_INPUT"),
        (Broken::Pause, "SERVER_BUSY"),
    ] {
        server.wire.objects[HOME].write().unwrap().take();
        server.start_with(HOME, true, Some(broken)).await?;
        let (code, reason) = server.refusal(MOVE, order.clone()).await?;
        assert_eq!(code, expected, "{reason}");
        assert!(reason.contains("The package lab/tables"), "{reason}");
        assert_eq!(server.state(&drive).await?["state"], "RESTS");
    }
    server.restart(HOME).await?;
    server.ask(ADMIN, MOVE, order).await?;
    assert_eq!(server.finish(&drive).await?["object"], 2);
    Ok(())
}
