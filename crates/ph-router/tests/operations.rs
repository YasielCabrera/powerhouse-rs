//! Each operation runs on the backend that holds its document, and the other
//! backend stays as it was.
use anyhow::Result;
use async_trait::async_trait;
use ph_api::{Api, ApiBuilder, Host, Identity, serve};
use ph_router::{
    remote::{ActionCandidate, Creation, Parent, UpgradeOptions},
    *,
};
use ph_sdk::{Client, Reactor, system_models};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const SPRINT: &str = ph_examples::SPRINT;
const TIME: Duration = Duration::from_secs(20);

fn api() -> Result<(Client, Api)> {
    let mut models = ph_examples::registry()?;
    system_models::register(&mut models)?;
    let r = Reactor::memory(models)?;
    let api = ApiBuilder::new(Host::open(r.clone())).build()?;
    Ok((Client::new(r), api))
}
fn embedded(name: &str, api: Api) -> Backend {
    Backend::embedded(name, api, Identity::default())
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":text}))
}

/// Two backends and a router that signs. The tests put documents on `two`, so
/// an operation that goes to the first backend by default fails.
struct Pair {
    one: Client,
    two: Client,
    router: Router,
}
impl Pair {
    fn new() -> Result<Self> {
        Self::with(Options::default())
    }
    fn with(options: Options) -> Result<Self> {
        let (one, a) = api()?;
        let (two, b) = api()?;
        let backends = vec![embedded("one", a), embedded("two", b)];
        let router = Router::new(backends, options)?
            .signed_by(Signer::ephemeral())
            .with_models(ph_examples::registry()?);
        Ok(Self { one, two, router })
    }
    async fn sprint(&self, on: &Client, name: &str) -> Result<DocumentKey> {
        Ok(on.create_named(SPRINT, name).await?.key())
    }
    async fn drive(&self, on: &Client) -> Result<DocumentKey> {
        let drive = on.create_named(system_models::DRIVE, "Drive").await?;
        Ok(drive.key())
    }
    fn draft(&self, name: &str) -> Result<Value> {
        let options = Creation {
            name: name.into(),
            ..Default::default()
        };
        // Any reactor can write a draft. This one is not a backend.
        Reactor::memory(ph_examples::registry()?)
            .map(Client::new)?
            .new_document(SPRINT, None, options)
    }
    /// The first backend has no document at all.
    async fn untouched(&self) -> Result<()> {
        assert_eq!(self.one.reactor().store().head().await?, 0);
        Ok(())
    }
}
fn code<T: std::fmt::Debug>(result: Result<T>) -> String {
    let error = result.unwrap_err();
    match error.downcast_ref::<Error>() {
        Some(error) => format!("{error:?}"),
        None => format!("other: {error:#}"),
    }
}

#[tokio::test]
async fn edits_of_a_document_run_where_it_is() -> Result<()> {
    let p = Pair::new()?;
    let (r, key) = (&p.router, p.sprint(&p.two, "Old").await?);
    assert_eq!(r.rename(&key, "New").await?.name, "New");
    let edited = r.editor(&key, Some("board")).await?;
    assert_eq!(edited.preferred_editor.as_deref(), Some("board"));
    assert_eq!(r.editor(&key, None).await?.preferred_editor, None);

    r.execute(&key, &[goal("First")]).await?;
    let written = r.execute(&key, &[goal("Second"), goal("Third")]).await?;
    assert_eq!(written["state"]["global"]["goal"], "Third");
    let undone = r.undo(&key, "global").await?;
    assert_eq!(undone.state["global"]["goal"], "Second");
    let targets = r.targets(&key, "global").await?;
    assert!(targets.undo_target.is_some() && targets.redo_target.is_some());
    let redone = r.redo(&key, "global").await?;
    assert_eq!(redone.state["global"]["goal"], "Third");

    let job = r.submit(&key, &[goal("Fourth")]).await?;
    let job = r.wait(job["id"].as_str().unwrap(), TIME).await?;
    assert_eq!(job.document_id, key.document_id);
    let read = r.read(&key, None, Some(&job.consistency_token)).await?;
    assert_eq!(read.document.state["global"]["goal"], "Fourth");
    let allowed = r
        .evaluate(&key, &[ActionCandidate::from(&goal("x"))])
        .await?;
    assert!(allowed.all_allowed);

    assert!(r.delete(&key.document_id, Propagation::Orphan).await?);
    assert!(p.two.read().get(&key).await?.is_none());
    p.untouched().await
}

#[tokio::test]
async fn an_upgrade_runs_where_the_document_is() -> Result<()> {
    let p = Pair::new()?;
    let key = p.sprint(&p.two, "Plan").await?;
    let version = p.two.read().require(&key).await?.version();
    let options = UpgradeOptions::default();
    let same = p.router.upgrade(&key, version, options).await?;
    assert_eq!(same.id, key.document_id);
    let lower = p.router.upgrade(&key, 0, options).await.unwrap_err();
    assert!(format!("{lower:#}").contains("Downgrade"), "{lower:#}");
    p.untouched().await
}

#[tokio::test]
async fn a_new_document_follows_its_parent_and_an_existing_id_is_not_created_again() -> Result<()> {
    let p = Pair::new()?;
    let (r, parent) = (&p.router, p.drive(&p.two).await?);
    let model = ph_examples::sprint()?;
    let options = Creation {
        name: "Child".into(),
        ..Default::default()
    };
    let defaults = r.create_defaults(Some(SPRINT), Some(&parent)).await?;
    assert_eq!(defaults.signature_policy, "v2-required");
    let draft = r.new_document(&model, options, Some(&parent)).await?;
    let child = r.create_document(&draft, Some(&parent)).await?;
    assert_eq!(child.name, "Child");
    let empty = r.create(SPRINT, Some(&parent)).await?;
    assert_eq!(p.two.read().require(&parent).await?.relationships.len(), 2);
    assert_eq!(r.locate(&DocumentKey::main(&child.id)).await?.name, "two");
    let empty = DocumentKey::main(empty["id"].as_str().unwrap());
    assert_eq!(r.locate(&empty).await?.name, "two");
    p.untouched().await?;

    // The placement of the ID says "one", and "two" has it already.
    let placed = Pair::with(Options {
        default_backend: Some("one".into()),
        ..Default::default()
    })?;
    let draft = placed.router.new_document(&model, Default::default(), None);
    let draft = draft.await?;
    let id = DocumentKey::main(draft["header"]["id"].as_str().unwrap());
    placed.two.create_document(&draft).await?.document().await?;
    assert!(placed.router.create_document(&draft, None).await.is_err());
    assert!(placed.one.read().get(&id).await?.is_none());
    let beside = placed.drive(&placed.one).await?;
    let split = placed.router.create_document(&draft, Some(&beside)).await;
    assert_eq!(code(split), "CrossBackendBatch");
    let file = placed.router.drive(&beside.document_id);
    assert_eq!(code(file.add_file(&draft, None).await), "CrossBackendBatch");
    assert!(placed.one.read().get(&id).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn relationships_and_deletions_need_one_backend() -> Result<()> {
    let p = Pair::new()?;
    let r = &p.router;
    let (from, to) = (
        p.sprint(&p.two, "From").await?,
        p.sprint(&p.two, "To").await?,
    );
    let item = p.sprint(&p.two, "Item").await?;
    let far = p.sprint(&p.one, "Far").await?;
    let head = p.one.reactor().store().head().await?;

    r.link(&from, &item, "child", json!({"a":1})).await?;
    r.update_link(&from, &item, "child", json!({"a":2})).await?;
    let edges = r.edges(&from, false, None, "", 10).await?;
    assert_eq!(edges.items[0].metadata, json!({"a":2}));
    let children = r.related(&from, false, "child", "", 10).await?;
    assert_eq!(children.items[0].id, item.document_id);
    let moved = r.move_link(&from, &to, &item, "child").await?;
    assert_eq!(moved.target.id, to.document_id);
    assert!(
        r.related(&from, false, "child", "", 10)
            .await?
            .items
            .is_empty()
    );
    r.unlink(&to, &item, "child").await?;
    assert!(
        r.related(&to, false, "child", "", 10)
            .await?
            .items
            .is_empty()
    );

    let cross = "CrossBackendRelationship";
    assert_eq!(code(r.link(&from, &far, "child", Value::Null).await), cross);
    assert_eq!(
        code(r.update_link(&far, &item, "child", json!({})).await),
        cross
    );
    assert_eq!(code(r.move_link(&from, &far, &item, "child").await), cross);
    assert_eq!(code(r.unlink(&from, &far, "child").await), cross);

    let keys = [&item, &far, &to].map(|key| key.document_id.clone());
    let refused = r.delete_many(&keys, Propagation::Orphan).await;
    assert_eq!(code(refused), "CrossBackendBatch");
    let all = [&item, &far, &to].map(Clone::clone);
    let names = r.get_many(&all, None).await?;
    let names: Vec<_> = names.iter().map(|doc| &*doc.name).collect();
    assert_eq!(names, ["Item", "Far", "To"]);
    let near = [&item, &to].map(|key| key.document_id.clone());
    assert!(r.delete_many(&near, Propagation::Orphan).await?);
    assert!(p.two.read().get(&item).await?.is_none());
    assert_eq!(p.one.reactor().store().head().await?, head);
    Ok(())
}

#[tokio::test]
async fn drive_operations_run_where_the_drive_is() -> Result<()> {
    let p = Pair::new()?;
    let key = p.drive(&p.two).await?;
    let drive = p.router.drive(&key.document_id);
    let folder = drive.add_folder("Archive", None).await?;
    let file = drive.add_file(&p.draft("Plan")?, Some(&folder.id)).await;
    // The signer of the router did not make this draft.
    assert!(file.is_err());
    let options = Creation {
        name: "Plan".into(),
        ..Default::default()
    };
    let model = ph_examples::sprint()?;
    let draft = p.router.new_document(&model, options, Some(&key)).await?;
    let file = drive.add_file(&draft, Some(&folder.id)).await?;
    let second = drive.create_file(SPRINT, "Notes", None).await?;
    let nodes = drive.nodes(Parent::Any, None, "", 10).await?;
    assert_eq!(nodes.results.len(), 3);
    assert_eq!(drive.descendants(&folder.id).await?.len(), 2);
    assert_eq!(drive.rename_node(&second.id, "Log").await?.name, "Log");
    let moved = drive.move_node(&second.id, Some(&folder.id)).await?;
    assert_eq!(moved.parent_folder.as_deref(), Some(&*folder.id));
    assert_eq!(drive.node(&file.id).await?.unwrap().name(), "Plan");
    assert_eq!(drive.remove_node(&folder.id).await?, 3);
    assert!(drive.node(&file.id).await?.is_none());
    assert_eq!(p.router.resolve_id_or_slug(&key).await?, key.document_id);
    assert!(p.router.has(&DocumentKey::main(&file.id)).await?);
    p.untouched().await
}

#[tokio::test]
async fn an_unsigned_router_leaves_the_signature_to_the_server() -> Result<()> {
    let (_, a) = api()?;
    let (two, b) = api()?;
    let r = Router::new(
        vec![embedded("one", a), embedded("two", b)],
        Options::default(),
    )?;
    let drive = two.create_named(system_models::DRIVE, "Drive").await?;
    let on = r.drive(&drive.header.id);
    let folder = on.add_folder("Archive", None).await?;
    let model = ph_examples::sprint()?;
    let draft = r.new_document(&model, Default::default(), None).await?;
    let file = on.add_file(&draft, Some(&folder.id)).await?;
    assert_eq!(on.descendants(&folder.id).await?[1].id(), file.id);
    Ok(())
}

/// Passes requests on to a backend, and records them.
struct Recorded {
    inner: Backend,
    log: Log,
    /// Fail as if the answer got lost, once the backend did its work.
    lossy: Arc<AtomicBool>,
    /// Refuse every request that names a drive.
    moved: Arc<AtomicBool>,
}
type Log = Arc<Mutex<Vec<(String, Option<String>)>>>;
#[async_trait]
impl Endpoint for Recorded {
    async fn call(&self, request: &Request) -> Result<Value> {
        let entry = (request.field.clone(), request.drive.clone());
        self.log.lock().unwrap().push(entry);
        if request.drive.is_some() && self.moved.load(Ordering::SeqCst) {
            return Err(Refused::default().into());
        }
        let answer = self.inner.execute(request).await;
        let write = request.query.contains("mutation");
        anyhow::ensure!(!(write && self.lossy.load(Ordering::SeqCst)), "answer lost");
        answer
    }
}
fn recorded(name: &str, api: Api) -> (Backend, Log, [Arc<AtomicBool>; 2]) {
    let log = Log::default();
    let [lossy, moved] = [(); 2].map(|_| Arc::<AtomicBool>::default());
    let endpoint = Recorded {
        inner: embedded(name, api),
        log: log.clone(),
        lossy: lossy.clone(),
        moved: moved.clone(),
    };
    (Backend::new(name, endpoint), log, [lossy, moved])
}
fn sent(log: &Log, field: &str) -> Vec<Option<String>> {
    let log = log.lock().unwrap();
    let named = log.iter().filter(|(name, _)| name == field);
    named.map(|(_, drive)| drive.clone()).collect()
}

#[tokio::test]
async fn an_old_route_does_not_send_a_write_to_the_wrong_backend() -> Result<()> {
    let (_, a) = api()?;
    let (two, b) = api()?;
    let (one, log, _) = recorded("one", a);
    let key = two.create_named(SPRINT, "Plan").await?.key();
    let other = two.create_named(SPRINT, "Other").await?.key();
    let old = BTreeMap::from([(key.document_id.clone(), "one".to_owned())]);
    let options = Options {
        documents: old,
        ..Default::default()
    };
    let r = Router::new(vec![one, embedded("two", b)], options)?;
    // A route is not evidence that two documents are apart.
    r.has(&other).await?;
    let job = |key: &DocumentKey, name: &str| Plan {
        key: name.into(),
        document_id_or_slug: key.document_id.clone(),
        scope: "global".into(),
        branch: None,
        actions: vec![goal(name)],
        depends_on: vec![],
    };
    r.batch(&[job(&key, "a"), job(&other, "b")]).await?;
    r.clear_placement(&key)?;
    r.execute(&key, &[goal("Right")]).await?;
    assert_eq!(
        two.read().require(&key).await?.state["global"]["goal"],
        "Right"
    );
    assert!(sent(&log, "execute").is_empty() && sent(&log, "executeBatch").is_empty());
    assert_eq!(r.locate(&key).await?.name, "two");
    Ok(())
}

#[tokio::test]
async fn a_write_without_an_answer_is_not_repeated() -> Result<()> {
    let (one, a) = api()?;
    let (two, b) = api()?;
    let (first, log, [lossy, _]) = recorded("one", a);
    let key = one.create_named(SPRINT, "Plan").await?.key();
    let r = Router::new(vec![first, embedded("two", b)], Options::default())?;
    lossy.store(true, Ordering::SeqCst);
    assert!(r.execute(&key, &[goal("Once")]).await.is_err());
    assert!(r.rename(&key, "Once").await.is_err());
    let own = "# rename\nfragment F on PHDocument{id} mutation($id:String!){renameDocument(documentIdOrSlug:$id,name:\"x\"){...F}}";
    let own = Request::new("renameDocument", own, json!({"id":key.document_id}));
    assert!(r.dispatch(&key, None, own).await.is_err());
    for field in ["execute", "executeAsync", "renameDocument"] {
        assert_eq!(sent(&log, field).len(), 1, "{field}");
    }
    // The last write waits for its job, so the jobs before it are done too.
    let stored = one.read().operations(&key, &Default::default()).await?;
    let global = stored.iter().filter(|row| row.context.scope == "global");
    let kinds: Vec<_> = global
        .map(|row| row.operation.action.kind.as_str())
        .collect();
    assert_eq!(kinds, ["SET_GOAL", "SET_NAME", "SET_NAME"]);
    assert_eq!(two.reactor().store().head().await?, 0);
    Ok(())
}

#[tokio::test]
async fn a_write_names_the_drive_that_its_backend_proved_to_hold() -> Result<()> {
    let (one, a) = api()?;
    let (backend, log, [_, moved]) = recorded("one", a);
    let drive = one.create_named(system_models::DRIVE, "Drive").await?;
    let sprint = one.create_named(SPRINT, "Plan").await?.key();
    let (key, id) = (drive.key(), Some(drive.header.id.clone()));
    let r = Router::new(vec![backend], Options::default())?;
    let name = || Action::new("SET_NAME", json!({"name":"Hub"}));
    r.execute(&key, &[name()]).await?;
    r.execute(&key, &[name()]).await?;
    r.execute(&sprint, &[goal("x")]).await?;
    assert_eq!(sent(&log, "execute"), [None, id.clone(), None]);
    r.create(SPRINT, Some(&key)).await?;
    assert_eq!(sent(&log, "createEmptyDocument"), std::slice::from_ref(&id));
    let inside = Filter {
        parent_id: Some(key.document_id.clone()),
        ..Default::default()
    };
    assert_eq!(
        r.find(&inside, 5, None, Mode::Strict).await?.results.len(),
        1
    );
    assert_eq!(sent(&log, "findDocuments"), std::slice::from_ref(&id));
    // A refusal takes the name back, and the search still gets its answer.
    moved.store(true, Ordering::SeqCst);
    r.find(&inside, 5, None, Mode::Strict).await?;
    assert_eq!(sent(&log, "findDocuments"), [id.clone(), id.clone(), None]);
    r.execute(&key, &[name()]).await?;
    assert_eq!(sent(&log, "execute").last(), Some(&None));
    moved.store(false, Ordering::SeqCst);

    let model = system_models::drive()?;
    let draft = r.new_document(&model, Default::default(), None).await?;
    let new = r.create_document(&draft, None).await?;
    assert_eq!(sent(&log, "createDocument"), [Some(new.id)]);
    Ok(())
}

/// The third failure gives a server a pause, and the first request after it
/// finds out that the server is back.
#[tokio::test]
async fn a_server_without_answers_gets_a_pause() -> Result<()> {
    let (_, a) = api()?;
    let (two, b) = api()?;
    let key = two.create_named(SPRINT, "Plan").await?.key();
    let broken = Arc::new(AtomicBool::new(true));
    let count = Arc::new(Mutex::new(0));
    let server = serve(a, "127.0.0.1:0".parse()?).await?;
    let behind = Graphql::new(&format!("http://{}/graphql/r", server.address))?;
    let proxy = {
        let (broken, count) = (broken.clone(), count.clone());
        axum::Router::new().fallback(move |body: String| {
            let (broken, count, behind) = (broken.clone(), count.clone(), behind.clone());
            async move {
                *count.lock().unwrap() += 1;
                if broken.load(Ordering::SeqCst) {
                    return (axum::http::StatusCode::BAD_GATEWAY, String::new());
                }
                let body: Value = serde_json::from_str(&body).unwrap();
                let query = body["query"].as_str().unwrap();
                let served = behind.request(query, body["variables"].clone(), "documentServed");
                let served: Value = served.await.unwrap();
                let answer = json!({"data":{"documentServed":served}}).to_string();
                (axum::http::StatusCode::OK, answer)
            }
        })
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/graphql", listener.local_addr()?);
    let task = tokio::spawn(async move { axum::serve(listener, proxy).await });
    let first = Backend::new("one", Graphql::new(&url)?);
    let backends = vec![first.clone(), embedded("two", b.clone())];
    let r = Router::new(backends, Options::default())?;
    for _ in 0..3 {
        r.forget(&key);
        assert!(r.has(&key).await?);
    }
    assert!(!first.available());
    assert_eq!(*count.lock().unwrap(), 3);
    r.forget(&key);
    r.execute(&key, &[goal("Still works")]).await?;
    assert_eq!(*count.lock().unwrap(), 3);

    let first = Backend::new("one", Graphql::new(&url)?).pause(Duration::from_millis(200));
    let r = Router::new(vec![first.clone(), embedded("two", b)], Options::default())?;
    tokio::time::timeout(TIME, async {
        while first.available() {
            r.forget(&key);
            r.has(&key).await?;
        }
        anyhow::Ok(())
    })
    .await??;
    broken.store(false, Ordering::SeqCst);
    tokio::time::timeout(TIME, async {
        while !first.available() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    assert!(!r.has(&DocumentKey::main("nobody")).await?);
    assert!(first.available());
    task.abort();
    server.stop().await
}

#[tokio::test]
async fn facts_are_read_again_before_a_refusal() -> Result<()> {
    struct Learning(Backend, Arc<AtomicBool>);
    #[async_trait]
    impl Endpoint for Learning {
        async fn call(&self, request: &Request) -> Result<Value> {
            self.0.execute(request).await
        }
        async fn facts(&self) -> Result<Option<Facts>> {
            let types = if self.1.load(Ordering::SeqCst) {
                vec![SPRINT.to_owned()]
            } else {
                vec![]
            };
            Ok(Some(Facts {
                known: true,
                durable_storage: true,
                document_types: Some(types.into_iter().collect()),
                ..Default::default()
            }))
        }
    }
    let (one, a) = api()?;
    let installed = Arc::<AtomicBool>::default();
    let backend = Backend::new("one", Learning(embedded("one", a), installed.clone()));
    let options = Options {
        default_requirements: Requirements {
            durable_storage: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let r = Router::new(vec![backend], options)?;
    let model = ph_examples::sprint()?;
    let draft = r.new_document(&model, Default::default(), None).await?;
    let refused = r.create_document(&draft, None).await.unwrap_err();
    assert!(matches!(
        refused.downcast_ref(),
        Some(Error::ModelUnavailable { .. })
    ));
    assert_eq!(one.reactor().store().head().await?, 0);
    installed.store(true, Ordering::SeqCst);
    r.create_document(&draft, None).await?;
    Ok(())
}

/// A placement of the options decides, also before the facts are known.
#[tokio::test]
async fn a_configured_placement_and_an_unread_backend_are_respected() -> Result<()> {
    let (one, a) = api()?;
    let (two, b) = api()?;
    let (unread, _, _) = recorded("one", a);
    let ready = embedded("two", b).facts(Facts {
        known: true,
        durable_storage: true,
        ..Default::default()
    });
    let options = Options {
        collections: BTreeMap::from([("mine".into(), "one".into())]),
        default_requirements: Requirements {
            durable_storage: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let r = Router::new(vec![unread, ready], options)?;
    let mine = DocumentKey::main("mine");
    assert_eq!(r.place(&mine)?.name, "one");
    let routes = &r.snapshot()["collections"];
    assert_eq!(routes[0]["collectionId"], "drive.main.mine");
    assert_eq!(routes[0]["source"], "override");
    let model = ph_examples::sprint()?;
    let draft = r.new_document(&model, Default::default(), None).await?;
    let stored = r.create_document(&draft, None).await?;
    let key = DocumentKey::main(&stored.id);
    assert!(two.read().get(&key).await?.is_some());
    assert_eq!(one.reactor().store().head().await?, 0);
    Ok(())
}

/// A document on two backends belongs to the one that has its drive. A route
/// that another backend could still contradict is asked again.
#[tokio::test]
async fn a_copy_and_a_provisional_route_do_not_take_over() -> Result<()> {
    let (one, a) = api()?;
    let (two, b) = api()?;
    let drive = two.create_named(system_models::DRIVE, "Drive").await?.key();
    let file = two.drive(&drive).create(SPRINT, "Plan", None).await?.key();
    let (first, second) = (embedded("one", a), embedded("two", b));
    let options = Options {
        provisional_route: Duration::from_millis(1),
        ..Default::default()
    };
    let r = Router::new(vec![first.clone(), second], options)?;
    // The route ends during this write, and the write does not renew it.
    r.rename(&file, "Plan B").await?;
    // "one" becomes a replica of both documents.
    let (from, to) = (
        ph_sync::SyncManager::new(two.reactor().clone()),
        ph_sync::SyncManager::new(one.reactor().clone()),
    );
    let remote = ph_sync::Remote::drive("copy", &drive.document_id);
    to.sync(&remote, &from.peer(Default::default()), TIME)
        .await?;
    assert!(one.read().get(&file).await?.is_some());
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(r.locate(&file).await?.name, "one");
    r.set_placement(&drive, "two")?;
    assert_eq!(r.locate(&file).await?.name, "two");
    r.clear_placement(&drive)?;
    assert_eq!(r.locate(&file).await?.name, "one");
    Ok(())
}

#[tokio::test]
async fn a_read_uses_another_backend_that_has_the_document() -> Result<()> {
    struct Unreadable(Backend);
    #[async_trait]
    impl Endpoint for Unreadable {
        async fn call(&self, request: &Request) -> Result<Value> {
            anyhow::ensure!(request.field == "documentServed", "cannot read");
            self.0.execute(request).await
        }
    }
    let (one, a) = api()?;
    let draft = one.new_document(SPRINT, None, Default::default())?;
    let key = one.create_document(&draft).await?.document().await?.key();
    let (two, b) = api()?;
    two.create_document(&draft).await?.document().await?;
    let first = Backend::new("one", Unreadable(embedded("one", a)));
    let r = Router::new(vec![first, embedded("two", b)], Options::default())?;
    assert_eq!(r.get(&key).await?["document"]["id"], key.document_id);
    assert!(r.rename(&key, "Never").await.is_err());
    assert_eq!(two.read().require(&key).await?.header.name, "");
    Ok(())
}

/// An application can run these calls on any thread.
#[test]
fn the_calls_can_move_between_threads() {
    fn send<T: Send>(_: impl FnOnce(&'static Router) -> T) {}
    static NO: Value = Value::Null;
    send(|r| async { r.create_document(&NO, None).await });
    send(|r| async { r.delete_many(&[], Propagation::Orphan).await });
    send(|r| async {
        r.unlink(&DocumentKey::main("a"), &DocumentKey::main("b"), "")
            .await
    });
    send(|r| async { r.undo(&DocumentKey::main("a"), "global").await });
    send(|r| async { r.batch(&[]).await });
    send(|r| async { r.get_many(&[], None).await });
    send(|r| async { r.drive("a").add_file(&NO, None).await });
    send(|r| async { r.drive("a").remove_node("b").await });
    send(|r| async { r.find(&Filter::default(), 1, None, Mode::Strict).await });
    send(|r| async { r.watch(&Filter::default()).await });
}
