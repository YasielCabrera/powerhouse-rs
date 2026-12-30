//! The window without its picture, with servers that are slow or silent.
use super::*;
use crate::{
    Config, account,
    editor_bridge::EditorQuery,
    uploads::{Change, Stage},
    watched::{Pause, Watched},
};
use anyhow::{Context, bail};
use ph_api::{Api, Host, serve};
use ph_runtime::{Peer, Runtime};
use ph_sdk::{Action, Client, DocumentKey, Grant, Principal, Reactor};
use serde_json::json;
use std::{
    net::TcpListener,
    path::Path,
    time::{Duration, Instant},
};

mod sign_in;

const SOON: Duration = Duration::from_secs(20);

pub(crate) const SERVER: &str = "team server";
/// Documents of a server that arrived while their model was missing.
pub(crate) async fn waiting(store: Arc<dyn ph_store::Store>, names: &[&str]) -> Result<()> {
    use ph_sync::{Envelope, Remote, Role, SyncManager};
    let host: Client = Reactor::memory(ph_examples::registry()?)?.into();
    let mut registry = ph_sdk::Registry::new();
    registry.register(ph_examples::drive()?)?;
    let sync = SyncManager::new(Reactor::builder(registry).store(store).build()?);
    let mut keys = vec![];
    for name in names {
        let doc = host.create_named(ph_examples::SPRINT, name).await?;
        let task = Action::new("ADD_TASK", json!({"id":"a","title":"a"}));
        host.apply(&doc.key(), task).await?;
        keys.push(doc.key());
    }
    let ids = keys.iter().map(|key| key.document_id.clone()).collect();
    sync.register(&Remote::drive(SERVER, "hub").only(ids), None)
        .await?;
    for key in keys {
        let rows = host.read().operations(&key, &Default::default()).await?;
        let page = [Envelope::operations(SERVER, key.document_id, vec![], rows)];
        sync.receive(Role::Request, SERVER, &page).await?;
    }
    let letters = sync.load(Role::Request, SERVER).await?.dead_letters;
    assert_eq!(letters.len(), names.len(), "{letters:?}");
    Ok(())
}

struct Window {
    runtime: tokio::runtime::Runtime,
    session: Session,
    end: JoinHandle<Result<()>>,
}
impl Window {
    fn open(
        config: Config,
        prepare: impl AsyncFnOnce(&mut Workspace) -> Result<()>,
    ) -> Result<Self> {
        Self::with(ph_runtime::Builder::new(config), prepare)
    }
    fn with(
        builder: ph_runtime::Builder,
        prepare: impl AsyncFnOnce(&mut Workspace) -> Result<()>,
    ) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(3)
            .enable_all()
            .build()?;
        let (ws, start) = runtime.block_on(async {
            let mut ws = Workspace::open(builder.open().await?).await?;
            prepare(&mut ws).await?;
            let start = Start::read(&ws).await?;
            anyhow::Ok((ws, start))
        })?;
        let (session, end) = launch(runtime.handle(), ws, start, egui::Context::default());
        Ok(Self {
            runtime,
            session,
            end,
        })
    }
    fn send(&self, command: Command) {
        assert!(self.session.commands.send(command));
    }
    /// Read updates until one of them gives a value.
    fn until<T>(&self, what: &str, mut find: impl FnMut(Update) -> Option<T>) -> Result<T> {
        let end = Instant::now() + SOON;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            let update = self.session.updates.recv_timeout(left);
            if let Some(found) = find(update.with_context(|| what.to_owned())?) {
                return Ok(found);
            }
        }
    }
    fn snapshot(&self, what: &str, is: impl Fn(&Snapshot) -> bool) -> Result<Arc<Snapshot>> {
        self.until(what, |update| match update {
            Update::Snapshot(data) if is(&data) => Some(data),
            _ => None,
        })
    }
    fn jobs(&self, what: &str, count: usize) -> Result<Vec<Job>> {
        self.until(what, |update| match update {
            Update::Jobs(jobs) if jobs.len() == count => Some(jobs),
            _ => None,
        })
    }
    fn error(&self) -> Result<String> {
        self.until("an error", |update| match update {
            Update::Error(error) => Some(error),
            _ => None,
        })
    }
    /// As `Desktop::run_window` does it.
    fn close(self) -> Result<Duration> {
        let start = Instant::now();
        self.send(Command::Close);
        self.runtime.block_on(self.end)??;
        self.runtime.shutdown_timeout(Duration::from_millis(200));
        Ok(start.elapsed())
    }
}
/// It accepts a connection and never answers.
fn silent() -> Result<(TcpListener, String)> {
    let server = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}", server.local_addr()?);
    Ok((server, url))
}
fn link(url: &str) -> Peer {
    Peer::new("silent", &format!("{url}/d/drive"), "")
}
fn sprint(name: &str) -> Command {
    Command::New {
        model: ph_examples::SPRINT.into(),
        name: name.into(),
    }
}
fn goal(key: &DocumentKey, goal: &str) -> Command {
    let action = Action::new("SET_GOAL", json!({"goal": goal}));
    Command::Execute(key.clone(), vec![action])
}
fn has_goal(data: &Snapshot, goal: &str) -> bool {
    let selected = data.selected.as_ref();
    selected.is_some_and(|doc| doc.state["global"]["goal"] == goal)
}

#[test]
fn an_edit_and_the_end_of_the_window_do_not_wait_for_a_silent_server() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    let (_server, url) = silent()?;
    let window = Window::open(config.clone(), async |ws| ws.apply(sprint("Plan")).await)?;
    let key = window.session.initial.prefs.selected.clone().unwrap();
    window.send(Command::Connect(link(&url)));
    let jobs = window.jobs("the connection starts", 1)?;
    assert_eq!(jobs[0].name, "Connecting to 127.0.0.1");
    let start = Instant::now();
    window.send(goal(&key, "Ready"));
    window.snapshot("the edit", |data| has_goal(data, "Ready"))?;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    let end = window.close()?;
    assert!(end < Duration::from_secs(2), "{end:?}");
    let window = Window::open(config, async |_| Ok(()))?;
    assert!(has_goal(&window.session.initial, "Ready"));
    assert!(window.session.initial.prefs.peers.is_empty());
    window.close().map(drop)
}

/// A drive link of the configuration needs its server once, for the address and
/// the ID of the drive.
#[test]
fn the_window_opens_before_the_server_of_a_drive_link_answers() -> Result<()> {
    use std::io::{Read, Write};
    let dir = tempfile::tempdir()?;
    let mut config = Config::at(dir.path());
    let (server, url) = silent()?;
    let mut drive = ph_sdk::seed::DriveDeclaration::new("team");
    drive.remote = Some(ph_sdk::seed::RemoteDrive {
        url: format!("{url}/d/team"),
        allow_insecure_http: false,
    });
    config.drives.push(drive);
    let start = Instant::now();
    let window = Window::open(config.clone(), async |ws| ws.apply(sprint("Plan")).await)?;
    let key = window.session.initial.prefs.selected.clone().unwrap();
    window.send(goal(&key, "Ready"));
    let data = window.snapshot("the edit", |data| has_goal(data, "Ready"))?;
    assert!(start.elapsed() < Duration::from_secs(10));
    assert!(data.prefs.peers.is_empty());
    let (mut request, _) = server.accept()?;
    let _ = request.read(&mut [0; 4096])?;
    let info =
        json!({"id": "drive-1", "name": "Team", "graphqlEndpoint": format!("{url}/graphql/r")});
    let info = info.to_string();
    let length = info.len();
    write!(
        request,
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n{info}"
    )?;
    let found = window.snapshot("the server", |data| !data.prefs.peers.is_empty())?;
    assert_eq!(found.prefs.peers[0].drive, "drive-1");
    window.close()?;
    // The app remembers the answer, so the next start has it at once.
    drop((server, request));
    let window = Window::open(config, async |_| Ok(()))?;
    assert_eq!(window.session.initial.prefs.peers[0].drive, "drive-1");
    window.close().map(drop)
}

#[test]
fn a_cancelled_connection_leaves_no_peer() -> Result<()> {
    let (_server, url) = silent()?;
    let window = Window::open(Config::in_memory(), async |_| Ok(()))?;
    window.send(Command::Connect(link(&url)));
    let id = window.jobs("the connection starts", 1)?[0].id;
    window.send(Command::Cancel(id));
    window.jobs("the connection ends", 0)?;
    // Offline mode ends it too.
    window.send(Command::Connect(link(&url)));
    window.jobs("the connection starts again", 1)?;
    window.send(Command::Offline(true));
    window.jobs("the connection ends again", 0)?;
    let data = window.snapshot("offline mode", |data| data.prefs.offline)?;
    assert!(data.prefs.peers.is_empty());
    window.close().map(drop)
}

/// A credential of a new wallet for the app key of this profile.
fn credential(config: &Config, file: &Path) -> Result<()> {
    let wallet = file.with_extension("wallet");
    let wallet = ph_runtime::Wallet::create(wallet, "temporary passphrase")?;
    let proof = config.delegate(&config.identity()?.0, &wallet, 1)?;
    Ok(std::fs::write(file, proof.to_string())?)
}
fn titles(data: &Snapshot) -> Vec<&str> {
    let documents = data.documents.iter();
    documents.map(|item| item.title.as_str()).collect()
}

/// Another program, or a server, takes away what the person looks at.
#[test]
fn a_person_reads_why_an_open_page_closed() -> Result<()> {
    let window = Window::open(Config::in_memory(), async |_| Ok(()))?;
    let client = window.session.client.clone();
    let delete = |key| {
        let deleted = client.delete(key, ph_sdk::Propagation::Orphan);
        window.runtime.block_on(deleted)
    };
    let told = || {
        window.until("the reason", |update| match update {
            Update::Told(Notice::Plain, message) => Some(message),
            _ => None,
        })
    };
    let create = |model: &str| {
        let doc = client.create_named(model, "Plan");
        anyhow::Ok(window.runtime.block_on(doc)?.key())
    };
    let plan = create(ph_examples::SPRINT)?;
    window.send(Command::Select(plan.clone()));
    window.snapshot("the document", |data| data.selected.is_some())?;
    delete(&plan)?;
    assert_eq!(told()?, "The document you were editing has been deleted");
    let data = window.snapshot("no document", |data| data.selected.is_none())?;
    assert!(data.prefs.selected.is_none());

    let drive = create(ph_drive::DRIVE)?;
    window.send(Command::Location {
        drive: Some(drive.clone()),
        folder: None,
    });
    window.snapshot("the drive", |data| data.prefs.drive.is_some())?;
    delete(&drive)?;
    assert_eq!(told()?, "The drive you were viewing has been deleted");

    // The person knows what they delete here.
    let own = create(ph_examples::SPRINT)?;
    window.send(Command::Select(own.clone()));
    window.snapshot("the document", |data| data.selected.is_some())?;
    window.send(Command::Delete(own));
    let closed = |window: &Window| {
        window.until("no document", |update| match update {
            Update::Told(Notice::Plain, message) => panic!("{message}"),
            Update::Snapshot(data) => data.selected.is_none().then_some(data),
            _ => None,
        })
    };
    closed(&window)?;
    // The open document can be in a drive that is not the open one.
    let (other, open) = (create(ph_drive::DRIVE)?, create(ph_drive::DRIVE)?);
    let space = client.drive(&other);
    let inside = space.create(ph_examples::SPRINT, "Inside", None);
    let inside = window.runtime.block_on(inside)?.key();
    window.send(Command::Location {
        drive: Some(open.clone()),
        folder: None,
    });
    window.send(Command::Select(inside));
    window.snapshot("the document", |data| data.selected.is_some())?;
    window.send(Command::DeleteDrive {
        drive: other,
        then: None,
    });
    assert_eq!(closed(&window)?.prefs.drive, Some(open));
    window.close().map(drop)
}

/// The drive is still on its server, but its owner shares it no more.
#[tokio::test]
async fn a_drive_without_access_is_not_called_deleted() -> Result<()> {
    let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    let mut models = ph_sdk::Registry::new();
    models.register(ph_sdk::system_models::drive()?)?;
    let owner = Client::new(Reactor::memory(models)?);
    let named = ph_sdk::Creation {
        name: "Studio".into(),
        ..Default::default()
    };
    let created = owner.create_protected(ph_drive::DRIVE, named).await?;
    let key = created.document().await?.key();
    let anyone = Principal::Anyone;
    for scope in ["global", "document", "auth"] {
        let grant = Grant::read(scope, anyone.clone(), scope);
        owner.sharing(&key).set(grant).await?;
    }
    let id = key.document_id.clone();
    let remote = ph_sync::Remote::drive("server", "hub").only(vec![id.clone()]);
    ws.sync.register(&remote, None).await?;
    let bring = async |ws: &Workspace| {
        let rows = owner.read().operations(&key, &Default::default()).await?;
        let page = [ph_sync::Envelope::operations(
            "server",
            id.clone(),
            vec![],
            rows,
        )];
        let role = ph_sync::Role::Request;
        ws.sync.receive(role, "server", &page).await?;
        anyhow::Ok(())
    };
    bring(&ws).await?;
    ws.apply(Command::Location {
        drive: Some(key.clone()),
        folder: None,
    })
    .await?;
    assert_eq!(ws.snapshot().await?.prefs.drive, Some(key.clone()));
    for scope in ["global", "document", "auth"] {
        owner.sharing(&key).remove(scope).await?;
    }
    bring(&ws).await?;
    let snapshot = ws.snapshot().await?;
    assert_eq!(snapshot.prefs.drive, None);
    assert_eq!(ws.gone(&snapshot).await?, None);
    ws.close().await
}

#[test]
fn the_reason_does_not_come_again_after_another_account() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path().join("profile"));
    let ada = dir.path().join("ada");
    credential(&config, &ada)?;
    let window = Window::open(config, async |ws| {
        ws.accounts = true;
        ws.apply(sprint("Plan")).await
    })?;
    let plan = window.session.initial.prefs.selected.clone();
    let plan = plan.context("no document")?;
    let deleted = window
        .session
        .client
        .delete(&plan, ph_sdk::Propagation::Orphan);
    window.runtime.block_on(deleted)?;
    let told = |update| matches!(update, Update::Told(Notice::Plain, _)).then_some(());
    window.until("the reason", told)?;
    for (change, signed) in [
        (account::Change::Import(ada), true),
        (account::Change::Logout, false),
    ] {
        window.send(Command::Account(change));
        window.until("the account", |update| match update {
            Update::Told(Notice::Plain, message) => panic!("{message}"),
            Update::Snapshot(data) => (data.account.expires_at.is_some() == signed).then_some(()),
            _ => None,
        })?;
    }
    window.close().map(drop)
}

#[tokio::test]
async fn an_erased_document_has_its_own_reason() -> Result<()> {
    let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    let client = ws.runtime.client.clone();
    let doc = client.create_named(ph_examples::SPRINT, "Plan").await?;
    let key = doc.key();
    ws.apply(Command::Select(key.clone())).await?;
    assert_eq!(ws.gone(&ws.snapshot().await?).await?, None);
    client.delete(&key, ph_sdk::Propagation::Orphan).await?;
    client.reactor().purge(&key.document_id).await?;
    let snapshot = ws.snapshot().await?;
    let reason = ws.gone(&snapshot).await?;
    let words = "The document you were editing has been erased";
    assert_eq!(reason.as_deref(), Some(words));
    // The window says it once.
    ws.stay(&snapshot);
    assert_eq!(ws.gone(&snapshot).await?, None);
    ws.close().await
}

/// The lists of a start are ready before the app prepares its workspace.
#[tokio::test]
async fn a_start_follows_what_its_preparation_changed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let drives = |start: &Start| {
        let drives = start.initial.drives.iter();
        drives.map(|item| item.title.clone()).collect::<Vec<_>>()
    };
    // With one store for all accounts, and with one for each.
    for (name, accounts) in [("shared", false), ("own", true)] {
        let config = Config::at(dir.path().join(name));
        let ada = dir.path().join(format!("{name}-ada"));
        credential(&config, &ada)?;
        let mut ws = Workspace::open(Runtime::open(config).await?).await?;
        ws.accounts = accounts;
        ws.apply(Command::Account(account::Change::Import(ada)))
            .await?;
        let client = ws.runtime.client.clone();
        let old = client.create_named(ph_drive::DRIVE, "Old").await?;
        client.create_named(ph_drive::DRIVE, "New").await?;
        let plan = client.create_named(ph_examples::SPRINT, "Plan").await?;
        // The key of the app stays after a sign-out, so only the address counts.
        let address = Principal::Address(ws.runtime.account.address.clone());
        let owner = Grant::execute("owner", address, "*");
        client.sharing(&plan.key()).initialize(vec![owner]).await?;

        // The last write of the preparation is the first one in the list.
        let listed = Listed::read(&ws).await?;
        let rename = Command::Rename(old.key(), "Old one".into());
        ws.apply(rename).await?;
        let start = listed.start(&ws).await?;
        assert_eq!(drives(&start), ["Old one", "New"], "{name}");
        assert_eq!(titles(&start.initial), ["New", "Old one", "Plan"], "{name}");

        // Only the earlier account can read the plan.
        let listed = Listed::read(&ws).await?;
        ws.apply(Command::Account(account::Change::Logout)).await?;
        let start = listed.start(&ws).await?;
        let left: &[&str] = if accounts { &[] } else { &["New", "Old one"] };
        assert_eq!(titles(&start.initial), left, "{name}");
        ws.close().await?;
    }
    Ok(())
}

/// A window can send a command before it shows that the account is another one.
#[test]
fn a_command_for_the_documents_of_another_account_does_nothing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path().join("profile"));
    let ada = dir.path().join("ada");
    credential(&config, &ada)?;
    let mut window = Window::open(config, async |ws| {
        ws.accounts = true;
        ws.apply(sprint("Of the guest")).await
    })?;
    window.session.commands.guard();
    let guest = window.session.commands.shown();
    window.send(Command::Account(account::Change::Import(ada)));
    window.snapshot("the account", |data| data.account.expires_at.is_some())?;
    window.send(sprint("For the guest"));
    let error = window.error()?;
    assert!(error.starts_with("The account changed"), "{error}");
    assert!(!window.session.commands.is_now(guest));
    // This one belongs to the window.
    window.send(Command::Look(crate::theme::Look::Dark));
    window.snapshot("the theme", |data| {
        assert!(titles(data).is_empty(), "{:?}", titles(data));
        data.prefs.look == crate::theme::Look::Dark
    })?;
    window.session.commands.follow();
    window.send(sprint("Of Ada"));
    window.snapshot("her document", |data| titles(data) == ["Of Ada"])?;
    window.close().map(drop)
}

#[test]
fn each_account_has_its_own_documents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path().join("profile"));
    let files = ["ada", "eve"].map(|name| dir.path().join(name));
    for file in &files {
        credential(&config, file)?;
    }
    let (_server, url) = silent()?;
    let window = Window::open(config.clone(), async |ws| {
        ws.accounts = true;
        ws.apply(sprint("Of the guest")).await?;
        ws.apply(Command::Look(crate::theme::Look::Dark)).await?;
        let mut prefs = ws.prefs.clone();
        let url = format!("{url}/graphql/r");
        prefs.peers = vec![Peer::new("silent", &url, "drive")];
        ws.keep(prefs).await
    })?;
    let import = |i: usize| Command::Account(account::Change::Import(files[i].clone()));
    let signed = |data: &Snapshot| data.account.expires_at.is_some();
    // The exchange with a silent server still runs.
    let stale = window.session.client.clone();
    window.send(import(0));
    let data = window.snapshot("the account", signed)?;
    let ada = data.account.address.clone();
    assert!(titles(&data).is_empty(), "{:?}", titles(&data));
    // Its servers belong to the guest, and the theme to the window.
    assert!(data.prefs.peers.is_empty() && !data.prefs.offline);
    assert_eq!(data.prefs.look, crate::theme::Look::Dark);
    let late = stale.create_named(ph_examples::SPRINT, "Late");
    assert!(window.runtime.block_on(late).is_err());
    window.send(sprint("Of Ada"));
    window.snapshot("her document", |data| titles(data) == ["Of Ada"])?;
    // One account can follow the other.
    window.send(import(1));
    let data = window.snapshot("Eve", |data| signed(data) && data.account.address != ada)?;
    assert!(titles(&data).is_empty(), "{:?}", titles(&data));
    window.send(Command::Account(account::Change::Logout));
    let data = window.snapshot("the guest", |data| !signed(data))?;
    assert_eq!(titles(&data), ["Of the guest"]);
    assert_eq!(data.prefs.peers.len(), 1);
    window.send(import(0));
    window.snapshot("Ada again", |data| titles(data) == ["Of Ada"])?;
    // The next credential of the same account changes nothing else.
    window.send(import(0));
    let before = window.until("the renewal", |update| {
        matches!(update, Update::Account(_)).then_some(())
    });
    before?;
    window.send(goal(
        &DocumentKey::new("missing", "main"),
        "It still works after an error",
    ));
    window.error()?;
    window.send(sprint("Another one"));
    let both = ["Another one", "Of Ada"];
    window.snapshot("the second document", |data| titles(data) == both)?;
    window.close()?;

    // The next start finds the documents of the account.
    let mut config = config;
    crate::accounts::follow(&mut config)?;
    let window = Window::open(config, async |_| Ok(()))?;
    assert_eq!(titles(&window.session.initial), both);
    window.close().map(drop)
}

/// A store that does not open must not take the account or the documents.
#[test]
fn an_account_without_its_store_leaves_the_earlier_one() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path().join("profile"));
    let file = dir.path().join("ada");
    credential(&config, &file)?;
    std::fs::write(config.data_dir.join("accounts"), "not a folder")?;
    let window = Window::open(config.clone(), async |ws| {
        ws.accounts = true;
        ws.apply(sprint("Of the guest")).await
    })?;
    window.send(Command::Account(account::Change::Import(file)));
    let error = window.error()?;
    assert!(error.contains("The account did not change"), "{error}");
    window.send(sprint("Later"));
    let both = ["Later", "Of the guest"];
    let data = window.snapshot("another edit", |data| titles(data) == both)?;
    assert!(data.account.expires_at.is_none());
    assert_eq!(config.profile().read()?, None);
    window.close().map(drop)
}

#[test]
fn a_silent_server_does_not_delay_another_one() -> Result<()> {
    let (_silent, url) = silent()?;
    let host = tokio::runtime::Runtime::new()?;
    let (client, drive, plan, server) = host.block_on(async {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let client = Client::new(reactor.clone());
        let drive = client.create_named(ph_examples::DRIVE, "Live").await?;
        let space = client.drive(&drive.key());
        let plan = space.create(ph_examples::SPRINT, "Plan", None).await?;
        let server = serve(Api::new(Host::open(reactor))?, "127.0.0.1:0".parse()?).await?;
        anyhow::Ok((client, drive.key(), plan.key(), server))
    })?;
    let interval = Duration::from_millis(1000);
    let peer = |id: &str, url: &str| Peer {
        interval_ms: interval.as_millis() as u64,
        ..Peer::new(id, url, &drive.document_id)
    };
    let silent = peer("a-silent", &format!("{url}/graphql/r"));
    let live = peer("live", &format!("http://{}/graphql/r", server.address));
    let window = Window::open(Config::in_memory(), async |ws| {
        // A server that worked before, and now does not answer.
        ws.prefs.peers = vec![silent, live];
        Ok(())
    })?;
    window.snapshot("the first documents", |data| {
        data.documents.iter().any(|item| item.key == plan)
    })?;
    window.send(Command::Select(plan.clone()));
    window.snapshot("the document", |data| data.selected.is_some())?;
    let mut slowest = Duration::ZERO;
    for turn in 0..2 {
        let text = format!("Turn {turn}");
        let start = Instant::now();
        let action = Action::new("SET_GOAL", json!({"goal": text}));
        host.block_on(client.apply(&plan, action))?;
        window.snapshot("the edit of the server", |data| has_goal(data, &text))?;
        slowest = slowest.max(start.elapsed());
    }
    assert!(slowest < 2 * interval, "{slowest:?}");
    assert!(window.close()? < Duration::from_secs(2));
    host.block_on(server.stop())
}

fn editor_package(dir: &Path) -> Result<std::path::PathBuf> {
    package_for(dir, ph_examples::files::ID)
}
fn package_for(dir: &Path, model: &str) -> Result<std::path::PathBuf> {
    let path = dir.join("powerhouse.json");
    std::fs::write(dir.join("editor.js"), "void 0")?;
    let manifest = json!({
        "formatVersion": 1, "hostApi": 1, "name": "example/editor",
        "artifacts": [{"path": "editor.js", "sha256": ph_packages::sha256(b"void 0")}],
        "extensions": [{"kind": "editor", "path": "editor.js", "export": "Test",
            "options": {"documentTypes": [model], "attachments": true}}],
    });
    std::fs::write(&path, manifest.to_string())?;
    Ok(path)
}

#[test]
fn an_edit_does_not_wait_for_the_dialog_of_an_editor() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config::in_memory();
    config.packages.push(editor_package(dir.path())?);
    let source = dir.path().join("notes.txt");
    std::fs::write(&source, "Powerhouse")?;
    let target = dir.path().join("saved.txt");
    // The person closes the dialog when the test does.
    let (choose, chosen) = tokio::sync::watch::channel(false);
    let path = target.clone();
    let mut plan = None;
    let window = Window::open(config, async |ws| {
        ws.save_dialog = Arc::new(move |name| {
            let (mut chosen, path) = (chosen.clone(), path.clone());
            Box::pin(async move {
                assert_eq!(name, "notes.txt");
                chosen.wait_for(|chosen| *chosen).await.ok()?;
                Some(path)
            })
        });
        ws.apply(sprint("Plan")).await?;
        plan = ws.prefs.selected.clone();
        let model = ph_examples::files::ID.into();
        let name = "Files".into();
        ws.apply(Command::New { model, name }).await?;
        let files = ws.prefs.selected.clone().context("no document")?;
        ws.apply(Command::Attach(files, source)).await
    })?;
    let data = window.session.initial.clone();
    let files = data.selected.as_ref().context("no document")?;
    let reference = &files.state["global"]["entries"][0]["attachment"];
    let save = || {
        let (sender, answer) = mpsc::channel();
        let operation = "save".into();
        let input = json!({"ref": reference});
        window.send(Command::EditorRead(
            files.key(),
            data.prefs.editor_epoch,
            EditorQuery::Attachment { operation, input },
            sender,
        ));
        answer
    };
    let answer = save();
    // An edit of another document, while the dialog is open.
    let start = Instant::now();
    let plan = plan.context("no document")?;
    window.send(goal(&plan, "Ready"));
    window.until("the edit", |update| {
        matches!(update, Update::Saved).then_some(())
    })?;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    let read = window.session.client.read();
    let doc = window.runtime.block_on(read.require(&plan))?;
    assert_eq!(doc.state["global"]["goal"], "Ready");
    assert!(answer.try_recv().is_err(), "the dialog is still open");
    choose.send(true)?;
    assert_eq!(answer.recv_timeout(SOON)?, json!({"result": null}));
    assert_eq!(std::fs::read_to_string(&target)?, "Powerhouse");
    // The window lists it too, and the person can cancel it there.
    choose.send(false)?;
    let answer = save();
    let jobs = window.jobs("the dialog", 1)?;
    assert_eq!(jobs[0].name, "Saving a file");
    window.send(Command::Cancel(jobs[0].id));
    assert_eq!(answer.recv_timeout(SOON)?["error"], "Save cancelled");
    // The end of the window ends the dialog, and the editor has its answer.
    let answer = save();
    assert!(window.close()? < Duration::from_secs(2));
    assert_eq!(answer.recv_timeout(SOON)?["error"], "Save cancelled");
    Ok(())
}

#[test]
fn a_command_that_fails_in_its_task_reports_its_error() -> Result<()> {
    let window = Window::open(Config::in_memory(), async |_| Ok(()))?;
    let missing = std::env::temp_dir().join("powerhouse-does-not-exist.phd");
    window.send(Command::Import(missing));
    let error = window.error()?;
    assert!(!error.is_empty());
    window.close().map(drop)
}

fn page(offset: usize) -> EditorQuery {
    EditorQuery::Operations {
        filter: ph_sdk::OperationFilter {
            effective: true,
            ..Default::default()
        },
        offset,
        limit: 5,
    }
}

#[test]
fn an_edit_does_not_wait_for_the_history_of_an_editor() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config::in_memory();
    config.packages.push(package_for(dir.path(), "lab/sprint")?);
    let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
    let builder = ph_runtime::Builder::new(config).store(store.clone());
    let window = Window::with(builder, async |ws| {
        ws.apply(sprint("Plan")).await?;
        let key = ws.prefs.selected.clone().context("no document")?;
        for i in 0..12 {
            ws.apply(goal(&key, &format!("Goal {i}"))).await?;
        }
        Ok(())
    })?;
    let data = window.session.initial.clone();
    let key = data.prefs.selected.clone().context("no document")?;
    let read = |offset| {
        let (sender, answer) = mpsc::channel();
        let epoch = data.prefs.editor_epoch;
        window.send(Command::EditorRead(
            key.clone(),
            epoch,
            page(offset),
            sender,
        ));
        answer
    };
    let pause = Pause {
        namespace: "log",
        read: Default::default(),
        resume: Default::default(),
    };
    *store.pause.lock().unwrap() = Some(pause.clone());
    let answer = read(0);
    let paused = pause.read.notified();
    window
        .runtime
        .block_on(async { tokio::time::timeout(SOON, paused).await })
        .context("the history does not read the log")?;
    window.send(goal(&key, "Ready"));
    let shown = window.snapshot("the edit", |data| has_goal(data, "Ready"))?;
    assert!(answer.try_recv().is_err(), "the history has its answer");
    pause.resume.notify_one();
    assert!(answer.recv_timeout(SOON)?["result"]["totalCount"].is_u64());

    // All pages of one revision need the log only one time.
    let first = read(0).recv_timeout(SOON)?;
    let total = first["result"]["totalCount"].as_u64().context("no total")?;
    assert_eq!(first["result"]["nextCursor"], "5");
    store.take_logs();
    let mut rows = vec![];
    for offset in (0..total as usize).step_by(5) {
        let page = read(offset).recv_timeout(SOON)?;
        assert_eq!(page["result"]["totalCount"], total);
        rows.extend(page["result"]["results"].as_array().unwrap().clone());
    }
    assert_eq!(store.take_logs(), Vec::<String>::new());
    assert_eq!(rows.len() as u64, total);
    assert!(
        rows.iter()
            .any(|row| row["action"]["input"]["goal"] == "Ready")
    );
    assert!(shown.editor_context.is_some());
    window.send(goal(&key, "Last"));
    window.snapshot("the edit", |data| has_goal(data, "Last"))?;
    let next = read(0).recv_timeout(SOON)?;
    assert_eq!(next["result"]["totalCount"], total + 1);
    window.close().map(drop)
}

#[test]
fn an_edit_does_not_wait_for_a_copy() -> Result<()> {
    let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
    let builder = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
    let mut folder = None;
    let window = Window::with(builder, async |ws| {
        let drive = studio(ws).await?;
        let made = drive.mkdir("Plans", None).await?;
        for name in ["One", "Two", "Three"] {
            let model = ph_examples::SPRINT;
            drive.create(model, name, Some(&made.id)).await?;
        }
        folder = Some(made.id);
        ws.apply(sprint("Open")).await
    })?;
    let data = window.session.initial.clone();
    let key = data.prefs.selected.clone().context("no document")?;
    let all = |include_deleted| {
        let read = window.session.client.read();
        let filter = ph_sdk::Filter {
            include_deleted,
            ..Default::default()
        };
        let found = window.runtime.block_on(read.find(&filter));
        anyhow::Ok(found?.len())
    };
    let count = || all(false);
    let before = count()?;
    let start = |name: &str| {
        let pause = Pause {
            namespace: "reactor.view",
            read: Default::default(),
            resume: Default::default(),
        };
        *store.gate.lock().unwrap() = Some(pause.clone());
        window.send(Command::Copy {
            id: folder.clone().unwrap(),
            name: name.into(),
        });
        let paused = pause.read.notified();
        let paused = async { tokio::time::timeout(SOON, paused).await };
        window.runtime.block_on(paused).context("no copy")?;
        anyhow::Ok(pause)
    };

    let pause = start("Second")?;
    let jobs = window.jobs("the copy", 1)?;
    assert_eq!(jobs[0].name, "Copying \"Second\"…");
    window.send(goal(&key, "Ready"));
    let shown = window.snapshot("the edit", |data| has_goal(data, "Ready"))?;
    assert!(!shown.folders.iter().any(|folder| folder.name == "Second"));
    pause.resume.notify_one();
    window.snapshot("the copy", |data| {
        data.folders.iter().any(|folder| folder.name == "Second")
    })?;
    assert_eq!(count()?, before + 3);

    // A cancelled one takes back what it stored.
    let ever = all(true)?;
    let pause = start("Third")?;
    let jobs = window.jobs("the copy", 1)?;
    window.send(Command::Cancel(jobs[0].id));
    window.jobs("no copy", 0)?;
    pause.resume.notify_one();
    let end = Instant::now() + SOON;
    // First it stores the document that was on its way, and then deletes it.
    while count()? != before + 3 || all(true)? != ever + 1 {
        anyhow::ensure!(Instant::now() < end, "parts of the copy stay");
        std::thread::sleep(Duration::from_millis(10));
    }
    window.close().map(drop)
}

/// The app and an account end only after a copy took back its documents. The
/// person learns about those that it could not delete.
#[tokio::test]
async fn a_copy_ends_after_its_cleanup() -> Result<()> {
    for locked in [false, true] {
        let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
        let builder = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
        let mut ws = Workspace::open(builder.open().await?).await?;
        let drive = studio(&mut ws).await?;
        let folder = drive.mkdir("Plans", None).await?.id;
        let client = ws.runtime.client.clone();
        for name in ["One", "Two"] {
            let place = Some(folder.as_str());
            let made = drive.create(ph_examples::SPRINT, name, place).await?;
            if locked {
                let grants = ["global", "local", "document", "auth"].map(|scope| {
                    json!({"id": scope, "description": "", "effect": "allow",
                        "principal": {"anyone": true},
                        "capability": {"can": "read", "scope": scope}})
                });
                let init = json!({"version": 1, "grants": grants});
                let init = Action::scoped("auth", "INITIALIZE_AUTH", init);
                let init = client.execute(&made.key(), vec![init]).await?;
                init.readable().await?.ensure_applied()?;
            }
        }
        let count = async || anyhow::Ok(client.read().find(&Default::default()).await?.len());
        let before = count().await?;
        let pause = Pause {
            namespace: "reactor.view",
            read: Default::default(),
            resume: Default::default(),
        };
        *store.gate.lock().unwrap() = Some(pause.clone());
        let copy = Command::Copy {
            id: folder,
            name: "Copy".into(),
        };
        let Step::Later(work) = ws.begin(copy)? else {
            bail!("a copy is slow");
        };
        let mut jobs = Jobs::default();
        jobs.start(work, None);
        let stored = tokio::time::timeout(SOON, pause.read.notified());
        stored.await.context("the copy stores nothing")?;
        let resumed = async { pause.resume.notify_one() };
        let (errors, ()) = tokio::join!(jobs.cancel_all(), resumed);
        assert_eq!(count().await?, before + usize::from(locked));
        assert_eq!(errors.len(), usize::from(locked), "{errors:?}");
        let named = |error: &anyhow::Error| error.to_string().contains("without a place");
        assert!(errors.iter().all(named), "{errors:?}");
        ws.close().await?;
    }
    Ok(())
}

/// The work of a slow command, and its result.
async fn later(ws: &mut Workspace, command: Command) -> Result<Finished> {
    match ws.begin(command)? {
        Step::Later(work) => work.task.await,
        Step::Now(command) => bail!("{command:?} is quick"),
    }
}

/// In a box, because a test thread has a small stack.
fn finish(ws: &mut Workspace, finished: Finished) -> futures::future::BoxFuture<'_, Result<()>> {
    Box::pin(ws.finish(finished))
}

#[tokio::test]
async fn a_result_goes_only_to_the_place_that_it_belongs_to() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    ws.demo().await?;
    let drive = ws.prefs.drive.clone().unwrap();
    // A document that this workspace does not have.
    let mut other = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    other.apply(sprint("Plan")).await?;
    let doc = other.prefs.selected.clone().unwrap();
    let file = dir.path().join("plan.phd");
    other.apply(Command::Export(doc, file.clone())).await?;
    other.close().await?;

    // The person goes to the list of the drive while the import runs. The
    // document appears there, and nothing opens it.
    let imported = later(&mut ws, Command::Import(file.clone())).await?;
    ws.apply(Command::Location {
        drive: Some(drive.clone()),
        folder: None,
    })
    .await?;
    let before = ws.snapshot().await?.visible.len();
    finish(&mut ws, imported).await?;
    assert_eq!(ws.snapshot().await?.visible.len(), before + 1);
    assert_eq!(ws.prefs.selected, None);
    // Without a step of the person it opens.
    ws.apply(Command::Import(file.clone())).await?;
    assert!(ws.prefs.selected.is_some());

    // The document is gone when its file is there.
    ws.apply(Command::New {
        model: ph_examples::files::ID.into(),
        name: "Files".into(),
    })
    .await?;
    let files = ws.prefs.selected.clone().unwrap();
    let uploaded = later(&mut ws, Command::Attach(files.clone(), file.clone())).await?;
    ws.apply(Command::Delete(files)).await?;
    let error = finish(&mut ws, uploaded).await.unwrap_err().to_string();
    assert_eq!(error, "The document was deleted, so plan.phd was not added");

    // The drive is gone when the document is there.
    let imported = later(&mut ws, Command::Import(file)).await?;
    ws.apply(Command::Delete(drive)).await?;
    let error = finish(&mut ws, imported).await.unwrap_err().to_string();
    assert!(error.starts_with("The drive was deleted"), "{error}");
    ws.close().await
}

/// A drop puts each of its files into the drive on its own.
#[tokio::test]
async fn a_dropped_file_costs_the_same_in_a_large_drive() -> Result<()> {
    use ph_sdk::{Relationship, system_models::DRIVE};
    let store = crate::watched::Watched::new(Arc::new(ph_store::MemoryStore::default()));
    let builder = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
    let ws = Workspace::open(builder.open().await?).await?;
    let client = &ws.runtime.client;
    let mut work = vec![];
    for files in [0, 5000] {
        let drive = client.create_named(DRIVE, "Drive").await?.key();
        let link = |n: usize| {
            let id = format!("file-{n}");
            let link = Relationship::new(&drive, &id, ph_drive::CHILD);
            let link = link.metadata(ph_drive::metadata(ph_examples::SPRINT, Some(&id)));
            link.action("ADD_RELATIONSHIP")
        };
        let links: Vec<_> = (0..files).map(link).collect();
        for links in links.chunks(500) {
            let job = client.reactor().submit(&drive, links.to_vec()).await?;
            job.readable().await?.ensure_applied()?;
        }
        let mut dropped = vec![];
        for n in 0..100 {
            let name = format!("Plan {n}");
            dropped.push(client.create_named(ph_examples::SPRINT, &name).await?);
        }
        store.take();
        for document in &dropped {
            crate::work::place(client, document, &drive, None).await?;
        }
        work.push(store.take().read);
    }
    // A background task can read a record more or less.
    let more = work[1].saturating_sub(work[0]);
    assert!(more < 100, "{work:?} records for 100 files");
    ws.close().await
}

/// Another person can delete the drive that is open here.
#[test]
fn an_import_works_after_the_open_drive_is_gone() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("plan.phd");
    let mut drive = None;
    let window = Window::open(Config::in_memory(), async |ws| {
        ws.demo().await?;
        drive = ws.prefs.drive.clone();
        ws.apply(sprint("Plan")).await?;
        let plan = ws.prefs.selected.take().context("no document")?;
        ws.apply(Command::Export(plan, file.clone())).await
    })?;
    let client = window.session.client.clone();
    let drive = drive.context("no drive")?;
    window
        .runtime
        .block_on(client.delete(&drive, ph_sdk::Propagation::Orphan))?;
    window.snapshot("the start screen", |data| data.prefs.drive.is_none())?;
    window.send(Command::Import(file));
    let data = window.snapshot("the document", |data| data.selected.is_some())?;
    assert_eq!(data.selected.as_ref().unwrap().header.name, "Plan");
    window.close().map(drop)
}

/// A reducer can need minutes for a large import. The store has it, so that the
/// window does not wait for it.
#[test]
fn the_window_closes_during_a_long_import() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("intake.phd");
    let slow = Arc::new(AtomicBool::new(false));
    let builder = |profile: &str| {
        let (intake, slow) = (ph_examples::intake()?, slow.clone());
        let definition = intake.definition().clone();
        let model = ph_model::Model::new(definition, 1, move |state, action, context| {
            if slow.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(500));
            }
            intake.reduce(state, action, context)
        })?;
        let mut config = Config::in_memory();
        config.memory = false;
        config.data_dir = dir.path().join(profile);
        ph_runtime::Builder::new(config).model(model)
    };
    let mut key = None;
    let first = Window::with(builder("first")?, async |ws| {
        let client = ws.runtime.client.clone();
        let doc = client.create_named(ph_examples::INTAKE, "Intake").await?;
        for n in 0..8 {
            let mark = Action::new("MARK", json!({"label": "a", "n": n}));
            client.apply(&doc.key(), mark).await?;
        }
        key = Some(doc.key());
        ws.apply(Command::Export(doc.key(), file.clone())).await
    })?;
    first.close()?;

    let second = Window::with(builder("second")?, async |_| Ok(()))?;
    let mut events = second.session.client.reactor().subscribe();
    slow.store(true, Ordering::Relaxed);
    second.send(Command::Import(file));
    // The store has the job now.
    let job = async { tokio::time::timeout(SOON, events.recv()).await };
    second.runtime.block_on(job)??;
    std::thread::sleep(Duration::from_millis(600));
    let time = second.close()?;
    assert!(time < Duration::from_secs(2), "{time:?}");

    slow.store(false, Ordering::Relaxed);
    let key = key.context("no document")?;
    let again = Window::with(builder("second")?, async |ws| {
        let end = Instant::now() + SOON;
        while ws.runtime.client.read().get(&key).await?.is_none() {
            anyhow::ensure!(Instant::now() < end, "the import did not continue");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    })?;
    again.close().map(drop)
}

/// Another app reads these names and folders.
#[test]
fn a_folder_downloads_as_a_zip_file_with_its_tree() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("saved.zip");
    let mut folder = None;
    let window = Window::open(Config::in_memory(), async |ws| {
        let saved = path.clone();
        ws.save_dialog = Arc::new(move |name| {
            assert_eq!(name, "Reports.zip");
            let saved = saved.clone();
            Box::pin(async move { Some(saved) })
        });
        let client = ws.runtime.client.clone();
        let drive = client.create_named(ph_drive::DRIVE, "Studio").await?;
        let space = client.drive(&drive.key());
        let reports = space.mkdir("Reports", None).await?;
        let year = space.mkdir("2026/27", Some(&reports.id)).await?;
        space.mkdir("..", Some(&reports.id)).await?;
        for (name, folder) in [
            ("Plan", None),
            ("Old", Some(&year.id)),
            ("New", Some(&year.id)),
        ] {
            let folder = folder.map(String::as_str);
            space.create(ph_examples::SPRINT, name, folder).await?;
        }
        ws.prefs.drive = Some(drive.key());
        folder = Some(reports.id);
        Ok(())
    })?;
    let id = folder.context("no folder")?;
    let name = "Reports".into();
    window.send(Command::DownloadFolder { id, name });
    let told = window.until("the end", |update| match update {
        Update::Told(_, message) => Some(message),
        _ => None,
    })?;
    assert_eq!(told, "Downloaded 2 files");
    let mut zip = zip::ZipArchive::new(std::fs::File::open(&path)?)?;
    let names = zip.file_names().map(|name| Ok(name?.into_owned()));
    let mut names = names.collect::<Result<Vec<_>>>()?;
    names.sort();
    let files = [
        "Reports/2026-27/New.sprint.phd",
        "Reports/2026-27/Old.sprint.phd",
    ];
    let folders = ["Reports/", "Reports/-/", "Reports/2026-27/"];
    assert_eq!(names, [&folders[..], &files].concat());
    let mut bytes = vec![];
    std::io::Read::read_to_end(&mut zip.by_name(files[1])?, &mut bytes)?;
    assert_eq!(ph_sdk::Archive::decode(&bytes)?.header["name"], "Old");
    window.close().map(drop)
}

type Files = Vec<Arc<Upload>>;
impl Window {
    /// The list of uploads, when each one is in the stage that `is` accepts.
    fn uploads(&self, what: &str, is: impl Fn(&[Arc<Upload>]) -> bool) -> Result<Files> {
        self.until(what, |update| match update {
            Update::Uploads(files) if is(&files) => Some(files),
            _ => None,
        })
    }
    /// The page of the drive has these documents, at the latest soon.
    fn documents(&self, names: &[&str]) -> Result<()> {
        self.send(Command::Refresh);
        let title = |item: &Arc<crate::workspace::Item>| item.title.clone();
        let mut last = vec![];
        let found = self.until("the page", |update| {
            if let Update::Snapshot(data) = update {
                last = data.visible.iter().map(title).collect();
            }
            (last == names).then_some(())
        });
        found.with_context(|| format!("{last:?}"))
    }
}
fn ended(files: &[Arc<Upload>]) -> bool {
    let ends = |file: &Arc<Upload>| !matches!(file.stage, Stage::Waiting | Stage::Running(_));
    files.iter().all(ends)
}
async fn studio(ws: &mut Workspace) -> Result<ph_sdk::Drive> {
    let client = ws.runtime.client.clone();
    let key = client.create_named(ph_drive::DRIVE, "Studio").await?.key();
    ws.prefs.drive = Some(key.clone());
    Ok(client.drive(&key))
}

/// The other ways in send `Command::Import`, see `tests/workspace.rs`.
#[test]
fn a_file_with_each_ending_can_be_dropped_on_a_drive() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let endings = ["phd", "phdm", "zip", "phdoc"];
    let file = |ending: &str| dir.path().join(format!("Plan {ending}.{ending}"));
    let window = Window::open(Config::in_memory(), async |ws| {
        studio(ws).await?;
        let client = &ws.runtime.client;
        for ending in endings {
            let doc = client.create_named(ph_examples::SPRINT, ending).await?;
            std::fs::write(file(ending), client.export(&doc.key()).await?.encode()?)?;
        }
        Ok(())
    })?;
    let paths = endings.iter().map(|ending| file(ending)).collect();
    window.send(Command::Upload(Change::Add(paths)));
    let files = window.uploads("the end", |files| files.len() == 4 && ended(files))?;
    let done = |file: &Arc<Upload>| matches!(file.stage, Stage::Done(_));
    assert!(files.iter().all(done), "{files:?}");
    window.close().map(drop)
}

#[test]
fn dropped_files_go_to_the_open_folder_and_ask_about_a_double_one() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = |name: &str| dir.path().join(name);
    std::fs::write(file("Broken.phd"), "no")?;
    std::fs::write(file("notes.txt"), "no")?;
    let window = Window::open(Config::in_memory(), async |ws| {
        let space = studio(ws).await?;
        let client = &ws.runtime.client;
        let folder = space.mkdir("Reports", None).await?;
        for name in ["Plan", "Budget"] {
            let doc = client.create_named(ph_examples::SPRINT, name).await?;
            let bytes = client.export(&doc.key()).await?.encode()?;
            std::fs::write(file(&format!("{name}.sprint.phd")), bytes)?;
            if name == "Plan" {
                space.add(&doc, Some(&folder.id)).await?;
            } else {
                // The person deleted it here and has only the file.
                client
                    .delete(&doc.key(), ph_sdk::Propagation::Orphan)
                    .await?;
            }
        }
        std::fs::copy(file("Budget.sprint.phd"), file("Costs (1).phd"))?;
        ws.prefs.folder = Some(folder.id);
        Ok(())
    })?;
    let names = [
        "Plan.sprint.phd",
        "Broken.phd",
        "Budget.sprint.phd",
        "notes.txt",
        "Costs (1).phd",
    ];
    let paths = names.iter().map(|name| file(name)).collect();
    window.send(Command::Upload(Change::Add(paths)));
    let files = window.uploads("the end", |files| files.len() == 5 && ended(files))?;
    assert!(files.iter().map(|file| file.name.as_str()).eq(names));
    let [plan, broken, budget, notes, costs] = &files[..] else {
        bail!("{files:?}")
    };
    assert_eq!(plan.stage, Stage::Exists);
    assert_eq!(plan.model.as_deref(), Some(ph_examples::SPRINT));
    let failed = |file: &Upload, reason: &str| match &file.stage {
        Stage::Failed(error) => assert!(error.contains(reason), "{error}"),
        stage => panic!("{stage:?}"),
    };
    failed(broken, "is not a Powerhouse document");
    failed(notes, "notes.txt is not a Powerhouse document");
    assert!(matches!(budget.stage, Stage::Done(_)), "{budget:?}");
    // The same document in another file.
    assert_eq!(costs.stage, Stage::Exists);
    for file in [plan, costs] {
        window.send(Command::Upload(Change::Copy(file.id)));
    }
    let done = |file: &Arc<Upload>| matches!(file.stage, Stage::Done(_));
    let files = window.uploads("the copies", |files| {
        files.iter().filter(|file| done(file)).count() == 3
    })?;
    window.documents(&["Budget", "Costs (1)", "Plan", "Plan (2)"])?;
    // The list is empty only when the person says so.
    window.send(Command::Upload(Change::Cancel(files[1].id)));
    assert_eq!(window.uploads("one less", |_| true)?.len(), 4);
    window.send(Command::Upload(Change::Clear(files[0].drive.clone())));
    window.uploads("the empty list", |files| files.is_empty())?;
    window.close().map(drop)
}

#[test]
fn an_archive_with_folders_makes_them_again() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("Reports.zip");
    let mut folder = None;
    let window = Window::open(Config::in_memory(), async |ws| {
        let saved = path.clone();
        ws.save_dialog = Arc::new(move |_| {
            let saved = saved.clone();
            Box::pin(async move { Some(saved) })
        });
        let space = studio(ws).await?;
        let reports = space.mkdir("Reports", None).await?;
        let year = space.mkdir("2026", Some(&reports.id)).await?;
        for (name, folder) in [("Plan", &reports), ("Old", &year)] {
            space
                .create(ph_examples::SPRINT, name, Some(&folder.id))
                .await?;
        }
        folder = Some(reports.id);
        Ok(())
    })?;
    let id = folder.context("no folder")?;
    let name = "Reports".into();
    window.send(Command::DownloadFolder {
        id: id.clone(),
        name,
    });
    window.until("the file", |update| {
        matches!(update, Update::Told(..)).then_some(())
    })?;
    // The folder and one of its documents are there. The other folder is gone.
    window.send(Command::Location {
        drive: window.session.initial.prefs.drive.clone(),
        folder: Some(id.clone()),
    });
    let data = window.snapshot("the folder", |data| data.path.len() == 1)?;
    let delete = true;
    let year = data.inside[0].id.clone();
    window.send(Command::RemoveNode { id: year, delete });
    window.send(Command::Location {
        drive: data.prefs.drive.clone(),
        folder: None,
    });
    window.send(Command::Upload(Change::Add(vec![path])));
    let files = window.uploads("the end", |files| files.len() == 2 && ended(files))?;
    let stage = |name: &str| {
        let file = files.iter().find(|file| file.name == name);
        file.map(|file| file.stage.clone())
    };
    assert_eq!(stage("Plan.sprint.phd"), Some(Stage::Exists));
    assert!(matches!(stage("Old.sprint.phd"), Some(Stage::Done(_))));
    window.send(Command::Location {
        drive: data.prefs.drive.clone(),
        folder: Some(id),
    });
    let data = window.snapshot("the folder again", |data| data.path.len() == 1)?;
    assert_eq!(data.inside[0].name, "2026");
    assert_eq!(data.inside[0].files, 1);
    window.close().map(drop)
}

/// Each import is in memory. A cancelled one still ends its write, and the next
/// one starts after that, from the list as well as from the dialog.
#[test]
fn imports_never_run_at_the_same_time() -> Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    let dir = tempfile::tempdir()?;
    let slow = Arc::new(AtomicBool::new(false));
    let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (intake, busy) = (ph_examples::intake()?, slow.clone());
    let (inside, highest) = (now.clone(), most.clone());
    let definition = intake.definition().clone();
    let model = ph_model::Model::new(definition, 1, move |state, action, context| {
        if busy.load(SeqCst) {
            highest.fetch_max(inside.fetch_add(1, SeqCst) + 1, SeqCst);
            std::thread::sleep(Duration::from_millis(300));
            inside.fetch_sub(1, SeqCst);
        }
        intake.reduce(state, action, context)
    })?;
    let paths: Vec<_> = (0..4)
        .map(|n| dir.path().join(format!("{n}.phd")))
        .collect();
    let builder = ph_runtime::Builder::new(Config::in_memory()).model(model);
    let window = Window::with(builder?, async |ws| {
        studio(ws).await?;
        // This store must not know the documents.
        let mut registry = ph_examples::registry()?;
        registry.register(ph_examples::intake()?)?;
        let client = Client::new(Reactor::memory(registry)?);
        for (n, path) in paths.iter().enumerate() {
            let name = n.to_string();
            let doc = client.create_named(ph_examples::INTAKE, &name).await?;
            let mark = Action::new("MARK", json!({"label": "a", "n": n}));
            client.apply(&doc.key(), mark).await?;
            std::fs::write(path, client.export(&doc.key()).await?.encode()?)?;
        }
        Ok(())
    })?;
    slow.store(true, SeqCst);
    let wait = |what: &str, is: &dyn Fn() -> bool| {
        let end = Instant::now() + SOON;
        while !is() {
            anyhow::ensure!(Instant::now() < end, "{what}");
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    };
    let runs = || now.load(SeqCst) == 1;
    // Two from the dialog, of which the first one is cancelled, and two files on
    // the list with the same.
    for path in &paths[..2] {
        window.send(Command::Import(path.clone()));
    }
    let jobs = window.jobs("two imports", 2)?;
    wait("the first import", &runs)?;
    window.send(Command::Upload(Change::Add(paths[2..].to_vec())));
    window.send(Command::Cancel(jobs[0].id));
    let files = window.uploads("the first upload", |files| {
        matches!(files[0].stage, Stage::Running(20..))
    })?;
    wait("the first upload", &runs)?;
    window.send(Command::Upload(Change::Cancel(files[0].id)));
    let files = window.uploads("the end", |files| files.len() == 1 && ended(files))?;
    assert!(matches!(files[0].stage, Stage::Done(_)), "{files:?}");
    assert_eq!(most.load(SeqCst), 1);
    // The cancelled one is not in the drive.
    window.documents(&["1", "3"])?;
    window.close().map(drop)
}

/// The person closed the dialog, so the window has to say what went wrong.
#[test]
fn an_error_after_the_dialog_closed_is_not_lost() -> Result<()> {
    let window = Window::open(Config::in_memory(), async |ws| ws.demo().await)?;
    let drive = window.runtime.block_on(async {
        let view = window.session.client.read();
        let found = view.find(&Default::default()).await?;
        let mut found = found.into_iter();
        let drive = found.find(|doc| is_drive(&doc.header.document_type));
        drive.map(|doc| doc.key()).context("no drive")
    })?;
    let gone = |cmd| {
        let (sender, _) = oneshot::channel();
        let left = CancellationToken::new();
        left.cancel();
        let answer = Some(Answer {
            sender,
            left: Some(left),
        });
        assert!(window.session.commands.put(cmd, answer));
    };
    // This one ended together with its dialog, which is no error.
    gone(Command::Import("no such file.phd".into()));
    gone(Command::Rename(drive, " ".into()));
    assert_eq!(window.error()?, "The name is empty");
    window.close()?;
    Ok(())
}

/// A second panic would end the program without the message of the first one.
#[test]
fn a_panic_of_the_work_does_not_wait_for_the_lock_of_the_window() -> Result<()> {
    let runtime = tokio::runtime::Runtime::new()?;
    let ws = runtime.block_on(async {
        let runtime = Runtime::open(Config::in_memory()).await?;
        Workspace::open(runtime).await
    })?;
    let context = egui::Context::default();
    let (target, updates) = mpsc::channel();
    let (online, _) = watch::channel(Online::new(&ws));
    let back = ReturnPath {
        context: context.clone(),
        target,
        online,
        changes: Default::default(),
        closing: false,
    };
    let ended = context.data(|_| {
        let work = std::thread::spawn(move || {
            let _back = back;
            panic!("the work fails");
        });
        let end = Instant::now() + Duration::from_secs(5);
        while !work.is_finished() && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(5));
        }
        work.is_finished()
    });
    assert!(ended, "it waits for the lock");
    assert!(matches!(updates.recv_timeout(SOON)?, Update::Closed));
    runtime.block_on(ws.close())
}

#[test]
fn a_document_that_waits_for_a_model_appears_with_it() -> Result<()> {
    use ph_packages::{Artifact, Binding, ModelPin, PackageManifest};
    let names = ["First plan", "Second plan"];
    let arrive = async |ws: &mut Workspace| waiting(ws.runtime.store().clone(), &names).await;
    let there = |data: &Snapshot| data.documents.len() == names.len();
    // The model came while the app was closed.
    let window = Window::open(Config::in_memory(), arrive)?;
    window.snapshot("the documents after a start", there)?;
    window.close()?;

    // A person installs its package in the open app.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    // The package needs the npm modules of the checkout.
    let folder = tempfile::tempdir_in(root.canonicalize()?.join("target"))?;
    std::fs::copy(
        root.join("interop/sprint.ts"),
        folder.path().join("sprint.ts"),
    )?;
    let mut package = PackageManifest::new("sprint");
    let file = Artifact::capture(folder.path(), "sprint.ts")?;
    package.artifacts.push(file);
    package.models.push(Binding::Node {
        path: "sprint.ts".into(),
        export: "Sprint".into(),
        args: vec![],
        provides: vec![ModelPin::new(&ph_examples::sprint()?)?],
    });
    let manifest = folder.path().join("powerhouse.json");
    std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
    let approved = ph_runtime::Approved::local(&manifest);
    let registry = approved.registry_url.clone();
    let config = Config {
        examples: false,
        catalog: vec![approved],
        ..Config::in_memory()
    };
    let window = Window::open(config, arrive)?;
    assert!(window.session.initial.documents.is_empty());
    let name = "sprint".into();
    let install = crate::packages::Change::Install { name, registry };
    window.send(Command::Package(install));
    window.snapshot("the documents after the package", there)?;
    window.close()?;
    Ok(())
}
