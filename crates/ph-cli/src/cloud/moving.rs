//! `ph-rs cloud move`: a store moves to a new server, and the two never both
//! take changes. The folder of the move has the steps and the archive. A second
//! run compares them with the servers and goes on.
use crate::{
    Options,
    backup::{self, ARCHIVE},
    online::Server,
    release::confirm,
    transfer::{self, Checked, Remote},
};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::private;
use ph_runtime::{Builder, Runtime};
use ph_store::{
    Commit, MemoryStore, Moved, Store,
    archive::{Header, Writer},
};
use ph_switchboard::{
    Config,
    moving::{self, Heads, PATH, Side, is_address},
};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    ffi::{OsStr, OsString},
    fs::{self, File, TryLockError},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

/// The steps in the folder of the move.
const STEPS: &str = "move.json";
const LOCK: &str = "move.lock";

#[derive(clap::Args)]
pub struct Move {
    /// The old server: its address, or the data folder of a server on this
    /// computer that does not run.
    #[arg(long, value_name = "ADDRESS OR FOLDER")]
    from: String,
    /// The new server: the address of a Worker, or an empty data folder.
    #[arg(long, value_name = "ADDRESS OR FOLDER")]
    to: String,
    /// Send the token in this environment variable to the old server. Its account
    /// is an administrator there.
    #[arg(long, value_name = "VARIABLE")]
    from_token_env: Option<String>,
    /// The same for the new server.
    #[arg(long, value_name = "VARIABLE")]
    to_token_env: Option<String>,
    /// The address that the old server names to its clients. The default is the
    /// one in --to.
    #[arg(long, value_name = "URL")]
    address: Option<String>,
    /// The folder for the steps and the archive. Name the same one again to go on.
    #[arg(long, default_value = "powerhouse-move")]
    work: PathBuf,
    /// Only compare the servers.
    #[arg(long)]
    check: bool,
    /// Move also if the new server has other settings or another key.
    #[arg(long)]
    accept_differences: bool,
    /// Ask nothing.
    #[arg(long, short)]
    yes: bool,
    /// Let the old server take changes again. The new one must not have the
    /// store.
    #[arg(long, conflicts_with = "check")]
    give_up: bool,
    /// With --give-up: the new server does not exist any more, or nobody will
    /// use it again.
    #[arg(long, requires = "give_up")]
    target_is_gone: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Step {
    Begun,
    /// The new server does nothing but wait for the archive.
    Reserved,
    /// The old server takes no changes, or soon does not.
    Closing,
    /// The archive has the closed store.
    Saved,
    /// The new server can have the whole store at any time from now on.
    Sending,
    Done,
    GivenUp,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    id: String,
    from: String,
    to: String,
    address: String,
    step: Step,
    /// The new server before it began to wait. Then nobody can ask it.
    target: Option<Side>,
    /// Where the files of the attachments go.
    files: Option<String>,
    archive: Option<Saved>,
}
impl Plan {
    /// What the mark of the old server says about the new one.
    fn target(&self) -> &str {
        named(&self.to)
    }
}
/// What the archive has.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Saved {
    sha256: String,
    head: u64,
    operations: u64,
    heads: Heads,
    attachments: usize,
    packages: usize,
}
impl Saved {
    fn of(checked: Checked) -> Self {
        Self {
            sha256: checked.end.sha256,
            head: checked.end.head,
            operations: checked.end.events,
            heads: checked.heads,
            attachments: checked.attachments,
            packages: checked.packages,
        }
    }
}

/// A file of this command that has no name yet.
fn is_part(name: &OsStr) -> bool {
    name.to_str().is_some_and(|name| name.starts_with(".tmp"))
}

/// The folder of a move. Only one program at a time uses it.
struct Work {
    folder: PathBuf,
    plan: Plan,
    _lock: File,
}
impl Work {
    fn open(folder: &Path, from: &str, to: &str, address: String) -> Result<Self> {
        let steps = folder.join(STEPS);
        let there = steps.try_exists()?;
        if !there && folder.exists() {
            let mut all = fs::read_dir(folder)?;
            let own = |name: OsString| name == LOCK || name == backup::FILES || is_part(&name);
            ensure!(
                all.all(|entry| entry.is_ok_and(|entry| own(entry.file_name()))),
                "{} has other files. Name a new folder with `--work`",
                folder.display()
            );
        } else if !there {
            private::create_folder(folder)?;
        }
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(folder.join(LOCK))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                bail!("another program does the move in {}", folder.display())
            }
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        // A run that ended in the middle of a file left it. It has private data.
        for entry in fs::read_dir(folder)? {
            let entry = entry?;
            if is_part(&entry.file_name()) && entry.file_type()?.is_file() {
                fs::remove_file(entry.path())?;
            }
        }
        let new = || Plan {
            id: uuid::Uuid::new_v4().to_string(),
            from: from.into(),
            to: to.into(),
            address: address.clone(),
            step: Step::Begun,
            target: None,
            files: None,
            archive: None,
        };
        let plan = if there {
            let mut plan: Plan = serde_json::from_slice(&fs::read(&steps)?)
                .with_context(|| format!("{} is not valid", steps.display()))?;
            ensure!(
                plan.from == from && plan.to == to,
                "{} has the move from {} to {}. Name another folder with `--work`",
                folder.display(),
                plan.from,
                plan.to
            );
            if plan.step == Step::GivenUp {
                plan = Plan {
                    files: plan.files.take(),
                    target: plan.target.take(),
                    ..new()
                };
            }
            plan
        } else {
            new()
        };
        Ok(Self {
            folder: folder.into(),
            plan,
            _lock: lock,
        })
    }
    fn archive(&self) -> PathBuf {
        self.folder.join(ARCHIVE)
    }
    /// The step is on the disk before the work that it allows.
    fn note(&mut self, step: Step) -> Result<()> {
        self.plan.step = step;
        let mut file = private::temporary_in(&self.folder)?;
        file.write_all(&serde_json::to_vec_pretty(&self.plan)?)?;
        file.as_file().sync_all()?;
        file.persist(self.folder.join(STEPS))?;
        Ok(())
    }
    /// The archive of the closed store, if it is on the disk already.
    async fn saved(&self, head: u64) -> Option<Saved> {
        let known = self.plan.archive.as_ref()?;
        let found = Saved::of(transfer::check(&self.archive()).await.ok()?);
        (found == *known && found.head == head).then_some(found)
    }
}

/// The old server.
enum Source {
    Server(Remote),
    /// No other program can open this store meanwhile.
    Folder(Box<Runtime>, Box<Config>),
}
impl Source {
    async fn side(&self) -> Result<Side> {
        match self {
            Self::Server(server) => loop {
                let answer = server.call(Method::GET, PATH, &[], None).await?;
                let side: Side = serde_json::from_value(asked(answer)?)?;
                // It reads a part of its history for each question.
                if side.used.is_some() {
                    break Ok(side);
                }
            },
            Self::Folder(runtime, config) => loop {
                let side = moving::side(runtime, config).await?;
                if side.used.is_some() {
                    break Ok(side);
                }
            },
        }
    }
    async fn heads(&self) -> Result<Heads> {
        match self {
            Self::Server(server) => heads(server).await,
            Self::Folder(runtime, _) => all_heads(runtime.store().as_ref()).await,
        }
    }
    async fn close(&self, plan: &Plan) -> Result<()> {
        match self {
            Self::Server(server) => {
                let order = json!({"to": plan.address, "id": plan.id, "target": plan.target()});
                asked(server.call(Method::POST, PATH, &[], Some(order)).await?).map(drop)
            }
            Self::Folder(runtime, _) => {
                let target = Some(plan.target());
                moving::close(runtime.reactor(), &plan.address, &plan.id, target).await
            }
        }
    }
    async fn reopen(&self, id: &str) -> Result<()> {
        match self {
            Self::Server(server) => {
                let order = json!({"id": id});
                asked(server.call(Method::DELETE, PATH, &[], Some(order)).await?).map(drop)
            }
            Self::Folder(runtime, _) => moving::reopen(runtime.reactor(), id).await,
        }
    }
    /// Write the store into a new file.
    async fn save(&self, path: &Path) -> Result<Checked> {
        match self {
            Self::Server(server) => Ok(server.save(path).await?.0),
            Self::Folder(runtime, _) => {
                let temp = private::temporary_in(backup::parent(path))?;
                let header = Header::new(Some(runtime.key.did().into()));
                let out = Writer::new(BufWriter::new(temp.as_file()), &header)?;
                let mut export = runtime.store().begin_export().await?;
                let (mut out, _) = ph_store::archive::write(export.as_mut(), out).await?;
                out.flush()?;
                drop((out, export));
                let checked = transfer::check(temp.path()).await?;
                temp.as_file().sync_all()?;
                temp.persist_noclobber(path)?;
                Ok(checked)
            }
        }
    }
    async fn end(self) -> Result<()> {
        match self {
            Self::Server(_) => Ok(()),
            Self::Folder(runtime, _) => runtime.close().await,
        }
    }
}

/// The new server.
enum Target {
    Server(Remote),
    Folder(Box<Config>),
}
enum State {
    /// It answers for itself, with a store or with an empty one.
    Open(Box<Side>),
    /// It does nothing but wait for the rest of an archive.
    Waits,
}
impl Target {
    async fn state(&self) -> Result<State> {
        match self {
            Self::Server(server) => match server.call(Method::GET, PATH, &[], None).await? {
                Ok(side) => Ok(State::Open(Box::new(serde_json::from_value(side)?))),
                Err(refused) if refused.code == "RESTORE_NOT_COMPLETE" => Ok(State::Waits),
                Err(refused) => bail!("the new server: {}", refused.text),
            },
            Self::Folder(config) => {
                // Its settings and its key, without a change of its folder.
                let trial = Builder::new(config.node.clone())
                    .store(Arc::new(MemoryStore::default()))
                    .trial()
                    .open()
                    .await?;
                let side = moving::side(&trial, config).await;
                trial.close().await?;
                let mut side = side?;
                let store = config.node.database().await?;
                side.arrived = Moved::arrived(store.as_ref()).await?;
                side.head = match store.begin_import().await {
                    Ok(_) => 0,
                    // It can have records without an operation.
                    Err(error) if error.is_conflict() => store.head().await?.max(1),
                    Err(error) => return Err(error.into()),
                };
                store.close().await?;
                Ok(State::Open(Box::new(side)))
            }
        }
    }
    async fn heads(&self) -> Result<Heads> {
        match self {
            Self::Server(server) => heads(server).await,
            Self::Folder(config) => {
                let store = config.node.database().await?;
                let heads = all_heads(store.as_ref()).await;
                store.close().await?;
                heads
            }
        }
    }
    /// Fill the new store. Nobody can use it before it is complete.
    async fn fill(&self, work: &Work, saved: &Saved) -> Result<()> {
        match self {
            Self::Server(server) => {
                let id = Some(&*work.plan.id);
                server.fill(id, &work.archive(), saved.head).await?;
                server.wait().await
            }
            Self::Folder(config) => {
                // With the files of the attachments beside the archive, it takes
                // these too.
                let files = work.folder.join(backup::FILES).is_dir();
                let path = match files {
                    true => work.folder.clone(),
                    false => work.archive(),
                };
                let restore = backup::restore(config.node.clone(), &config.attachments, &path);
                restore.await?;
                note_arrival(config, &work.plan.id).await
            }
        }
    }
}

/// Note in the store of a folder which move filled it.
async fn note_arrival(config: &Config, id: &str) -> Result<()> {
    let store = config.node.database().await?;
    let noted = store.commit(Commit::default().arrive(id).clone()).await;
    store.close().await?;
    Ok(noted.map(drop)?)
}
fn asked(answer: Result<Value, transfer::Refused>) -> Result<Value> {
    answer.map_err(|refused| anyhow::anyhow!("the old server: {}", refused.text))
}
async fn heads(server: &Remote) -> Result<Heads> {
    #[derive(Deserialize)]
    struct Page {
        heads: Heads,
        more: bool,
    }
    let mut heads = Heads::default();
    loop {
        let before = serde_json::to_string(&heads)?;
        let query = [("heads", &*before)];
        let answer = server.call(Method::GET, PATH, &query, None).await?;
        let answer = answer.map_err(|refused| anyhow::anyhow!(refused.text))?;
        let page: Page = serde_json::from_value(answer)?;
        heads = page.heads;
        if !page.more {
            return Ok(heads);
        }
    }
}
async fn all_heads(store: &dyn Store) -> Result<Heads> {
    let mut heads = Heads::default();
    while heads.page(store).await? {}
    Ok(heads)
}

/// What the operator has to know before a move.
#[derive(Default)]
struct Report {
    /// The move cannot work.
    stops: Vec<String>,
    /// It works, and the server is another one afterwards.
    differences: Vec<String>,
    notes: Vec<String>,
}
fn compare(from: &Side, to: &Side) -> Report {
    let mut report = Report::default();
    let Report {
        stops,
        differences,
        notes,
    } = &mut report;
    if from.version != to.version {
        notes.push(format!(
            "The old server has version {}, and the new one has {}.",
            from.version, to.version
        ));
    }
    if from.layout > to.layout {
        stops.push(format!(
            "The new server is too old for this store. Install version {} there.",
            from.version
        ));
    }
    for (name, side) in [("old", from), ("new", to)] {
        if side.changes_key {
            stops.push(format!(
                "The {name} server replaces a key at this moment. End that first."
            ));
        }
    }
    if to.head > 0 || to.moved.is_some() || to.arrived.is_some() {
        stops.push(
            "The new server has data already. Take an empty one, and set `node.drives` there only after the move. In a Worker, another PH_SWITCHBOARD_NAME gives an empty one."
                .into(),
        );
    }
    let none = Default::default();
    for (kind, versions) in from.used.iter().flatten() {
        let there = to.models.get(kind).unwrap_or(&none);
        let missing: Vec<_> = versions.difference(there).map(u32::to_string).collect();
        if !missing.is_empty() {
            stops.push(format!(
                "The new server does not have version {} of the model {kind}. A package must come with the deployment or the settings of the new server, because an installed one makes it a server with data.",
                missing.join(" and ")
            ));
        }
    }
    let free = to
        .limit
        .map(|limit| limit.saturating_sub(to.size.unwrap_or(0)));
    match (from.size, free) {
        (Some(size), Some(free)) if size > free => stops.push(format!(
            "The store has {size} bytes, and the new server has room for {free}."
        )),
        (None, Some(free)) => notes.push(format!(
            "The old server does not tell the size of its store. The new one has room for {free} bytes."
        )),
        _ => {}
    }
    if from.identity != to.identity {
        differences.push(format!(
            "The old server signs with {}, and the new one with {}. Without the same key, the new one is another server for its peers, and it gets no account from the old one.",
            from.identity, to.identity
        ));
    }
    if let Some(secrets) = &from.secrets {
        match &to.secrets {
            Some(other) if other != secrets => differences.push(
                "The new server has another PH_WORKFLOWS_SECRETS_MASTER_KEY, so it could not read the secrets of the store.".into(),
            ),
            Some(_) => {}
            None => notes.push(
                "The store has encrypted secrets. The new server needs the same PH_WORKFLOWS_SECRETS_MASTER_KEY.".into(),
            ),
        }
    }
    for (name, value) in &from.settings {
        let other = to.settings.get(name).unwrap_or(&Value::Null);
        if name == "node.drives" {
            if value.as_array().is_some_and(|all| !all.is_empty()) && value != other {
                notes.push(format!(
                    "Set `node.drives` of the new server after the move. The old one has {value}."
                ));
            }
        } else if value != other {
            differences.push(format!(
                "`{name}` is {value} in the old server and {other} in the new one."
            ));
        }
    }
    let missing: Vec<_> = from.packages.difference(&to.packages).cloned().collect();
    if !missing.is_empty() {
        notes.push(format!(
            "The new server does not have the packages {}. An uploaded one needs its files in the bucket, or install it again.",
            missing.join(", ")
        ));
    }
    if !from.packages.is_empty() {
        notes.push(format!(
            "The tables of these packages do not move, and their processors start again from the first operation: {}.",
            from.packages.iter().cloned().collect::<Vec<_>>().join(", ")
        ));
    }
    report
}
impl Report {
    fn print(&self) {
        let all = [
            ("stop", &self.stops),
            ("different", &self.differences),
            ("note", &self.notes),
        ];
        for (kind, lines) in all {
            for line in lines {
                eprintln!("{kind}: {line}");
            }
        }
    }
}

/// The new server for the mark of the old one. A path of this computer is
/// nothing for that.
fn named(to: &str) -> &str {
    match is_url(to) {
        true => to,
        false => moving::FOLDER,
    }
}
fn is_url(place: &str) -> bool {
    place.starts_with("http://") || place.starts_with("https://")
}
/// The settings for the server with this data folder.
fn settings(options: &Options, folder: &Path) -> Result<Box<Config>> {
    let mut config = options.config()?;
    config.node.data_dir = folder.into();
    ensure!(!config.node.memory, "a store in memory cannot move");
    Ok(Box::new(config))
}

impl Move {
    pub async fn run(&self, options: &Options) -> Result<Value> {
        ensure!(
            is_url(&self.from) || is_url(&self.to),
            "between two folders on this computer, use `ph-rs backup` and `ph-rs restore`"
        );
        let remote = |url: &str, token: &Option<String>, option| {
            Remote::new(Server::with_token(url, token.as_deref(), option)?)
        };
        let (target, to) = if is_url(&self.to) {
            let server = remote(&self.to, &self.to_token_env, "--to-token-env")?;
            let name = server.server.name().to_owned();
            (Target::Server(server), name)
        } else {
            let folder = std::path::absolute(&self.to)?;
            let name = folder.display().to_string();
            (Target::Folder(settings(options, &folder)?), name)
        };
        let address = match &self.address {
            Some(address) => address.clone(),
            None if is_url(&to) => to.clone(),
            None => bail!(
                "name the address that the new server will have with `--address`, so that the old one can tell its clients"
            ),
        };
        ensure!(
            is_address(&address),
            "`--address` is no address of a server"
        );
        let (source, from) = if is_url(&self.from) {
            let server = remote(&self.from, &self.from_token_env, "--from-token-env")?;
            let name = server.server.name().to_owned();
            (Source::Server(server), name)
        } else {
            let folder = dunce::canonicalize(&self.from)
                .with_context(|| format!("could not find the folder {}", self.from))?;
            let config = settings(options, &folder)?;
            // A wrong folder must not get a store.
            ensure!(
                config.node.sqlite_file().is_none_or(|file| file.is_file()),
                "{} has no store of a server",
                folder.display()
            );
            let runtime = Runtime::open(config.node.clone()).await.context(
                "the old server is a folder, so it must not run. For one that runs, name its address",
            )?;
            (
                Source::Folder(Box::new(runtime), config),
                folder.display().to_string(),
            )
        };
        ensure!(from != to, "`--from` and `--to` are the same server");
        let result = match self.give_up {
            true => self.open_again(&source, &target, &from, &to, address).await,
            false => self.move_to(&source, &target, &from, &to, address).await,
        };
        let ended = source.end().await;
        let result = result?;
        ended?;
        Ok(result)
    }

    /// Ask before a step that is hard to undo.
    fn agreed(&self, question: &str) -> Result<()> {
        if self.yes {
            return Ok(());
        }
        match confirm(question)? {
            Some(true) => Ok(()),
            Some(false) => bail!("nothing more was done. Run the command again to go on"),
            None => bail!("nobody can answer here. Add `--yes` if you agree"),
        }
    }

    async fn move_to(
        &self,
        source: &Source,
        target: &Target,
        from: &str,
        to: &str,
        address: String,
    ) -> Result<Value> {
        if self.check {
            let old = source.side().await?;
            let State::Open(new) = &target.state().await? else {
                bail!("the new server waits for the archive of a move already");
            };
            let report = compare(&old, new);
            report.print();
            return Ok(json!({
                "possible": report.stops.is_empty(),
                "stops": report.stops,
                "differences": report.differences,
                "notes": report.notes,
            }));
        }
        // Another run in this folder could change what both servers say.
        let mut work = Work::open(&self.work, from, to, address.clone())?;
        let old = source.side().await?;
        let state = target.state().await?;
        let closed = self.is_closed(&mut work, &old, &state)?;
        if self.address.is_some() && address != work.plan.address {
            ensure!(
                !closed,
                "the old server names {} to its clients already. Go on with that `--address`, or give the move up first",
                work.plan.address
            );
            work.plan.address = address;
        }
        if !closed {
            self.prepare(&mut work, source, target, &old, state).await?;
        }
        let now = source.side().await?;
        ensure!(
            now.moved
                .as_ref()
                .is_some_and(|mark| mark.id == work.plan.id),
            "the old server is open again. Run the command again"
        );
        let saved = match work.saved(now.head).await {
            Some(saved) => saved,
            None => {
                let path = work.archive();
                if path.exists() {
                    // This command wrote it, and it has not the closed store.
                    fs::remove_file(&path)?;
                }
                eprintln!("Copying the store of the old server");
                let saved = Saved::of(source.save(&path).await?);
                work.plan.archive = Some(saved.clone());
                // A target that has a part of it stays in its later step.
                let step = work.plan.step.max(Step::Saved);
                work.note(step)?;
                saved
            }
        };
        let heads = source.heads().await?;
        ensure!(
            saved.head == now.head && saved.heads == heads,
            "the archive is not equal to the old store: it has {} documents and the head {}, and the store has {} and {}. The new server got nothing. Delete {} and run the command again",
            saved.heads.count,
            saved.head,
            heads.count,
            now.head,
            work.archive().display()
        );
        self.send(&mut work, source, target, &saved).await?;
        work.note(Step::Done)?;
        Ok(self.finished(&work, &old, &saved, target))
    }

    /// Whether the old store is closed for this move. The servers decide, and
    /// not the steps on the disk.
    fn is_closed(&self, work: &mut Work, old: &Side, state: &State) -> Result<bool> {
        let plan = &mut work.plan;
        match &old.moved {
            Some(mark) if mark.id == plan.id => Ok(true),
            Some(mark) => bail!(
                "the old server moves to {} with another command. Go on in the folder of that one, or add `--give-up` to end it",
                mark.to
            ),
            None => {
                if plan.step >= Step::Sending
                    && let State::Open(new) = state
                {
                    ensure!(
                        new.arrived.as_ref() != Some(&plan.id),
                        "BOTH servers take changes: the new one has the store, and somebody opened the old one again. Stop one of them now, and compare their documents"
                    );
                }
                // Somebody opened it again, so it can have more changes. The new
                // server refuses the earlier move for good.
                if plan.step >= Step::Closing {
                    plan.id = uuid::Uuid::new_v4().to_string();
                    plan.archive = None;
                }
                Ok(false)
            }
        }
    }

    /// Everything until the old server is closed.
    async fn prepare(
        &self,
        work: &mut Work,
        source: &Source,
        target: &Target,
        old: &Side,
        state: State,
    ) -> Result<()> {
        let new = match (state, work.plan.target.take()) {
            (State::Open(new), _) => *new,
            (State::Waits, Some(before)) => before,
            (State::Waits, None) => bail!(
                "the new server waits for an archive that is not of this move. Go on in the folder of that move, or take another new server. A server that waits never becomes a normal empty one"
            ),
        };
        let report = compare(old, &new);
        report.print();
        ensure!(
            report.stops.is_empty(),
            "the move cannot work. Both servers are as before"
        );
        if !report.differences.is_empty() && !self.accept_differences {
            ensure!(
                !self.yes,
                "the new server differs. Correct it, or add `--accept-differences`. Both servers are as before"
            );
            self.agreed("Move with these differences?")?;
        }
        self.agreed(&format!(
            "The new server {} gets nothing but this store from now on. Go on?",
            work.plan.to
        ))?;
        work.plan.target = Some(new);
        if let Target::Server(server) = target {
            // The new server knows better than the old one whether it is empty,
            // so ask it while the old one still works.
            work.note(Step::Begun)?;
            let at = server.reserve(&work.plan.id).await?;
            work.plan.files = at.files.or(work.plan.files.take());
        }
        work.note(Step::Reserved)?;
        eprintln!(
            "The files of the attachments do not move by themselves. Copy them now from {} to {}. Copy the new ones once more after the end",
            place(source, old),
            work.files(target)
        );
        self.agreed("The old server takes no more changes from now on. Close it?")?;
        work.note(Step::Closing)?;
        source.close(&work.plan).await
    }

    async fn send(
        &self,
        work: &mut Work,
        source: &Source,
        target: &Target,
        saved: &Saved,
    ) -> Result<()> {
        if !self.is_complete(work, target, saved).await? {
            ensure!(
                work.plan.step != Step::Done,
                "this move is done already, and {} does not have the store any more. A second copy would be a second server. If nobody can use the first one again, let the old server work with `--give-up --target-is-gone`",
                work.plan.to
            );
            if let Target::Server(server) = target {
                // Somebody can have given the move up in another folder. The new
                // server then refuses this, or the old one is open below.
                server.reserve(&work.plan.id).await.context(
                    "the new server does not take this move. If somebody began to give it up, end that with `--give-up`, and begin a new move",
                )?;
            }
            let mark = source.side().await?.moved;
            ensure!(
                mark.is_some_and(|mark| mark.id == work.plan.id),
                "the old server is open again. Run the command again"
            );
            work.note(Step::Sending)?;
            target.fill(work, saved).await?;
        }
        // It works already, so it can have more than the archive.
        let State::Open(before) = target.state().await? else {
            bail!("the new server does not have the whole store yet. Run the command again");
        };
        let heads = target.heads().await?;
        let State::Open(after) = target.state().await? else {
            bail!("the new server ended. Look into its log, and run the command again");
        };
        let equal = match after.head == saved.head {
            true => heads == saved.heads,
            false => before.head >= saved.head && heads.count >= saved.heads.count,
        };
        ensure!(
            equal,
            "the new server differs from the archive: it has {} documents and the head {}, and the archive has {} and {}. Stop it. `--give-up --target-is-gone` lets the old server work again",
            heads.count,
            after.head,
            saved.heads.count,
            saved.head
        );
        Ok(())
    }

    /// Whether the new server has the store, also if this command never got the
    /// answer.
    async fn is_complete(&self, work: &Work, target: &Target, saved: &Saved) -> Result<bool> {
        let State::Open(side) = target.state().await? else {
            return Ok(false);
        };
        if side.arrived.as_ref() == Some(&work.plan.id) {
            return Ok(true);
        }
        // An earlier version of the server did not note the move.
        if work.plan.step == Step::Done && side.arrived.is_none() && side.head >= saved.head {
            return Ok(side.head > 0);
        }
        // The command ended before it could note that in a folder.
        if let Target::Folder(config) = target
            && work.plan.step == Step::Sending
            && side.arrived.is_none()
            && side.head > 0
            && target.heads().await? == saved.heads
        {
            note_arrival(config, &work.plan.id).await?;
            return Ok(true);
        }
        Ok(false)
    }

    fn finished(&self, work: &Work, old: &Side, saved: &Saved, target: &Target) -> Value {
        let plan = &work.plan;
        let mut next = vec![
            format!(
                "Let the domain of the old server lead to {}. A peer never follows an address that a server names, so one with the old address waits until then.",
                plan.address
            ),
            "Stop the old server, and keep its data until you are sure. Nobody may use its key for another server.".to_owned(),
        ];
        if let Target::Folder(_) = target {
            next.insert(
                0,
                format!("Start the server with the data folder {}.", plan.to),
            );
        }
        if saved.attachments > 0 {
            next.push(format!(
                "Copy the files of the attachments that are not in {} yet. The store has {} attachments.",
                work.files(target),
                saved.attachments
            ));
        }
        if saved.packages > 0 {
            next.push(format!(
                "Copy the files of the {} uploaded packages, or install them again.",
                saved.packages
            ));
        }
        if let Some(drives) = old.settings.get("node.drives")
            && drives.as_array().is_some_and(|all| !all.is_empty())
        {
            next.push(format!("Set `node.drives` in the new server: {drives}."));
        }
        json!({
            "from": plan.from,
            "to": plan.to,
            "documents": saved.heads.count,
            "operations": saved.operations,
            "head": saved.head,
            "attachments": saved.attachments,
            "archive": work.archive(),
            "next": next,
        })
    }

    async fn open_again(
        &self,
        source: &Source,
        target: &Target,
        from: &str,
        to: &str,
        address: String,
    ) -> Result<Value> {
        let mut work = Work::open(&self.work, from, to, address)?;
        let old = source.side().await?;
        let Some(mark) = old.moved else {
            bail!("the old server takes changes, so there is no move to give up");
        };
        ensure!(
            self.target_is_gone || mark.target.as_deref().is_none_or(|own| own == named(to)),
            "the move goes to {}, and not to {to}. Name that one with `--to`",
            match mark.target.as_deref().unwrap_or_default() {
                moving::FOLDER => "a folder",
                address => address,
            }
        );
        self.agreed(&format!(
            "The old server takes changes again, and {} never gets its store with this move. Go on?",
            work.plan.to
        ))?;
        // Without the steps of this move, nobody knows how far it was.
        let begun = work.plan.id != mark.id || work.plan.step >= Step::Sending;
        const ONE: &str = "only one server may take changes";
        match target {
            _ if self.target_is_gone => {}
            // From now on it refuses this move, whoever sends the archive.
            Target::Server(server) => server.cancel(&mark.id).await.with_context(|| {
                format!("{ONE}, and the new one can have the store. If it has, move it back with a new move. If nobody can use it again, add `--target-is-gone`")
            })?,
            // An empty folder is no proof: it can be on another computer now.
            Target::Folder(_) => ensure!(
                !begun,
                "{ONE}, and the store can be in the new folder or in a copy of it. If nobody can use it again, add `--target-is-gone`"
            ),
        }
        if self.target_is_gone {
            work.plan.target = None;
            work.plan.files = None;
        }
        source.reopen(&mark.id).await?;
        work.note(Step::GivenUp)?;
        Ok(json!({"from": from, "movesTo": null}))
    }
}
impl Work {
    fn files(&self, target: &Target) -> String {
        match target {
            Target::Folder(_) => format!(
                "the folder {} before the end of this command",
                self.folder.join(backup::FILES).display()
            ),
            Target::Server(_) => match &self.plan.files {
                Some(files) => format!("`{files}` in the bucket of the new server"),
                None => "the bucket of the new server".into(),
            },
        }
    }
}
fn place(source: &Source, side: &Side) -> String {
    match (source, &side.files) {
        (_, Some(files)) => format!("`{files}` in the bucket of the old server"),
        (Source::Folder(runtime, config), _) if config.attachments.bucket.is_none() => {
            let own = config.attachments.directory.clone();
            let files = own.unwrap_or_else(|| runtime.config.data_dir.join(backup::FILES));
            files.display().to_string()
        }
        _ => "the folder or the bucket for the attachments of the old server".into(),
    }
}
