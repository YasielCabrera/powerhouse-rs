//! The default database of a package. One Node process per package owns the
//! storage, because a PGlite directory allows one process and a package has
//! several. Package code gets a local socket and never the address or the
//! password of a server.
use crate::{Result, Value, json};
use anyhow::{Context, ensure};
use ph_model_js::NodeOptions;
use std::{
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::Mutex,
};

const CLOSE_TIME: Duration = Duration::from_secs(10);
/// A process that ended can start again at once.
const UNUSED: Duration = Duration::from_secs(5);
const CONNECTION: [&str; 6] = [
    "PGHOST",
    "PGPORT",
    "PGUSER",
    "PGPASSWORD",
    "PGDATABASE",
    "PGSSLMODE",
];

/// Where the tables of a package are.
#[derive(Clone, Eq, PartialEq)]
pub enum Storage {
    /// They end with the server.
    Memory,
    /// A PGlite directory of this package.
    Directory(PathBuf),
    /// One schema of a PostgreSQL database. The variable names the URL in the
    /// log, which must not show it.
    Postgres {
        variable: String,
        url: String,
        schema: String,
    },
}

/// Whose npm modules open the storage.
#[derive(Clone)]
pub enum Modules {
    Package(Arc<ph_packages::VerifiedPackage>),
    /// For tests.
    Directory(PathBuf),
}

pub struct Database {
    package: String,
    storage: Storage,
    options: NodeOptions,
    /// An update of the package changes it.
    modules: StdMutex<Modules>,
    state: Mutex<State>,
    /// The processes of the package that have its address.
    users: AtomicUsize,
}
/// A process of the package that can query the database. Without any, the
/// process of the database ends, too.
pub(crate) struct Use(Arc<Database>);
impl Use {
    pub fn new(database: &Arc<Database>) -> Self {
        database.users.fetch_add(1, Ordering::Relaxed);
        Self(database.clone())
    }
}
impl Drop for Use {
    fn drop(&mut self) {
        let database = &self.0;
        let last = database.users.fetch_sub(1, Ordering::Relaxed) == 1;
        // The tables in memory would be lost.
        if !last || database.options.idle.is_none() || database.storage == Storage::Memory {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let database = Arc::downgrade(database);
            runtime.spawn(async move {
                tokio::time::sleep(UNUSED).await;
                if let Some(database) = database.upgrade() {
                    database.rest().await;
                }
            });
        }
    }
}
enum State {
    Idle,
    Running(Box<Process>),
    Closed,
}
struct Process {
    child: Child,
    /// The process stops when this closes, also when the server crashed.
    input: ChildStdin,
    address: Value,
    _folder: Option<tempfile::TempDir>,
}

impl Database {
    pub fn new(
        package: &str,
        modules: Modules,
        storage: Storage,
        options: NodeOptions,
    ) -> Arc<Self> {
        Arc::new(Self {
            package: package.to_owned(),
            storage,
            options,
            modules: StdMutex::new(modules),
            state: Mutex::new(State::Idle),
            users: AtomicUsize::new(0),
        })
    }
    pub fn update(&self, modules: Modules) {
        *self.modules.lock().unwrap_or_else(|e| e.into_inner()) = modules;
    }
    /// PGlite has one, and PostgreSQL one for each connection.
    pub(crate) fn has_one_session(&self) -> bool {
        !matches!(self.storage, Storage::Postgres { .. })
    }
    /// What package code learns before its first query.
    pub(crate) fn description(&self) -> Value {
        match &self.storage {
            Storage::Postgres { schema, .. } => json!({ "schema": schema }),
            Storage::Memory | Storage::Directory(_) => json!({}),
        }
    }
    /// The socket for package code. This starts the process if it does not run.
    pub(crate) async fn address(&self) -> Result<Value> {
        let mut state = self.state.lock().await;
        match &mut *state {
            State::Closed => anyhow::bail!("the server stops"),
            State::Running(process) => {
                if process.child.try_wait()?.is_none() {
                    return Ok(process.address.clone());
                }
                if let Some(crashed) = &self.options.crashed {
                    crashed.report(&self.package, "database");
                }
            }
            State::Idle => {}
        }
        *state = State::Idle;
        // This includes the time to wait for the lock of another server.
        let limit = self.options.startup_timeout;
        let started = tokio::time::timeout(limit, self.start()).await;
        let process = match started.context("no answer in time").and_then(|r| r) {
            Ok(process) => process,
            Err(error) => {
                let package = &*self.package;
                tracing::error!(target: ph_model_js::LOG_TARGET, package, extension = "database",
                    "the database of the package did not start: {error:#}");
                anyhow::bail!(
                    "The database of the package did not start. The log of the server has the reason"
                );
            }
        };
        let address = process.address.clone();
        *state = State::Running(Box::new(process));
        Ok(address)
    }
    async fn start(&self) -> Result<Process> {
        let (folder, path) = socket()?;
        let token = uuid::Uuid::new_v4().to_string();
        let mut config = json!({"path":path,"token":token,"name":self.package});
        let mut options = self.options.clone();
        options.environment.clear();
        let mut connection = vec![];
        match &self.storage {
            Storage::Memory => {}
            Storage::Directory(directory) => config["directory"] = json!(directory),
            Storage::Postgres {
                variable,
                url,
                schema,
            } => {
                config["url"] = json!(url);
                config["schema"] = json!(schema);
                // The log then has the name instead of the value.
                options.environment.insert(variable.into(), url.into());
                // The Reactor also reads these for a part that the URL omits.
                for name in CONNECTION {
                    if let Some(value) = std::env::var_os(name) {
                        connection.push((name, value));
                    }
                }
                let password = connection.iter().find(|(name, _)| *name == "PGPASSWORD");
                if let Some((name, value)) = password {
                    options.environment.insert(name.into(), value.clone());
                }
            }
        }
        let source = concat!(
            include_str!("../../ph-model-js/lines.mjs"),
            "\n",
            include_str!("../database-errors.mjs"),
            "\n",
            include_str!("../database.mjs")
        );
        let modules = {
            let modules = self.modules.lock();
            modules.unwrap_or_else(|e| e.into_inner()).clone()
        };
        let directory = match &modules {
            Modules::Directory(directory) => directory,
            Modules::Package(package) => {
                crate::node::check(package).await?;
                package.directory()
            }
        };
        let mut child = Command::from(ph_model_js::node_command(options.node.as_ref()))
            .current_dir(dunce::simplified(directory))
            .env_clear()
            .envs(ph_model_js::inherited_environment())
            .envs(connection)
            .args([
                "--input-type=module",
                "--experimental-import-meta-resolve",
                "--disable-warning=ExperimentalWarning",
            ])
            .arg(format!("--max-old-space-size={}", options.heap_mb))
            .arg("--eval")
            .arg(ph_model_js::NODE_BOOTSTRAP)
            .arg(source.len().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(options.stderr())
            .spawn()
            .context("could not start Node")?;
        if let Some(stderr) = child.stderr.take() {
            let log = options.forwarder(&self.package, "database");
            tokio::spawn(crate::node::forward(stderr, log));
        }
        let mut input = child.stdin.take().context("database input")?;
        input.write_all(source.as_bytes()).await?;
        input.write_all(format!("{config}\n").as_bytes()).await?;
        input.flush().await?;
        let output = child.stdout.take().context("database output")?;
        let ready = BufReader::new(output).lines().next_line().await?;
        ensure!(ready.as_deref() == Some("ready"), "its process ended");
        Ok(Process {
            child,
            input,
            address: json!({"path":path,"token":token}),
            _folder: folder,
        })
    }
    /// Stop after the processes of the package. It writes its files first.
    pub async fn close(&self) -> Result<()> {
        self.close_within(CLOSE_TIME).await
    }
    /// As [`Database::close`], but its process is killed after this time. A
    /// process that goes on would keep the files from the next server.
    pub async fn close_within(&self, limit: Duration) -> Result<()> {
        let state = std::mem::replace(&mut *self.state.lock().await, State::Closed);
        let State::Running(process) = state else {
            return Ok(());
        };
        process.close(&self.package, limit.min(CLOSE_TIME)).await
    }
    /// End the process until the next query, if nobody can send one.
    async fn rest(&self) {
        let mut state = self.state.lock().await;
        if self.users.load(Ordering::Relaxed) > 0 || !matches!(*state, State::Running(_)) {
            return;
        }
        let State::Running(process) = std::mem::replace(&mut *state, State::Idle) else {
            return;
        };
        if let Err(error) = process.close(&self.package, CLOSE_TIME).await {
            tracing::warn!(target: ph_model_js::LOG_TARGET, package = self.package,
                extension = "database", "{error:#}");
        }
    }
}
impl Process {
    async fn close(self, package: &str, limit: Duration) -> Result<()> {
        let Self {
            mut child, input, ..
        } = self;
        drop(input);
        if tokio::time::timeout(limit, child.wait()).await.is_err() {
            child.kill().await?;
            anyhow::bail!("the database of {package} did not close in time");
        }
        Ok(())
    }
}

/// An address that only this user can open.
fn socket() -> Result<(Option<tempfile::TempDir>, PathBuf)> {
    if cfg!(windows) {
        let name = format!(r"\\.\pipe\ph-{}", uuid::Uuid::new_v4());
        return Ok((None, name.into()));
    }
    let folder = tempfile::Builder::new().prefix("ph-").tempdir()?;
    let path = folder.path().join("db");
    // The system limits the path of a socket to about 100 bytes.
    if path.as_os_str().len() < 100 {
        return Ok((Some(folder), path));
    }
    let folder = tempfile::Builder::new().prefix("ph-").tempdir_in("/tmp")?;
    let path = folder.path().join("db");
    Ok((Some(folder), path))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(directory: &std::path::Path) -> Arc<Database> {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let modules = Modules::Directory(root);
        let storage = Storage::Directory(directory.join("tables"));
        Database::new("@team/probe", modules, storage, NodeOptions::default())
    }

    #[tokio::test]
    async fn a_directory_has_one_process_at_a_time() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let first = open(folder.path());
        let address = first.address().await?;
        assert_eq!(first.address().await?, address);

        let second = open(folder.path());
        let waiting = second.clone();
        let started = tokio::spawn(async move { waiting.address().await });
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(!started.is_finished(), "two processes opened the directory");
        first.close().await?;
        assert!(first.address().await.is_err());
        assert_ne!(started.await??, address);
        second.close().await
    }

    #[tokio::test]
    async fn a_start_without_its_host_leaves_no_process() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let first = open(folder.path());
        first.address().await?;
        let abandoned = open(folder.path());
        let start = tokio::time::timeout(Duration::from_secs(1), abandoned.address());
        assert!(start.await.is_err(), "two processes opened the directory");
        for milliseconds in [50, 150, 400] {
            let other = tempfile::tempdir()?;
            let abandoned = open(other.path());
            let time = Duration::from_millis(milliseconds);
            let _ = tokio::time::timeout(time, abandoned.address()).await;
            drop(abandoned);
            open(other.path()).address().await?;
        }
        first.close().await?;
        // A process that waited must not have taken the directory now.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let next = open(folder.path());
        next.address().await?;
        next.close().await
    }

    /// This character ends a line for `node:readline`.
    #[tokio::test]
    async fn a_directory_can_have_a_line_separator_in_its_name() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let database = open(&folder.path().join("one\u{2028}two"));
        database.address().await?;
        database.close().await
    }

    #[tokio::test]
    async fn a_dead_process_starts_again() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let database = open(folder.path());
        let address = database.address().await?;
        if let State::Running(process) = &mut *database.state.lock().await {
            process.child.kill().await?;
        }
        assert_ne!(database.address().await?, address);
        database.close().await
    }

    #[tokio::test]
    async fn a_process_ends_after_its_last_user_and_keeps_the_tables() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let open = |storage| {
            let options = NodeOptions {
                idle: Some(Duration::from_secs(1)),
                ..Default::default()
            };
            let modules = Modules::Directory(root.clone());
            Database::new("@team/probe", modules, storage, options)
        };
        let stored = open(Storage::Directory(folder.path().join("tables")));
        let lost = open(Storage::Memory);
        let (first, second) = (Use::new(&stored), Use::new(&stored));
        let other = Use::new(&lost);
        let (address, memory) = (stored.address().await?, lost.address().await?);
        drop((first, other));
        tokio::time::sleep(UNUSED + Duration::from_secs(1)).await;
        assert_eq!(stored.address().await?, address, "it still has a user");
        assert_eq!(lost.address().await?, memory, "its tables were lost");
        drop(second);
        let ended = async {
            while !matches!(*stored.state.lock().await, State::Idle) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(UNUSED * 6, ended).await?;
        assert_ne!(stored.address().await?, address);
        stored.close().await?;
        lost.close().await
    }
}
