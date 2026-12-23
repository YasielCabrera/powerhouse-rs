//! `ph-rs dev --watch`: serve a package from its source, and replace it when
//! somebody saves a file. A build that fails leaves the previous one running.
use crate::assemble;
use anyhow::{Context, Result, ensure};
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use ph_packages::VerifiedPackage;
use ph_sdk::CancellationToken;
use ph_switchboard::{
    Builder, Config, PACKAGES_FOLDER, Switchboard,
    runtime::{Development, PackageInUse},
    starts_live,
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::{sync::mpsc, time::timeout};

/// An editor and a formatter save several files, one after the other.
const QUIET: Duration = Duration::from_millis(150);
/// Do not wait longer for a program that never stops writing.
const PATIENCE: Duration = Duration::from_secs(2);

struct Build {
    package: Arc<VerifiedPackage>,
    folder: PathBuf,
}
impl Build {
    fn manifest(&self) -> PathBuf {
        self.folder.join("powerhouse.json")
    }
    /// The server loads this build when it starts.
    fn select(&self, from: &Config) -> Config {
        let mut config = from.clone();
        if starts_live(&self.package) {
            config.node.development = Some(Development {
                name: self.package.name.clone(),
                manifest: self.manifest(),
            });
        } else {
            config.node.packages.push(self.manifest());
        }
        config
    }
}

/// The source of a package, and the builds of it.
struct Project {
    source: PathBuf,
    sdk: Option<PathBuf>,
    // In the project, because Node looks there for the modules.
    builds: TempDir,
    count: usize,
}
impl Project {
    async fn build(&mut self) -> Result<Build> {
        self.count += 1;
        let folder = self.builds.path().join(self.count.to_string());
        let options =
            assemble::Options::development(&self.source, folder.clone(), self.sdk.clone());
        // The task goes on while this one reacts to a stop.
        let mut task = tokio::task::JoinSet::new();
        task.spawn(async move { options.build().await });
        task.join_next().await.context("no build")???;
        let package = ph_packages::verify(&folder.join("powerhouse.json"))?;
        Ok(Build {
            package: Arc::new(package),
            folder,
        })
    }
}
impl Drop for Project {
    fn drop(&mut self) {
        // Windows can still have a file open. The folder is ignored next time.
        let _ = std::fs::remove_dir_all(self.builds.path());
        if let Some(folder) = self.builds.path().parent() {
            let _ = std::fs::remove_dir(folder);
        }
    }
}

/// Reports that something changed, without saying what.
pub struct Changes {
    /// A new folder in the project, which nobody watches yet, has its path.
    events: mpsc::UnboundedReceiver<Option<PathBuf>>,
    watcher: RecommendedWatcher,
    /// A change that no call of `next` returned yet.
    pending: bool,
}
impl Changes {
    pub fn of(source: &Path, ignored: Vec<PathBuf>) -> Result<Self> {
        let (send, events) = mpsc::unbounded_channel();
        let root = source.to_owned();
        let watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
            let Ok(event) = event else {
                // Something was missed, so build again.
                let _ = send.send(None);
                return;
            };
            if matches!(event.kind, EventKind::Access(_)) {
                return;
            }
            if event.need_rescan() {
                let _ = send.send(None);
            }
            for path in event.paths {
                if watched(&root, &path)
                    && !ignored.iter().any(|folder| path.starts_with(folder))
                    && !in_store(&root, &path)
                {
                    let folder = path.parent() == Some(&root) && path.is_dir();
                    let _ = send.send(folder.then_some(path));
                }
            }
        })?;
        let mut changes = Self {
            events,
            watcher,
            pending: false,
        };
        // Linux needs one watch for each folder, and node_modules has thousands.
        changes.watch(source, RecursiveMode::NonRecursive)?;
        for entry in std::fs::read_dir(source)? {
            let path = entry?.path();
            if path.is_dir() && watched(source, &path) {
                changes.watch(&path, RecursiveMode::Recursive)?;
            }
        }
        Ok(changes)
    }
    fn watch(&mut self, path: &Path, mode: RecursiveMode) -> Result<()> {
        let watched = self.watcher.watch(path, mode);
        watched.with_context(|| format!("watch {}", path.display()))
    }
    /// Wait for a change, and then until nobody writes any more. A caller that
    /// drops this call gets the change from the next one.
    pub async fn next(&mut self) -> Result<()> {
        let mut event = match self.pending {
            true => Some(None),
            false => Some(self.events.recv().await.context("the watcher stopped")?),
        };
        self.pending = true;
        let started = Instant::now();
        while let Some(change) = event {
            if let Some(folder) = change {
                // It can be gone again. Then its files do not matter.
                let _ = self.watch(&folder, RecursiveMode::Recursive);
            }
            event = if started.elapsed() < PATIENCE {
                timeout(QUIET, self.events.recv()).await.unwrap_or_default()
            } else {
                self.events.try_recv().ok()
            };
        }
        self.pending = false;
        Ok(())
    }
}

/// Whether a folder has the documents of a server or an app.
pub fn is_store(folder: &Path) -> bool {
    folder.join("reactor.sqlite3").exists()
}
fn in_store(root: &Path, path: &Path) -> bool {
    let folders = path.ancestors().skip(1);
    let mut folders = folders.take_while(|folder| *folder != root);
    folders.any(is_store)
}

/// Not a dependency, a build or a file of the server.
fn watched(root: &Path, path: &Path) -> bool {
    let Ok(path) = path.strip_prefix(root) else {
        return false;
    };
    !path.components().any(|part| {
        let name = part.as_os_str().to_string_lossy();
        name.starts_with('.') || ["node_modules", "target", PACKAGES_FOLDER].contains(&&*name)
    })
}

pub struct Watch {
    project: Project,
    current: Build,
    changes: Changes,
    /// The settings of the server without the package.
    config: Config,
}
impl Watch {
    /// Build the package for the first time. Code that nobody reviewed must
    /// not be served to a network.
    pub async fn open(source: &Path, sdk: Option<PathBuf>, config: &Config) -> Result<Self> {
        ensure!(
            config.server.host.is_loopback(),
            "--watch works only on this computer, but server.host is {}. Use 127.0.0.1 or ::1",
            config.server.host
        );
        let source = dunce::canonicalize(source)
            .with_context(|| format!("open the project {}", source.display()))?;
        ensure!(source.is_dir(), "--watch expects the folder of a package");
        let folder = source.join(".ph");
        std::fs::create_dir_all(&folder)?;
        let mut project = Project {
            builds: tempfile::Builder::new()
                .prefix("reload-")
                .tempdir_in(folder)?,
            source,
            sdk,
            count: 0,
        };
        // Start first, so that a file saved during the build is not missed.
        let data = std::path::absolute(&config.node.data_dir)?;
        let data = dunce::canonicalize(&data).unwrap_or(data);
        let changes = Changes::of(&project.source, vec![data])?;
        let current = project.build().await?;
        let approved = config.node.catalog.iter().map(|entry| &entry.manifest);
        for manifest in config.node.packages.iter().chain(approved) {
            ensure!(
                ph_packages::verify(manifest).map_or(true, |p| p.name != current.package.name),
                "{} is also an approved package ({}). Remove it there to serve it from its source",
                current.package.name,
                manifest.display()
            );
        }
        Ok(Self {
            project,
            current,
            changes,
            config: config.clone(),
        })
    }
    pub async fn start(&self) -> Result<Switchboard> {
        let server = Builder::new(self.current.select(&self.config));
        let server = Box::pin(server.start()).await?;
        eprintln!(
            "watching {}. A change replaces {} in the running server",
            self.project.source.display(),
            self.current.package.name
        );
        Ok(server)
    }
    /// Replace the package after each change until the stop, and then stop the
    /// server. `lost` tells the caller that no server runs any more.
    pub async fn follow(
        mut self,
        mut server: Switchboard,
        stop: CancellationToken,
        lost: CancellationToken,
    ) -> Result<()> {
        // A new server keeps the address, which can come from the system.
        self.config.server.port = server.address().port();
        loop {
            let gone = server.lost();
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = gone.cancelled() => {
                    lost.cancel();
                    break;
                }
                changed = self.changes.next() => changed?,
            }
            let started = Instant::now();
            let build = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                build = self.project.build() => build,
            };
            let build = match build {
                Ok(build) => build,
                Err(error) => {
                    kept(&error);
                    continue;
                }
            };
            // A stop waits until the change is complete.
            server = match Box::pin(self.replace(server, build, started)).await {
                Ok(server) => server,
                Err(error) => {
                    lost.cancel();
                    return Err(error);
                }
            };
        }
        server.stop().await
    }
    async fn replace(
        &mut self,
        server: Switchboard,
        build: Build,
        started: Instant,
    ) -> Result<Switchboard> {
        let name = build.package.name.clone();
        let live = starts_live(&build.package)
            && starts_live(&self.current.package)
            && self.current.package.name == name;
        let reason = format!(
            "{name} has a workflow piece, a lifecycle plugin or a new name, so the server restarts"
        );
        if live {
            match server.app.develop(&build.manifest()).await {
                Ok(true) => {
                    eprintln!("reloaded {name} in {:.1?}", started.elapsed());
                    discard(&std::mem::replace(&mut self.current, build));
                }
                Ok(false) => {
                    eprintln!("the change is not in {name}");
                    discard(&build);
                }
                // The documents need the old models, or work still waits.
                Err(error) if error.is::<PackageInUse>() => {
                    let reason = format!("the server restarts for this change: {error:#}");
                    return self.restart(server, build, &reason, started).await;
                }
                Err(error) => {
                    kept(&error);
                    discard(&build);
                }
            }
            return Ok(server);
        }
        if build.package.digest()? == self.current.package.digest()? {
            eprintln!("the change is not in {name}");
            discard(&build);
            return Ok(server);
        }
        self.restart(server, build, &reason, started).await
    }
    async fn restart(
        &mut self,
        server: Switchboard,
        build: Build,
        reason: &str,
        started: Instant,
    ) -> Result<Switchboard> {
        let name = build.package.name.clone();
        let lost = match self.config.node.memory {
            true => ". The documents in memory are lost",
            false => "",
        };
        eprintln!("{reason}{lost}");
        let mut config = build.select(&self.config);
        // A server can start without a part that fails. That is a step back
        // if the previous version had all its parts.
        config.strict_extensions |= server.app.api.host.omitted.list().is_empty();
        if let Err(error) = server.stop().await {
            eprintln!("the server did not stop cleanly: {error:#}");
        }
        match Box::pin(Builder::new(config).start()).await {
            Ok(server) => {
                eprintln!("restarted with {name} in {:.1?}", started.elapsed());
                discard(&std::mem::replace(&mut self.current, build));
                Ok(server)
            }
            Err(error) => {
                eprintln!("the previous version starts again: {error:#}");
                discard(&build);
                let previous = Builder::new(self.current.select(&self.config));
                Box::pin(previous.start())
                    .await
                    .context("start the previous version again")
            }
        }
    }
}
pub fn kept(error: &anyhow::Error) {
    eprintln!("the previous version keeps running: {error:#}");
}
fn discard(build: &Build) {
    let _ = std::fs::remove_dir_all(&build.folder);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_source_counts() {
        let root = Path::new("/project");
        for (path, expected) in [
            ("/project/index.ts", true),
            ("/project/subgraphs/notes/index.ts", true),
            ("/project/node_modules/zod/index.js", false),
            ("/project/.ph/reload-1/2/server-0.mjs", false),
            ("/project/subgraphs/.index.ts.swp", false),
            ("/project/ph-packages/catalog.json", false),
            ("/other/index.ts", false),
        ] {
            assert_eq!(watched(root, Path::new(path)), expected, "{path}");
        }
    }

    #[tokio::test]
    async fn a_burst_is_one_change() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let source = dunce::canonicalize(folder.path())?;
        let mut changes = Changes::of(&source, vec![source.join("data")])?;
        std::fs::create_dir(source.join("subgraphs"))?;
        // Settings can put the documents in any folder of the project.
        let store = source.join("documents");
        std::fs::create_dir(&store)?;
        std::fs::write(store.join("reactor.sqlite3"), "x")?;
        for i in 0..20 {
            std::fs::write(source.join(format!("{i}.ts")), "x")?;
        }
        timeout(Duration::from_secs(20), changes.next()).await??;
        // The folder is new, and its files count too.
        let started = Instant::now();
        loop {
            std::fs::write(source.join("subgraphs/index.ts"), "x")?;
            if timeout(Duration::from_secs(1), changes.next())
                .await
                .is_ok()
            {
                break;
            }
            ensure!(started.elapsed() < Duration::from_secs(20), "new folder");
        }
        // Nobody writes any more, except for the server.
        while timeout(Duration::from_secs(1), changes.next())
            .await
            .is_ok()
        {
            ensure!(started.elapsed() < Duration::from_secs(40), "no end");
        }
        std::fs::create_dir(source.join("data"))?;
        std::fs::write(source.join("data/reactor.sqlite3"), "x")?;
        std::fs::write(source.join(".env"), "x")?;
        std::fs::write(store.join("reactor.sqlite3-wal"), "x")?;
        std::fs::read(source.join("1.ts"))?;
        let more = timeout(Duration::from_secs(1), changes.next()).await;
        ensure!(more.is_err(), "a build without a change");
        Ok(())
    }
}
