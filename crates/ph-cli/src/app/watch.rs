//! `ph-rs run NAME --watch`: build the app again when a file of the project
//! changes, and replace the running one. A build that fails changes nothing.
use super::{App, Guard, Launch, Project, code, stop};
use crate::watch::{Changes, kept};
use anyhow::{Context, Result};
use ph_host::runs::Lease;
use ph_switchboard::shutdown_signal;
use sha2::{Digest, Sha256};
use std::{
    ffi::OsString,
    fs,
    net::{Ipv4Addr, TcpListener},
    path::PathBuf,
    process::ExitStatus,
};
use tempfile::TempDir;
use tokio::process::Child;

/// The paths of an option in the words for the app.
fn paths(args: &[OsString], option: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut words = args.iter().map(|word| word.to_string_lossy());
    while let Some(word) = words.next() {
        if word == option {
            found.extend(words.next().map(|path| PathBuf::from(&*path)));
        } else if let Some(path) = word.strip_prefix(option)
            && let Some(path) = path.strip_prefix('=')
        {
            found.push(path.into());
        }
    }
    found
}

/// The changes in the source of a project. The files that its apps write do
/// not count.
pub fn changes(launch: &Launch) -> Result<Changes> {
    let project = &launch.project;
    let mut ignored = vec![project.target.clone()];
    ignored.extend(launch.user_data.clone());
    let variables = ["CARGO_TARGET_DIR", "PH_DATA_DIR"].map(std::env::var_os);
    ignored.extend(variables.into_iter().flatten().map(PathBuf::from));
    ignored.extend(paths(&launch.args, "--data-dir"));
    let root = dunce::canonicalize(&project.root)?;
    let whole = |path: PathBuf| {
        let path = root.join(path);
        dunce::canonicalize(&path).unwrap_or(path)
    };
    Changes::of(&root, ignored.into_iter().map(whole).collect())
}

/// Run a slow build beside the program, which can still get a request to stop.
/// Cargo and Node go on after such a stop, and their result is not used.
pub async fn beside<T: Send + 'static>(
    build: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(build).await?
}

/// Ends with Ctrl+C or `ph-rs stop`.
pub async fn stopped(lease: &Lease) -> Result<()> {
    tokio::select! {
        signal = shutdown_signal() => signal,
        () = lease.requested() => Ok(()),
    }
}

/// One build of the app. It runs from a copy, because Cargo replaces its own
/// output and Windows does not let it replace a program that runs.
struct Copy {
    folder: TempDir,
    binary: PathBuf,
    /// Of the program and the files with settings that it reads at the start.
    digest: [u8; 32],
}
impl Copy {
    fn prefix(name: &str) -> String {
        format!("ph-watch-{name}-")
    }
    fn build(root: PathBuf, name: &str, release: bool, settings: &[PathBuf]) -> Result<Self> {
        // A change can also be in Cargo.toml.
        let project = Project::read(root)?;
        let Some(App::Program(program)) = project.apps.get(name) else {
            anyhow::bail!("Cargo.toml no longer declares the app {name}");
        };
        let built = project.compile(program, release)?;
        let mut hash = Sha256::new();
        std::io::copy(&mut fs::File::open(&built)?, &mut hash)?;
        for file in settings {
            hash.update(fs::read(project.root.join(file)).unwrap_or_default());
        }
        let folder = tempfile::Builder::new()
            .prefix(&Self::prefix(name))
            .tempdir_in(built.parent().context("no folder")?)?;
        let binary = folder.path().join(built.file_name().context("no name")?);
        fs::copy(&built, &binary)?;
        Ok(Self {
            folder,
            binary,
            digest: hash.finalize().into(),
        })
    }
    /// Remove what a watcher left that somebody killed.
    fn clean(&self, name: &str) {
        let folders = self.folder.path().parent().map(fs::read_dir);
        for entry in folders.into_iter().flatten().flatten().flatten() {
            let left = entry.file_name();
            let left = left.to_string_lossy().starts_with(&Self::prefix(name));
            if left && entry.path() != self.folder.path() {
                // Windows keeps a program that still runs.
                let _ = fs::remove_dir_all(entry.path());
            }
        }
    }
}

/// The port that the system gives for `--port 0`, so that each start has the
/// same one.
fn fixed(args: &mut [OsString]) -> Result<Option<String>> {
    let after = args.iter().position(|word| word == "--port");
    let after = after.and_then(|at| args.get_mut(at + 1));
    let place = match after {
        Some(value) if value == "0" => Some((value, "")),
        _ => {
            let joined = args.iter_mut().find(|word| *word == "--port=0");
            joined.map(|word| (word, "--port="))
        }
    };
    let variable = place.is_none() && std::env::var("PORT").is_ok_and(|port| port == "0");
    if place.is_none() && !variable {
        return Ok(None);
    }
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port().to_string();
    if let Some((word, option)) = place {
        *word = format!("{option}{port}").into();
        return Ok(None);
    }
    Ok(Some(port))
}

impl Launch {
    /// Run the program until somebody stops it, or until it ends by itself.
    pub async fn watch(&self) -> Result<i32> {
        let mut lease = self.claim()?;
        // Start first, so that a file saved during the build is not missed.
        let mut changes = changes(self)?;
        let mut settings = paths(&self.args, "--config");
        settings.push("powerhouse.config.json".into());
        let build = || {
            let (root, name) = (self.project.root.clone(), self.name.clone());
            let (release, settings) = (self.release, settings.clone());
            beside(move || Copy::build(root, &name, release, &settings))
        };
        let mut args = self.args.clone();
        let port = fixed(&mut args)?;
        let mut guard = Guard::start()?;
        let mut start = |copy: &Copy| {
            let mut command = self.command(&copy.binary, &args);
            command.envs(port.iter().map(|port| ("PORT", port)));
            let child = command.spawn().context("start the app")?;
            guard.watch(&child)?;
            anyhow::Ok(child)
        };
        let mut current = build().await?;
        current.clean(&self.name);
        let mut child = Some(start(&current)?);
        lease.publish_app(self.verb, None)?;
        let name = &self.name;
        eprintln!(
            "watching {}. A change starts {name} again",
            self.project.root.display()
        );
        let mut replaced = false;
        // The exit code of the command, when the end of the app is its end.
        let last = |status: ExitStatus, replaced: bool| {
            let code = code(status);
            // Somebody closed the window, or the first start is wrong.
            if code == 0 || !replaced {
                return Some(code);
            }
            eprintln!("{name} ended with the code {code}. The next change starts it again");
            None
        };
        let mut stopping = std::pin::pin!(stopped(&lease));
        loop {
            tokio::select! {
                biased;
                signal = &mut stopping => {
                    signal?;
                    return end(name, child).await;
                }
                status = ended(&mut child) => {
                    if let Some(code) = last(status?, replaced) {
                        return Ok(code);
                    }
                    child = None;
                    continue;
                }
                changed = changes.next() => changed?,
            }
            let mut work = std::pin::pin!(build());
            let next = loop {
                tokio::select! {
                    biased;
                    signal = &mut stopping => {
                        signal?;
                        return end(name, child).await;
                    }
                    status = ended(&mut child) => {
                        if let Some(code) = last(status?, replaced) {
                            return Ok(code);
                        }
                        child = None;
                    }
                    next = &mut work => break next,
                }
            };
            let next = match next {
                Ok(next) => next,
                Err(error) => {
                    kept(&error);
                    continue;
                }
            };
            if next.digest == current.digest && child.is_some() {
                eprintln!("the change is not in {name}");
                continue;
            }
            end(name, child).await?;
            child = Some(start(&next)?);
            // Windows can still have the old file open. `cargo clean` removes it.
            let _ = std::mem::replace(&mut current, next).folder.close();
            replaced = true;
            eprintln!("started {name} again");
        }
    }
}

async fn ended(child: &mut Option<Child>) -> Result<ExitStatus> {
    match child {
        Some(child) => Ok(child.wait().await?),
        None => std::future::pending().await,
    }
}
async fn end(name: &str, child: Option<Child>) -> Result<i32> {
    match child {
        Some(mut child) => Ok(code(stop(name, &mut child).await?)),
        None => Ok(0),
    }
}
