//! `ph-rs run NAME` for the apps that a Rust project declares in
//! `[package.metadata.powerhouse]` of its Cargo.toml.
use crate::{Command, Options, host::Control, project};
use anyhow::{Context, Result, ensure};
use clap::{
    Args, CommandFactory, FromArgMatches, Parser, Subcommand, error::ErrorKind, parser::ValueSource,
};
use ph_host::{
    Verb,
    runs::{Lease, Records, interrupt},
};
use ph_switchboard::{dotenv, shutdown_signal};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
    process::ExitStatus,
    time::Duration,
};
use tokio::process::Child;
pub(crate) mod guard;
mod site;
mod watch;
use guard::Guard;
use site::Site;

/// The time that an app has to end by itself.
const GRACE: Duration = Duration::from_secs(30);

/// The beginning of a line with `run`. The options of `ph-rs` are known, and
/// the rest of the line belongs to the app.
#[derive(Parser)]
#[command(name = "ph-rs", disable_help_flag = true, disable_version_flag = true)]
struct Line {
    #[command(flatten)]
    shared: crate::Shared,
    #[command(subcommand)]
    command: Start,
}
#[derive(Subcommand)]
#[command(disable_help_subcommand = true)]
enum Start {
    #[command(disable_help_flag = true)]
    Run(Request),
    #[command(external_subcommand)]
    Other(#[allow(dead_code)] Vec<OsString>),
}
#[derive(Args)]
struct Request {
    #[command(flatten)]
    control: Control,
    #[arg(long)]
    release: bool,
    #[arg(long)]
    watch: bool,
    /// The name, and all that comes after it.
    #[arg(trailing_var_arg = true)]
    rest: Vec<OsString>,
}
const VALUES: [&str; 3] = ["--project", "--user-data", "--project-name"];

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Program {
    binary: String,
    #[serde(default)]
    features: Vec<String>,
}
#[derive(Clone)]
enum App {
    Program(Program),
    /// The browser app. This command builds and serves it.
    Connect {
        port: u16,
    },
}

/// The apps of a Rust project.
#[derive(Clone)]
struct Project {
    root: PathBuf,
    /// The build output of Cargo.
    target: PathBuf,
    package: Value,
    apps: BTreeMap<String, App>,
}
impl Project {
    fn read(root: PathBuf) -> Result<Self> {
        let (package, target) = project::package(&root, false)?;
        let mut apps = BTreeMap::new();
        let declared = package["metadata"]["powerhouse"].as_object();
        for (name, settings) in declared.into_iter().flatten() {
            let table = || format!("[package.metadata.powerhouse.{name}] in Cargo.toml");
            let app = match name.as_str() {
                "connect" => {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Table {
                        #[serde(default = "port")]
                        port: u16,
                    }
                    fn port() -> u16 {
                        3000
                    }
                    let table: Table = Table::deserialize(settings)
                        .with_context(|| format!("read {}", table()))?;
                    App::Connect { port: table.port }
                }
                // `ph-rs bundle` reads the other keys of this one.
                "desktop" => App::Program(Program {
                    binary: settings["binary"]
                        .as_str()
                        .with_context(|| format!("missing binary of {}", table()))?
                        .into(),
                    features: Option::deserialize(&settings["features"])
                        .with_context(|| format!("read the features of {}", table()))?
                        .unwrap_or_default(),
                }),
                _ => App::Program(
                    Program::deserialize(settings).with_context(|| format!("read {}", table()))?,
                ),
            };
            apps.insert(name.clone(), app);
        }
        Ok(Self {
            root,
            target,
            package,
            apps,
        })
    }

    /// What an older project has to declare for this app.
    fn declaration(&self, name: &str) -> Option<String> {
        let table = format!("[package.metadata.powerhouse.{name}]");
        if name == "connect" {
            let web = ["web/Cargo.toml", "app.tsx"];
            let found = web.iter().any(|file| self.root.join(file).is_file());
            return found.then(|| format!("{table}\nport = 3000"));
        }
        if name != "switchboard" {
            return None;
        }
        let targets = self.package["targets"].as_array()?;
        let (binary, target) = targets.iter().find_map(|target| {
            let binary = target["name"].as_str()?;
            let server = binary == name || binary == "service" || binary.ends_with("-service");
            (server && target["kind"] == json!(["bin"])).then_some((binary, target))
        })?;
        let features = &target["required-features"];
        let features = features.as_array().filter(|names| !names.is_empty());
        let features = features.map(|names| format!("\nfeatures = {}", json!(names)));
        let features = features.unwrap_or_default();
        Some(format!("{table}\nbinary = {}{features}", json!(binary)))
    }

    fn compile(&self, program: &Program, release: bool) -> Result<PathBuf> {
        let mut command = std::process::Command::new("cargo");
        command.current_dir(&self.root).arg("build");
        command.args(project::features(&program.features));
        if release {
            command.arg("--release");
        }
        project::compile(&self.package, &program.binary, &mut command)
    }
}

/// The start of one app.
pub struct Launch {
    name: String,
    app: App,
    verb: Verb,
    project: Project,
    records: Records,
    user_data: Option<PathBuf>,
    release: bool,
    watch: bool,
    args: Vec<OsString>,
}

/// The names that `run` accepts in this folder.
fn names(project: Option<&Project>, folder: &Path) -> String {
    let mut text = Vec::new();
    let apps = project.map(|p| p.apps.keys().cloned().collect::<Vec<_>>());
    if let (Some(project), Some(apps)) = (project, &apps) {
        let place = project.root.display();
        text.push(match apps.is_empty() {
            true => format!("The project in {place} declares no apps"),
            false => format!("Apps of the project in {place}: {}", apps.join(", ")),
        });
    }
    let hosts = std::fs::read_dir(folder.join("hosts"))
        .into_iter()
        .flatten();
    let hosts = hosts
        .flatten()
        .filter(|e| e.path().join("host.js").is_file());
    let mut hosts: Vec<_> = hosts
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    hosts.sort();
    if !hosts.is_empty() {
        text.push(format!("Hosts: {}", hosts.join(", ")));
    }
    if text.is_empty() {
        text.push(format!(
            "{} is not in a project with apps. Go to the folder of a project, or use --project PATH",
            folder.display()
        ));
    }
    text.join("\n")
}

fn refuse(kind: ErrorKind, message: impl std::fmt::Display) -> clap::Error {
    let mut root = Options::command();
    root.build();
    let run = root.find_subcommand_mut("run").expect("the command run");
    run.error(kind, message)
}

/// The words after the name of the app.
struct Words {
    verb: Verb,
    /// The options of `ph-rs`.
    own: Vec<OsString>,
    app: Vec<OsString>,
}
impl Words {
    fn read(rest: &[OsString]) -> Result<Self> {
        let (mut verb, mut own, mut app) = (None, Vec::new(), Vec::new());
        let mut words = rest.iter().cloned();
        while let Some(word) = words.next() {
            let text = word.to_str().unwrap_or_default();
            if text == "--" {
                app.extend(words);
                break;
            }
            let option = text.split_once('=').map_or(text, |(name, _)| name);
            if ["--release", "--watch"].contains(&text) {
                own.push(word);
            } else if VALUES.contains(&option) {
                let separate = option == text;
                own.push(word);
                own.extend(separate.then(|| words.next()).flatten());
            } else if app.is_empty()
                && verb.is_none()
                && !text.is_empty()
                && text.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
                && !text.starts_with('-')
            {
                verb = Some(text.parse::<Verb>().map_err(|error| {
                    anyhow::anyhow!("{error}. To give this word to the app, write it after `--`")
                })?);
            } else {
                app.push(word);
            }
        }
        let verb = verb.unwrap_or_default();
        Ok(Self { verb, own, app })
    }
}

/// Refuse a name that is neither an app of this project nor a host.
fn a_host(project: Option<&Project>, folder: &Path, name: &str) -> Result<(), clap::Error> {
    let hosts = folder.join("hosts");
    // Packages can add hosts too, so host-core decides in such a project.
    let typescript = hosts.is_dir() || folder.join("package.json").is_file();
    if hosts.join(name).is_dir() || project.is_none() && typescript {
        return Ok(());
    }
    Err(refuse(
        ErrorKind::InvalidValue,
        match project.and_then(|p| p.declaration(name)) {
            Some(table) => format!(
                "the Cargo.toml of this project does not declare the app {name}. Add these lines to it, and run the command again:\n\n{table}"
            ),
            None => format!(
                "no app or host has the name {name}\n{}",
                names(project, folder)
            ),
        },
    ))
}

/// A line with an option of a host, or of the app, before the name.
fn misplaced(line: &[OsString]) -> Result<Option<Options>, clap::Error> {
    let matches = Options::command().try_get_matches_from(line);
    let options = matches.and_then(|matches| Options::from_arg_matches(&matches));
    let Ok(Command::Run(host)) = options.map(|options| options.command) else {
        return Ok(None);
    };
    let (name, control) = host.target();
    if name.ends_with(".json") {
        return Ok(None);
    }
    let error = |error: anyhow::Error| refuse(ErrorKind::InvalidValue, format!("{error:#}"));
    let folder = control.root().map_err(error)?;
    let project = control
        .apps()
        .and_then(|root| root.map(Project::read).transpose())
        .map_err(error)?;
    if project.as_ref().is_some_and(|p| p.apps.contains_key(name)) {
        let message = format!(
            "the options of the app {name} come after its name, such as `ph-rs run {name} --port 4010`"
        );
        return Err(refuse(ErrorKind::ArgumentConflict, message));
    }
    a_host(project.as_ref(), &folder, name)?;
    Ok(None)
}

/// PH_DATA_DIR selects the data of a server before PH_USER_DATA_DIR does. With
/// it, two folders of --user-data would have the same documents.
fn separate(project: &Path, folder: &Path, args: &[OsString]) -> Result<()> {
    let name = "PH_DATA_DIR";
    let file = dotenv::read(project)?;
    let (place, value) = match std::env::var_os(name) {
        Some(value) => ("the environment", Some(value)),
        None => (".env", file.get(name).map(Into::into)),
    };
    let own = |word: &OsString| {
        let word = word.to_string_lossy();
        word == "--data-dir" || word.starts_with("--data-dir=")
    };
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(());
    };
    let selected = project.join(value);
    ensure!(
        args.iter().any(own) || std::path::absolute(&selected)? == folder,
        "{name} in {place} keeps the data of the app in {}, so --user-data {} would not separate it. Remove {name}, or name the folder of the data after the app with --data-dir",
        selected.display(),
        folder.display()
    );
    Ok(())
}

/// Take a line that starts an app of a Rust project. `None` is another command,
/// or a host.
pub fn read(line: &[OsString]) -> Result<Option<Options>, clap::Error> {
    let parse = |line: &[OsString]| Line::command().try_get_matches_from(line);
    let Ok(matches) = parse(line) else {
        return misplaced(line);
    };
    let Ok(Line {
        command: Start::Run(request),
        ..
    }) = Line::from_arg_matches(&matches)
    else {
        return Ok(None);
    };
    let error = |error: anyhow::Error| refuse(ErrorKind::InvalidValue, format!("{error:#}"));
    let name = request.rest.first().map(|name| name.to_string_lossy());
    if name.as_ref().is_some_and(|name| name.ends_with(".json")) {
        return Ok(None);
    }
    let (first, words) = line.split_at(line.len() - request.rest.len());
    let words = words.get(1..).unwrap_or_default();
    // The folder can also come after the name.
    let read = Words::read(words);
    let own = match &read {
        Ok(words) => words.own.as_slice(),
        Err(_) => &[],
    };
    let matches = parse(&[first, own].concat())?;
    let given = Line::from_arg_matches(&matches)?;
    let Start::Run(Request {
        control,
        release,
        watch,
        ..
    }) = given.command
    else {
        return Ok(None);
    };
    let folder = control.root().map_err(error)?;
    let project = control
        .apps()
        .and_then(|root| root.map(Project::read).transpose())
        .map_err(error)?;
    let Some(name) = name else {
        let names = names(project.as_ref(), &folder);
        let message = format!("name an app or a host to run\n{names}");
        return Err(refuse(ErrorKind::MissingRequiredArgument, message));
    };
    let app = project.as_ref().and_then(|p| p.apps.get(&*name)).cloned();
    let (project, app) = match (project, app) {
        (Some(project), Some(app)) => (project, app),
        (project, _) => {
            let help = words.iter().any(|word| word == "--help" || word == "-h");
            if !help {
                a_host(project.as_ref(), &folder, &name)?;
            }
            return Ok(None);
        }
    };
    let words = read.map_err(error)?;
    let shared = <crate::Shared as Args>::augment_args(clap::Command::new("shared"));
    let typed = shared
        .get_arguments()
        .find(|arg| matches.value_source(arg.get_id().as_str()) == Some(ValueSource::CommandLine));
    if let Some(option) = typed.and_then(clap::Arg::get_long) {
        let message =
            format!("the app {name} has options of its own. Write '--{option}' after its name");
        return Err(refuse(ErrorKind::ArgumentConflict, message));
    }
    if watch && words.verb == Verb::Build {
        let message = "the verb `build` builds once, without '--watch'";
        return Err(refuse(ErrorKind::ArgumentConflict, message));
    }
    if name == "desktop" && words.verb == Verb::Serve {
        let message = "a desktop app has no verb `serve`. Use `run`, or run the app switchboard";
        return Err(refuse(ErrorKind::InvalidValue, message));
    }
    if name == "desktop" && words.verb == Verb::Build {
        if release {
            let message = "an installer always has an optimized build, unless you add '--debug'";
            return Err(refuse(ErrorKind::ArgumentConflict, message));
        }
        let bundle = ["ph-rs".into(), "bundle".into(), project.root.into()];
        return Options::read(bundle.into_iter().chain(words.app)).map(Some);
    }
    if words.verb == Verb::Build && matches!(app, App::Program(_)) && !words.app.is_empty() {
        let message = "the verb `build` takes only '--release' and '--project' for this app";
        return Err(refuse(ErrorKind::UnknownArgument, message));
    }
    let user_data = control.user_data().map_err(error)?;
    let run = matches.subcommand_matches("run");
    let typed = run.and_then(|run| run.value_source("user_data"));
    if let Some(folder) = &user_data
        && typed == Some(ValueSource::CommandLine)
        && name != "desktop"
        && words.verb != Verb::Build
        && matches!(app, App::Program(_))
    {
        separate(&project.root, folder, &words.app).map_err(error)?;
    }
    let launch = Launch {
        name: name.into_owned(),
        app,
        verb: words.verb,
        project,
        records: control.records().map_err(error)?,
        user_data,
        release,
        watch,
        args: words.app,
    };
    // An app does not use the shared options.
    let mut options = Options::read(["ph-rs", "ps"])?;
    options.command = Command::App(Box::new(launch));
    Ok(Some(options))
}

impl Launch {
    pub async fn start(&self) -> Result<()> {
        match &self.app {
            App::Program(program) if self.verb == Verb::Build => {
                let binary = self.project.compile(program, self.release)?;
                crate::print(&json!({ "binary": binary }))
            }
            App::Program(program) => {
                let code = match self.watch {
                    // A build that nobody needs any more must not delay the end.
                    true => std::process::exit(Box::pin(self.watch()).await?),
                    false => code(self.run(program).await?),
                };
                match code {
                    0 => Ok(()),
                    code => std::process::exit(code),
                }
            }
            App::Connect { port } => {
                Box::pin(Site::read(&self.args)?.start(self, *port)).await?;
                if self.watch {
                    std::process::exit(0);
                }
                Ok(())
            }
        }
    }

    fn claim(&self) -> Result<Lease> {
        self.records.claim(&self.name).with_context(|| {
            let name = &self.name;
            format!(
                "cannot start {name}. `ph-rs stop {name}` stops the running one. For a second one, add --user-data with another folder"
            )
        })
    }

    fn command(&self, binary: &Path, args: &[OsString]) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(binary);
        command
            .args(args)
            .current_dir(&self.project.root)
            .kill_on_drop(true);
        if let Some(folder) = &self.user_data {
            command.env("PH_USER_DATA_DIR", folder);
        }
        command
    }

    /// Build the program, and stay until it ends.
    async fn run(&self, program: &Program) -> Result<ExitStatus> {
        let mut lease = self.claim()?;
        let binary = self.project.compile(program, self.release)?;
        let mut guard = Guard::start()?;
        let mut child = self
            .command(&binary, &self.args)
            .spawn()
            .with_context(|| format!("start {}", binary.display()))?;
        guard.watch(&child)?;
        lease.publish_app(self.verb, None)?;
        tokio::select! {
            status = child.wait() => return Ok(status?),
            signal = shutdown_signal() => signal?,
            () = lease.requested() => (),
        }
        stop(&self.name, &mut child).await
    }
}

/// Ask an app to end. It can still start, so ask until it listens. It can also
/// have ended already, because Ctrl+C reaches every program of a terminal.
async fn stop(name: &str, child: &mut Child) -> Result<ExitStatus> {
    let pid = child.id();
    let ask = async {
        while !pid.is_none_or(interrupt) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        std::future::pending::<()>().await;
    };
    tokio::select! {
        biased;
        status = child.wait() => return Ok(status?),
        () = ask => (),
        () = tokio::time::sleep(GRACE) => (),
    }
    let seconds = GRACE.as_secs();
    eprintln!("{name} did not stop in {seconds} seconds, so it ends now");
    child.kill().await?;
    Ok(child.wait().await?)
}

/// The exit code of a program, as a shell reports it.
fn code(status: ExitStatus) -> i32 {
    #[cfg(unix)]
    if let Some(signal) = std::os::unix::process::ExitStatusExt::signal(&status) {
        return 128 + signal;
    }
    status.code().unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn an_app_that_already_ended_stops_at_once() {
        // This test program lists its tests and ends.
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg("--list")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut list = String::new();
        let mut output = child.stdout.take().unwrap();
        output.read_to_string(&mut list).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let started = std::time::Instant::now();
        stop("list", &mut child).await.unwrap();
        assert!(started.elapsed() < GRACE / 2);
    }
}
