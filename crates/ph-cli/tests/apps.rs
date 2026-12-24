//! `ph-rs run NAME`, with a project whose program has no dependencies.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    net::{Ipv4Addr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

/// Prints how it was started. Then it returns a code, or waits like a server.
const PROGRAM: &str = r#"
fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let folder = std::env::current_dir().unwrap();
    println!("folder={}", folder.canonicalize().unwrap().display());
    println!("args={}", args.join(" "));
    println!("release={}", !cfg!(debug_assertions));
    println!("server={}", cfg!(feature = "server"));
    println!("data={}", std::env::var("PH_USER_DATA_DIR").unwrap_or_default());
    if args.first().is_some_and(|arg| arg == "--code") {
        std::process::exit(args[1].parse().unwrap());
    }
    // `ph-rs` interrupts a program on Unix. On Windows it asks a pipe, which
    // this one does not have, so it looks for the request of `ph-rs stop`.
    loop {
        let records = std::fs::read_dir(".ph/run").unwrap();
        if cfg!(windows) && records.flatten().any(|e| e.file_name().to_string_lossy().ends_with(".stop")) {
            std::process::exit(0);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}
"#;
/// Answers with a text of its source and the number of its starts.
const SERVER: &str = r#"
use std::io::Write;
fn main() {
    let answer: &str = "one";
    stop();
    let args: Vec<_> = std::env::args().skip(1).collect();
    let server = std::net::TcpListener::bind(format!("127.0.0.1:{}", args[1])).unwrap();
    let mut starts = std::fs::read_to_string(".starts").unwrap_or_default();
    starts.push('x');
    std::fs::write(".starts", &starts).unwrap();
    println!("port={}", server.local_addr().unwrap().port());
    for client in server.incoming() {
        let _ = write!(client.unwrap(), "{answer} {}", starts.len());
    }
}
#[cfg(unix)]
fn stop() {}
/// Windows has no signal. `ph-rs` opens this pipe instead.
#[cfg(windows)]
fn stop() {
    use std::{ffi::c_void, ptr::null};
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateNamedPipeW(
            name: *const u16, open: u32, mode: u32, instances: u32,
            output: u32, input: u32, timeout: u32, security: *const c_void,
        ) -> *mut c_void;
        fn ConnectNamedPipe(pipe: *mut c_void, overlapped: *const c_void) -> i32;
    }
    let name = format!(r"\\.\pipe\ph-stop-{}", std::process::id());
    let name: Vec<u16> = name.encode_utf16().chain([0]).collect();
    let pipe = unsafe { CreateNamedPipeW(name.as_ptr(), 3, 0, 1, 64, 64, 0, null()) } as usize;
    std::thread::spawn(move || {
        unsafe { ConnectNamedPipe(pipe as *mut c_void, null()) };
        std::process::exit(0);
    });
}
"#;
/// Writes a file when somebody asks it to end, like a server that saves.
#[cfg(unix)]
const SAVER: &str = r#"
use std::sync::atomic::{AtomicBool, Ordering};
static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn stop(_: i32) {
    STOP.store(true, Ordering::Relaxed);
}
unsafe extern "C" {
    fn signal(number: i32, handler: extern "C" fn(i32)) -> usize;
}
fn main() {
    unsafe { signal(2, stop) };
    println!("ready");
    // A failed test removes the folder, and nothing else ends this program.
    while !STOP.load(Ordering::Relaxed) && std::path::Path::new("src").exists() {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    std::fs::write(".saved", "x").unwrap();
}
"#;
const APPS: &str = r#"
[package.metadata.powerhouse.switchboard]
binary = "run-probe-service"
features = ["server"]

[package.metadata.powerhouse.connect]
port = 0

[package.metadata.powerhouse.desktop]
binary = "run-probe-service"
identifier = "test.run-probe"
productName = "Run Probe"
"#;

struct Project {
    dir: tempfile::TempDir,
}
impl Project {
    fn new(apps: &str) -> Result<Self> {
        let project = Self {
            dir: tempfile::tempdir()?,
        };
        let manifest = format!(
            r#"[package]
name = "run-probe"
version = "0.1.0"
edition = "2024"
{apps}
[features]
server = []

[workspace]

[[bin]]
name = "run-probe-service"
path = "src/main.rs"
required-features = ["server"]
"#
        );
        fs::create_dir_all(project.root().join("src/deep"))?;
        fs::create_dir_all(project.root().join("web"))?;
        fs::write(project.root().join("Cargo.toml"), manifest)?;
        fs::write(project.root().join("web/Cargo.toml"), "")?;
        fs::write(project.root().join("src/main.rs"), PROGRAM)?;
        Ok(project)
    }
    fn root(&self) -> &Path {
        self.dir.path()
    }
    fn command(&self, folder: impl AsRef<Path>, args: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ph-rs"));
        command
            .args(args.split_whitespace())
            .current_dir(self.root().join(folder))
            .env("CARGO_NET_OFFLINE", "true");
        for name in [
            "CARGO_TARGET_DIR",
            "PH_USER_DATA_DIR",
            "PH_DATA_DIR",
            "PH_TS_SOURCE",
            "PH_CONNECT_SHELL",
            "PH_CONNECT_SHELL_SHA256",
        ] {
            command.env_remove(name);
        }
        command
    }
    fn run(&self, folder: &str, args: &str) -> Result<Output> {
        Ok(self.command(folder, args).output()?)
    }
    /// The message of a command that must fail before it starts something.
    fn refused(&self, args: &str) -> Result<String> {
        let output = self.run(".", args)?;
        let text = String::from_utf8(output.stderr)?;
        ensure!(output.status.code() == Some(2), "{args}: {text}");
        Ok(text)
    }
    fn running(&self) -> Result<Value> {
        let output = self.run("src", "ps")?;
        Ok(serde_json::from_slice(&output.stdout)?)
    }
}
fn lines(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).replace("\r\n", "\n")
}
struct Running(Child);
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn an_app_gets_its_arguments_in_the_project_folder_and_returns_its_code() -> Result<()> {
    let project = Project::new(APPS)?;
    let root = project.root().canonicalize()?;
    let folder = format!("folder={}\n", root.display());

    // From a folder inside the project, whose own manifest declares nothing.
    let output = project.run("web", "run switchboard --code 7 --port 4010")?;
    assert_eq!(output.status.code(), Some(7), "{output:?}");
    let text = lines(&output);
    assert!(text.contains(&folder), "{text}");
    assert!(text.contains("args=--code 7 --port 4010\n"), "{text}");
    assert!(text.contains("server=true\nrelease=") || text.contains("release=false\nserver=true"));

    // The options of ph-rs work after the name, and `--` ends them.
    let elsewhere = tempfile::tempdir()?;
    let path = PathBuf::from(project.root()).join("src/deep");
    let mut command = project.command(elsewhere.path(), "run switchboard serve --code 0");
    command.arg("--project").arg(&path);
    command.arg("--user-data").arg(elsewhere.path());
    let output = command
        .args(["--release", "--", "--release", "run"])
        .output()?;
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let text = lines(&output);
    assert!(text.contains(&folder), "{text}");
    assert!(text.contains("args=--code 0 --release run\n"), "{text}");
    assert!(text.contains("release=true\n"), "{text}");
    let data = format!("data={}\n", elsewhere.path().display());
    assert!(text.contains(&data), "{text}");
    assert_eq!(project.running()?, json!({}));
    Ok(())
}

#[test]
fn a_running_app_is_listed_and_can_be_stopped() -> Result<()> {
    let project = Project::new(APPS)?;
    let mut command = project.command(".", "run switchboard");
    let mut app = Running(command.stdout(Stdio::null()).spawn()?);
    let started = Instant::now();
    let entry = loop {
        let list = project.running()?;
        if let Some(entry) = list.get("switchboard") {
            break entry.clone();
        }
        ensure!(app.0.try_wait()?.is_none(), "the app ended");
        ensure!(started.elapsed() < Duration::from_secs(60), "no record");
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(entry["status"], "live");
    assert_eq!(entry["record"]["projectName"], "run-probe");
    assert_eq!(entry["record"]["pid"], app.0.id());

    let second = project.run(".", "run switchboard")?;
    let text = String::from_utf8(second.stderr)?;
    assert!(!second.status.success() && text.contains("ph-rs stop switchboard"));

    // An error in the file does not take the app out of reach.
    let manifest = project.root().join("Cargo.toml");
    let text = fs::read_to_string(&manifest)?;
    fs::write(&manifest, format!("{text}\nbroken"))?;
    let stopped = project.run("src/deep", "stop switchboard")?;
    let text = String::from_utf8(stopped.stderr)?;
    assert!(stopped.status.success(), "{text}");
    ensure!(!text.contains("Cargo"), "{text}");
    let code = app.0.wait()?.code().context("exit code")?;
    assert_eq!(code, if cfg!(unix) { 128 + 2 } else { 0 });
    assert_eq!(project.running()?, json!({}));
    Ok(())
}

#[test]
fn an_app_ends_cleanly_when_its_starter_is_killed() -> Result<()> {
    #[cfg(unix)]
    let source = SAVER.to_owned();
    #[cfg(windows)]
    let source = SERVER
        .replace(
            "std::process::exit(0)",
            "std::fs::write(\".saved\", \"x\").unwrap(); std::process::exit(0)",
        )
        .replace("println!(\"port=", "println!(\"ready\"); println!(\"port=");
    let project = Project::new(APPS)?;
    fs::write(project.root().join("src/main.rs"), source)?;
    let saved = project.root().join(".saved");
    for line in [
        "run switchboard -- --port 0",
        "run switchboard --watch -- --port 0",
    ] {
        let log = File::create(project.root().join(".log"))?;
        let mut command = project.command(".", line);
        let mut starter = Running(command.stdout(Stdio::piped()).stderr(log).spawn()?);
        let mut output = BufReader::new(starter.0.stdout.take().context("output")?);
        let mut ready = String::new();
        output.read_line(&mut ready)?;
        assert_eq!(ready.trim(), "ready", "{line}");
        assert!(!saved.exists());
        // This is no request that a program can answer.
        starter.0.kill()?;
        starter.0.wait()?;
        // The app has the other end of the pipe until it ends.
        let (send, ended) = std::sync::mpsc::channel();
        std::thread::spawn(move || send.send(output.read_to_string(&mut String::new())));
        ended
            .recv_timeout(Duration::from_secs(90))
            .with_context(|| format!("{line}: the app is still open"))??;
        assert!(saved.exists(), "{line}: the app ended without a stop");
        fs::remove_file(&saved)?;
    }
    Ok(())
}

#[test]
fn a_folder_for_the_data_and_another_one_in_the_environment_are_refused() -> Result<()> {
    let project = Project::new(APPS)?;
    let line = "run switchboard --user-data mine --code 0";
    fs::write(project.root().join(".env"), "PH_DATA_DIR=shared\n")?;
    let text = project.refused(line)?;
    for part in ["PH_DATA_DIR in .env", "shared", "mine", "--data-dir"] {
        assert!(text.contains(part), "{part}: {text}");
    }
    for allowed in [
        "run switchboard --code 0",
        "run switchboard --user-data mine --code 0 --data-dir mine",
        "run switchboard --user-data shared --code 0",
    ] {
        let output = project.run(".", allowed)?;
        assert_eq!(output.status.code(), Some(0), "{allowed}: {output:?}");
    }
    let output = project
        .command(".", line)
        .env("PH_DATA_DIR", "other")
        .output()?;
    let text = String::from_utf8(output.stderr)?;
    assert!(text.contains("PH_DATA_DIR in the environment"), "{text}");
    Ok(())
}

#[test]
fn a_change_starts_a_watched_app_again_and_an_error_does_not_stop_it() -> Result<()> {
    let project = Project::new(APPS)?;
    let source = project.root().join("src/main.rs");
    let save = |answer: &str| fs::write(&source, SERVER.replace("\"one\"", answer));
    save("\"one\"")?;
    let log = project.root().join(".log");
    let mut command = project.command(
        "src",
        "run switchboard --watch --port 0 --config server.json",
    );
    command.stdout(Stdio::piped()).stderr(File::create(&log)?);
    let mut app = Running(command.spawn()?);
    let mut lines = BufReader::new(app.0.stdout.take().context("output")?).lines();
    let line = lines.next().context("the app ended")??;
    let port: u16 = line.strip_prefix("port=").context("port")?.parse()?;
    let answer = || {
        let mut text = String::new();
        let server = TcpStream::connect((Ipv4Addr::LOCALHOST, port));
        let read = server.and_then(|mut server| server.read_to_string(&mut text));
        read.map(|_| text).unwrap_or_default()
    };
    let until = |what: &str, check: &dyn Fn() -> bool| {
        let started = Instant::now();
        while !check() {
            let log = fs::read_to_string(&log).unwrap_or_default();
            ensure!(started.elapsed() < Duration::from_secs(90), "{what}: {log}");
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    };
    let logged = |text: &str| fs::read_to_string(&log).is_ok_and(|log| log.contains(text));
    assert_eq!(answer(), "one 1");
    // The record appears after the start.
    until("record", &|| logged("watching "))?;

    save("missing")?;
    until("error", &|| logged("the previous version keeps running"))?;
    assert!(logged("cannot find value `missing`"));
    assert_eq!(answer(), "one 1");

    // The same port, and the data of the first start.
    save("\"two\"")?;
    until("second version", &|| answer() == "two 2")?;

    // Another file does not change the program.
    let same = || {
        let log = fs::read_to_string(&log).unwrap_or_default();
        log.matches("the change is not in switchboard").count()
    };
    let before = same();
    fs::write(project.root().join("src/notes.md"), "x")?;
    until("no change", &|| same() > before)?;
    assert_eq!(answer(), "two 2");
    fs::write(project.root().join("powerhouse.config.json"), "{}")?;
    until("settings", &|| answer() == "two 3")?;
    fs::write(project.root().join("server.json"), "{}")?;
    until("settings of --config", &|| answer() == "two 4")?;

    // A version that fails at its start gets another chance.
    save("panic!()")?;
    until("panic", &|| logged("switchboard ended with the code 101"))?;
    save("\"three\"")?;
    until("third version", &|| answer().starts_with("three"))?;

    let stopped = project.run(".", "stop switchboard")?;
    let text = String::from_utf8(stopped.stderr)?;
    assert!(stopped.status.success(), "{text}");
    app.0.wait()?;
    assert_eq!(answer(), "");
    // The copies of the program are gone.
    let copies = fs::read_dir(project.root().join("target/debug"))?.flatten();
    let copies = copies.filter(|e| e.file_name().to_string_lossy().starts_with("ph-watch-"));
    assert_eq!(copies.count(), 0);
    Ok(())
}

/// Runs until somebody closes it.
const WINDOW: &str = r#"
fn main() {
    println!("one");
    while !std::path::Path::new(".close").exists() {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}
"#;
/// A build that takes as long as the test wants.
const SLOW: &str = r#"
fn main() {
    println!("cargo:rerun-if-changed=src/main.rs");
    std::fs::write(".building", "").unwrap();
    while std::path::Path::new(".wait").exists() {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}
"#;

#[test]
fn an_app_that_is_closed_during_a_build_stays_closed() -> Result<()> {
    let project = Project::new(APPS)?;
    let file = |name: &str| project.root().join(name);
    fs::write(file("build.rs"), SLOW)?;
    fs::write(file("src/main.rs"), WINDOW)?;
    // A watcher that somebody killed left this.
    let left = file("target/debug/ph-watch-switchboard-left");
    fs::create_dir_all(&left)?;
    let log = file(".log");
    let mut command = project.command(".", "run switchboard --watch");
    command.stdout(Stdio::piped()).stderr(File::create(&log)?);
    let mut app = Running(command.spawn()?);
    let mut lines = BufReader::new(app.0.stdout.take().context("output")?).lines();
    assert_eq!(lines.next().context("the app ended")??, "one");
    let until = |what: &str, check: &mut dyn FnMut() -> bool| {
        let started = Instant::now();
        while !check() {
            let log = fs::read_to_string(&log).unwrap_or_default();
            ensure!(started.elapsed() < Duration::from_secs(60), "{what}: {log}");
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    };
    let watching = || fs::read_to_string(&log).is_ok_and(|log| log.contains("watching "));
    until("start", &mut || watching())?;
    assert!(!left.exists());

    fs::remove_file(file(".building"))?;
    fs::write(file(".wait"), "")?;
    fs::write(file("src/main.rs"), WINDOW.replace("one", "two"))?;
    until("build", &mut || file(".building").exists())?;
    fs::write(file(".close"), "")?;
    until("end", &mut || matches!(app.0.try_wait(), Ok(Some(_))))?;
    fs::remove_file(file(".wait"))?;
    assert_eq!(app.0.wait()?.code(), Some(0));
    assert!(lines.next().is_none(), "the app opened again");
    Ok(())
}

#[test]
fn a_name_or_a_verb_that_the_project_does_not_have_is_explained() -> Result<()> {
    let project = Project::new(APPS)?;
    for (line, expected) in [
        ("run", "connect, desktop, switchboard"),
        ("run nope", "connect, desktop, switchboard"),
        ("run nope --port 1", "connect, desktop, switchboard"),
        ("run switchboard migrate", "ph-rs doctor"),
        ("run switchboard sever", "after `--`"),
        ("run desktop serve", "switchboard"),
        ("run switchboard build --port 1", "--release"),
        ("run switchboard build --watch", "without '--watch'"),
        ("run desktop build --format nope", "nope"),
        ("--memory run switchboard", "after its name"),
        ("run --port 1 switchboard", "after its name"),
        ("run --check switchboard", "after its name"),
        ("run --port 1 nope", "connect, desktop, switchboard"),
    ] {
        let text = project.refused(line)?;
        assert!(text.contains(expected), "{line}: {text}");
    }
    // A host still has the options of a host.
    fs::create_dir_all(project.root().join("hosts/server"))?;
    fs::write(project.root().join("hosts/server/host.js"), "")?;
    assert!(project.refused("run nope")?.contains("Hosts: server"));
    assert!(project.refused("run server --nope")?.contains("--nope"));
    let missing = project.run(".", "run missing.json")?;
    let text = String::from_utf8(missing.stderr)?;
    assert!(
        !missing.status.success() && !text.contains("Apps"),
        "{text}"
    );
    Ok(())
}

#[test]
fn an_older_project_learns_what_to_add() -> Result<()> {
    let desktop = APPS.split("\n\n").last().context("table")?;
    let project = Project::new(desktop)?;
    let text = project.refused("run switchboard --port 4010")?;
    let table = "[package.metadata.powerhouse.switchboard]\nbinary = \"run-probe-service\"\nfeatures = [\"server\"]";
    assert!(text.contains(table), "{text}");
    let text = project.refused("run connect")?;
    assert!(text.contains("[package.metadata.powerhouse.connect]\nport = 3000"));

    // The printed lines are enough.
    let manifest = project.root().join("Cargo.toml");
    let text = fs::read_to_string(&manifest)?;
    fs::write(&manifest, format!("{text}\n{table}\n"))?;
    let output = project.run(".", "run switchboard --code 3")?;
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    Ok(())
}

#[test]
fn the_browser_app_names_what_a_build_needs() -> Result<()> {
    let project = Project::new(APPS)?;
    let output = project.run(".", "run connect")?;
    let text = String::from_utf8(output.stderr)?;
    assert!(!output.status.success());
    for name in ["PH_CONNECT_SHELL", "PH_TS_SOURCE"] {
        assert!(text.contains(name), "{text}");
    }
    // A checkout of the SDK without its npm packages.
    let empty = tempfile::tempdir()?;
    fs::create_dir_all(empty.path().join("crates/ph-model"))?;
    fs::write(empty.path().join("crates/ph-model/Cargo.toml"), "")?;
    let mut command = project.command(".", "run connect build");
    command.arg("--source").arg(empty.path());
    fs::write(
        project.root().join("powerhouse.config.json"),
        "{\"connect\":{}}",
    )?;
    let output = command.arg("--sdk").arg(empty.path()).output()?;
    let text = String::from_utf8(output.stderr)?;
    assert!(!output.status.success(), "{text}");
    assert!(
        text.contains("npm ci") || text.contains("Node 24"),
        "{text}"
    );
    Ok(())
}
