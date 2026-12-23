//! `ph-rs run NAME`, with a project whose program has no dependencies.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs,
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
    let empty = tempfile::tempdir()?;
    fs::create_dir(empty.path().join("crates"))?;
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
