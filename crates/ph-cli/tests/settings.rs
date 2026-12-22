//! Start servers from a project folder, as an operator does.
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::Path,
    process::{Child, Command, Output, Stdio},
};

const PROTECTED: &str = "AUTH_ENABLED=true
REQUIRE_AUTHENTICATED_CALLER=true
ADMINS=0x1111111111111111111111111111111111111111
";

fn command(folder: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-rs"));
    // Nothing of the developer's own environment may decide the result. Windows
    // also needs its system folder, and a temporary folder that a user can write.
    let system = ["PATH", "SystemRoot", "TEMP"];
    command
        .current_dir(folder)
        .env_clear()
        .envs(
            system
                .iter()
                .filter_map(|name| Some((name, std::env::var_os(name)?))),
        )
        .args(args);
    command
}

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The HTTP status of an anonymous GraphQL request to a started server.
fn anonymous(mut command: Command) -> u16 {
    let child = command.stdout(Stdio::piped()).spawn().unwrap();
    let mut server = Server(child);
    // The server prints more lines after its address. It stops when nobody can
    // read them, so keep this end open until the request is done.
    let mut output = BufReader::new(server.0.stdout.take().unwrap());
    let address = (&mut output)
        .lines()
        .find_map(|line| {
            let line = line.unwrap();
            let (_, rest) = line.split_once("\"http://")?;
            Some(rest.split(['"', '/']).next()?.to_owned())
        })
        .expect("the server prints its address");
    let body = r#"{"query":"{__typename}"}"#;
    let mut stream = TcpStream::connect(&address).unwrap();
    write!(
        stream,
        "POST /graphql HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer.split(' ').nth(1).unwrap().parse().unwrap()
}

fn export(folder: &Path) -> String {
    let path = folder.join("host.json");
    let host = json!({
        "format": "ph-host-export",
        "version": 1,
        "project": {"name": "team", "root": "/project"},
        "name": "switchboard",
        "host": {
            "name": "team-switchboard",
            "runner": {"module": "@powerhousedao/ph-cli/runners/switchboard", "port": 7491},
            "reactor": {
                "protocol": {
                    "featureFlags": {},
                    "createSignaturePolicy": "v2-required",
                    "unsupportedStoredDocuments": "refuse"
                },
                "drives": [{"slug": "team", "name": "Team"}]
            }
        },
        "members": {}
    });
    fs::write(&path, host.to_string()).unwrap();
    path.to_str().unwrap().to_owned()
}

#[test]
fn every_way_to_start_a_server_reads_the_settings_of_the_project() {
    let elsewhere = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let folder = project.path();
    let host = export(elsewhere.path());
    let root = folder.to_str().unwrap();
    let serve = || command(folder, &["--memory", "serve", "--port", "0"]);
    let run = || {
        // The project decides, not the folder of the shell.
        let args = ["--memory", "run", &host, "--project", root, "--port", "0"];
        command(elsewhere.path(), &args)
    };
    assert_eq!(anonymous(serve()), 200);
    assert_eq!(anonymous(run()), 200);

    fs::write(folder.join(".env"), PROTECTED).unwrap();
    assert_eq!(anonymous(serve()), 401);
    assert_eq!(anonymous(run()), 401);

    fs::remove_file(folder.join(".env")).unwrap();
    let policy = json!({"auth": {"enabled": true}});
    fs::write(folder.join("powerhouse.config.json"), policy.to_string()).unwrap();
    for mut command in [serve(), run()] {
        // This access policy needs an administrator, and the file names none.
        let Output { status, stderr, .. } = command.output().unwrap();
        let error = String::from_utf8_lossy(&stderr);
        assert!(
            !status.success() && error.contains("auth.admins"),
            "{error}"
        );
    }
}

#[test]
fn a_host_file_wins_over_the_environment_file_but_not_over_the_shell() {
    let folder = tempfile::tempdir().unwrap();
    let host = export(folder.path());
    let variable = ("CREATE_SIGNATURE_POLICY", "unknown");
    let check = || command(folder.path(), &["--memory", "run", &host, "--check"]);
    let text = format!("{}={}\n", variable.0, variable.1);
    fs::write(folder.path().join(".env"), text).unwrap();
    let output = check().output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    let output = check().env(variable.0, variable.1).output().unwrap();
    assert!(!output.status.success());
}

#[test]
fn an_imported_host_leaves_the_access_policy_to_the_project() {
    let folder = tempfile::tempdir().unwrap();
    let host = export(folder.path());
    let args = ["host", "import", &host, "-o", "deployment"];
    let output = command(folder.path(), &args).output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    let settings = fs::read(folder.path().join("deployment/switchboard.json")).unwrap();
    let settings: Value = serde_json::from_slice(&settings).unwrap();
    assert!(settings.get("authorization").is_none());
    assert!(settings["node"].get("keyframes").is_none());

    fs::write(folder.path().join(".env"), PROTECTED).unwrap();
    let args = [
        "--memory",
        "--switchboard-config",
        "deployment/switchboard.json",
        "serve",
        "--port",
        "0",
    ];
    assert_eq!(anonymous(command(folder.path(), &args)), 401);

    // The variable of `ph-switchboard` selects the same file here.
    let policy = json!({"authorization": {"requireAuthenticatedCaller": true}});
    fs::write(folder.path().join("team.json"), policy.to_string()).unwrap();
    fs::write(
        folder.path().join(".env"),
        "PH_SWITCHBOARD_CONFIG=team.json\n",
    )
    .unwrap();
    let args = ["--memory", "serve", "--port", "0"];
    assert_eq!(anonymous(command(folder.path(), &args)), 401);
}

#[test]
fn a_host_keeps_its_data_when_the_environment_file_names_another_folder() {
    let shell = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let host = export(shell.path());
    let root = project.path().to_str().unwrap();
    fs::write(project.path().join(".env"), "PH_DATA_DIR=other\n").unwrap();
    let args = ["run", &host, "--project", root, "--check"];
    let output = command(shell.path(), &args).output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    assert!(!shell.path().join("other").exists());
    assert!(!project.path().join("other").exists());
}

#[test]
fn no_command_opens_a_pglite_folder() {
    let shell = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let host = export(shell.path());
    let root = project.path().to_str().unwrap();
    // The host of the export keeps its data in this folder.
    let folder = project.path().join(".ph/reactor-storage");
    fs::create_dir_all(folder.join("base")).unwrap();
    fs::write(folder.join("PG_VERSION"), "17\n").unwrap();
    let data = folder.to_str().unwrap();
    for args in [
        &[
            "run",
            &host,
            "--project",
            root,
            "--data-dir",
            data,
            "--check",
        ][..],
        &["--data-dir", data, "list"],
        &["--data-dir", data, "serve", "--port", "0"],
    ] {
        let output = command(shell.path(), args).output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{args:?}");
        assert!(error.contains("PGlite folder"), "{args:?}: {error}");
        assert_eq!(fs::read_dir(&folder).unwrap().count(), 2, "{args:?}");
    }
}
