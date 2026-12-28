//! Start servers from a project folder, as an operator does.
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::Path,
    process::{Child, ChildStdout, Command, Output, Stdio},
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

struct Server {
    child: Child,
    address: String,
    // The server prints more lines after its address. It stops when nobody can
    // read them, so keep this end open.
    _output: BufReader<ChildStdout>,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Server {
    fn start(mut command: Command) -> Self {
        let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let address = (&mut output).lines().find_map(|line| {
            let line = line.unwrap();
            let (_, rest) = line.split_once("\"http://")?;
            Some(rest.split(['"', '/']).next()?.to_owned())
        });
        Self {
            child,
            address: address.expect("the server prints its address"),
            _output: output,
        }
    }
    /// The JSON file at this path.
    fn read(&self, path: &str) -> Value {
        let address = &self.address;
        let mut stream = TcpStream::connect(address).unwrap();
        // With this version the server sends the file in one piece.
        write!(stream, "GET {path} HTTP/1.0\r\nHost: {address}\r\n\r\n").unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        let (_, body) = answer.split_once("\r\n\r\n").unwrap();
        serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {answer}"))
    }
    /// The whole HTTP answer to a GraphQL request.
    fn ask(&self, authorization: Option<&str>, query: &str) -> String {
        let address = &self.address;
        let body = json!({"query":query}).to_string();
        let header = authorization.map_or(String::new(), |v| format!("Authorization: {v}\r\n"));
        let mut stream = TcpStream::connect(address).unwrap();
        write!(
            stream,
            "POST /graphql HTTP/1.1\r\nHost: {address}\r\n{header}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    }
}

/// The HTTP status of an anonymous GraphQL request to a started server.
fn anonymous(command: Command) -> u16 {
    let answer = Server::start(command).ask(None, "{__typename}");
    answer.split(' ').nth(1).unwrap().parse().unwrap()
}

fn export(folder: &Path) -> String {
    export_with(folder, |_| {})
}
fn export_with(folder: &Path, change: impl FnOnce(&mut Value)) -> String {
    let path = folder.join("host.json");
    let mut export = json!({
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
    change(&mut export["host"]);
    fs::write(&path, export.to_string()).unwrap();
    path.to_str().unwrap().to_owned()
}
/// What a command prints and its messages. The first is empty after an error.
fn outcome(mut command: Command) -> (String, String) {
    let output = command.output().unwrap();
    let message = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(
        output.status.success(),
        !output.stdout.is_empty(),
        "{message}"
    );
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        message,
    )
}

#[test]
fn every_way_to_start_a_server_reads_the_settings_of_the_project() {
    let elsewhere = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let folder = project.path();
    let host = export(elsewhere.path());
    let root = folder.to_str().unwrap();
    let serve = || command(folder, &["--memory", "switchboard", "--port", "0"]);
    let run = || {
        // The project decides, not the folder of the shell.
        let args = ["--memory", "run", &host, "--project", root, "--port", "0"];
        command(elsewhere.path(), &args)
    };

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
        "switchboard",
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
    let args = ["--memory", "switchboard", "--port", "0"];
    assert_eq!(anonymous(command(folder.path(), &args)), 401);
}

const CREATE: &str =
    r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;
const ADMIN: &str = "0x1111111111111111111111111111111111111111";

#[test]
fn a_host_file_decides_who_can_write() {
    let folder = tempfile::tempdir().unwrap();
    let open = export(folder.path());
    let run = |host: &str| {
        let args = ["--memory", "run", host, "--port", "0"];
        command(folder.path(), &args)
    };
    let answer = Server::start(run(&open)).ask(None, CREATE);
    assert!(!answer.contains("errors"), "{answer}");
    let host = export_with(folder.path(), |host| {
        let auth = json!({"enabled": true, "admins": [ADMIN]});
        host["config"]["switchboard"]["auth"] = auth;
    });
    let answer = Server::start(run(&host)).ask(None, CREATE);
    assert!(answer.contains("errors"), "{answer}");

    // An import keeps this policy for a server without the host file.
    let args = ["host", "import", &host, "-o", "deployment"];
    outcome(command(folder.path(), &args));
    let settings = fs::read(folder.path().join("deployment/switchboard.json")).unwrap();
    let settings: Value = serde_json::from_slice(&settings).unwrap();
    assert_eq!(
        settings["authorization"],
        json!({"policy": "ADMIN_ONLY", "admins": [ADMIN]})
    );
}

#[test]
fn a_host_needs_a_sign_in_for_a_network_address() {
    let folder = tempfile::tempdir().unwrap();
    let check = |auth: Value, variables: &[(&str, &str)]| {
        let host = export_with(folder.path(), |host| {
            host["runner"]["host"] = "0.0.0.0".into();
            host["config"]["switchboard"]["auth"] = auth;
        });
        let args = ["--memory", "run", &host, "--check"];
        let mut command = command(folder.path(), &args);
        command.envs(variables.iter().copied());
        let inspected = outcome(self::command(folder.path(), &["host", "inspect", &host]));
        (outcome(command), inspected)
    };
    let ((checked, error), (inspected, message)) = check(json!({}), &[]);
    assert!(
        checked.is_empty() && error.contains("AUTH_ENABLED"),
        "{error}"
    );
    let setting = "config.switchboard.auth.enabled";
    assert!(
        inspected.is_empty() && message.contains(setting),
        "{message}"
    );
    assert!(error.contains(setting) && !error.contains("PH_ALLOW_PUBLIC_OPEN"));
    // This variable is for the server of an operator, not for a host file.
    let allowed = [("PH_ALLOW_PUBLIC_OPEN", "true")];
    let ((checked, error), _) = check(json!({}), &allowed);
    assert!(
        checked.is_empty() && error.contains("auth.enabled"),
        "{error}"
    );
    let auth = json!({"enabled": true, "admins": [ADMIN]});
    let ((checked, error), (inspected, _)) = check(auth, &[]);
    assert!(!checked.is_empty(), "{error}");
    assert!(inspected.contains("0.0.0.0"));
    let ((checked, error), _) = check(json!({}), &[("AUTH_ENABLED", "true"), ("ADMINS", ADMIN)]);
    assert!(!checked.is_empty(), "{error}");
}

#[test]
fn a_host_reads_variables_and_never_prints_them() {
    let folder = tempfile::tempdir().unwrap();
    let host = export_with(folder.path(), |host| {
        host["profile"]["name"] = json!({"$env": "TEAM_NAME"});
        host["reactor"]["drives"][0]["name"] = json!({"$env": "TEAM_NAME"});
        host["config"]["switchboard"]["auth"]["admins"] = json!([{"$env": "TEAM_ADMIN"}]);
    });
    let host = host.as_str();
    let inspect = || command(folder.path(), &["host", "inspect", host]);
    let check = || command(folder.path(), &["--memory", "run", host, "--check"]);
    for command in [inspect(), check()] {
        let (_, error) = outcome(command);
        assert!(
            error.contains("missing declared host variable TEAM_"),
            "{error}"
        );
        assert!(error.contains("--variables"), "{error}");
    }
    let listed = folder.path().join("variables.json");
    fs::write(&listed, json!({"TEAM_ADMIN": "not-an-address"}).to_string()).unwrap();
    for (mut command, named) in [(inspect(), true), (check(), false)] {
        command
            .env("TEAM_NAME", "hunter2-shell")
            .env("TEAM_ADMIN", ADMIN);
        let (text, error) = outcome(command);
        assert!(!text.is_empty(), "{error}");
        assert_eq!(text.contains("${TEAM_NAME}"), named, "{text}");
        for value in ["hunter2-shell", ADMIN] {
            assert!(
                !text.contains(value) && !error.contains(value),
                "{text}{error}"
            );
        }
    }
    // The project's `.env` is part of the environment, and the list wins.
    let text = format!("TEAM_NAME=hunter2-file\nTEAM_ADMIN={ADMIN}\n");
    fs::write(folder.path().join(".env"), text).unwrap();
    for command in [inspect(), check()] {
        let (text, error) = outcome(command);
        assert!(!text.is_empty() && !text.contains("hunter2"), "{error}");
    }
    let mut command = check();
    let (text, error) = outcome({
        command.arg("--variables").arg(&listed);
        command
    });
    assert!(
        text.is_empty() && error.contains("administrator"),
        "{error}"
    );
    assert!(!error.contains("not-an-address"), "{error}");
    for (wrong, named) in [
        (json!({"TEAM_NAME": 123_456}), "TEAM_NAME"),
        (json!("hunter2"), "object"),
    ] {
        fs::write(&listed, wrong.to_string()).unwrap();
        let mut command = inspect();
        command.arg("--variables").arg(&listed);
        let (_, error) = outcome(command);
        assert!(error.contains(named), "{error}");
        assert!(!error.contains("123456") && !error.contains("hunter2"));
    }
    // An address has the slug in another form, and the start prints it too.
    let host = export_with(folder.path(), |host| {
        host["reactor"]["drives"][0]["slug"] = json!({"$env": "SLUG"});
    });
    let run = ["--memory", "run", &host, "--port", "0"];
    for slug in ["hunter2 team", "hunter2"] {
        let (text, error) = outcome({
            let mut inspect = self::command(folder.path(), &["host", "inspect", &host]);
            inspect.env("SLUG", slug);
            inspect
        });
        assert!(text.contains("${SLUG}"), "{error}");
        assert!(!text.contains("hunter2"), "{text}");
    }
    let mut start = self::command(folder.path(), &run);
    let mut start = start
        .env("SLUG", "hunter2")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut output = BufReader::new(start.stdout.take().unwrap());
    output.read_line(&mut line).unwrap();
    let _ = start.kill();
    let _ = start.wait();
    assert!(
        line.contains("${SLUG}") && !line.contains("hunter2"),
        "{line}"
    );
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
        &["--data-dir", data, "document", "list"],
        &["--data-dir", data, "switchboard", "--port", "0"],
    ] {
        let output = command(shell.path(), args).output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{args:?}");
        assert!(error.contains("PGlite folder"), "{args:?}: {error}");
        assert_eq!(fs::read_dir(&folder).unwrap().count(), 2, "{args:?}");
    }
}

/// The source of a model that has only a name.
fn model(id: &str) -> String {
    let name = id.rsplit('/').next().unwrap();
    format!(
        r#"import {{ defineDocumentModel, materialize, ph }} from "document-model";
        const model = defineDocumentModel({{
          id: "{id}", name: "{name}", version: 1, description: "", extension: "note",
          author: {{ name: "Team" }},
          scopes: {{
            global: {{
              schema: ph.object("{name}State", {{ fields: {{ name: ph.String({{ required: true }}) }} }}),
              initialValue: {{ name: "" }},
            }},
            local: {{ schema: null, initialValue: {{}} }},
          }},
        }});
        const naming = model.module("naming", {{
          operations: ({{ global }}) => ({{
            renameNote: global({{
              input: ph.input({{ fields: {{ name: ph.String({{ required: true }}) }} }}),
              reduce(state, input) {{ state.name = input.name; }},
            }}),
          }}),
        }});
        export const Note = materialize(model.version({{ modules: [naming] }}));"#
    )
}

/// A server without the models of its project looks healthy. So a host names
/// each one with the commands that supply it. Follow them literally.
#[test]
fn a_host_names_the_models_and_packages_that_it_does_not_have() {
    // The package needs the npm modules of the checkout.
    let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
    let project = tempfile::tempdir_in(dunce::canonicalize(target).unwrap()).unwrap();
    let project = project.path();
    let write = |file: &str, text: &str| {
        let path = project.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    };
    write("package.json", r#"{"name": "@team/app", "type": "module"}"#);
    write("document-models/todo/index.ts", &model("team/Todo"));
    write("document-models/notes.md", "No model");
    write("document-models/assets/logo.svg", "No model");
    let config = json!({"packages": [{"packageName": "@team/board", "version": "1.0.0"}]});
    write("powerhouse.config.json", &config.to_string());
    let board = json!({"name": "@team/board", "version": "1.0.0", "type": "module", "exports": "./index.js"});
    write("node_modules/@team/board/package.json", &board.to_string());
    write("node_modules/@team/board/index.js", &model("team/Board"));
    let host = export(project);
    let found = |text: &str| {
        let data: Value = serde_json::from_str(text).unwrap();
        let notices = data["notices"].as_array().unwrap().iter();
        let notices = notices.map(|notice| notice.as_str().unwrap().to_owned());
        notices
            .filter(|notice| notice.contains("approved manifest"))
            .collect::<Vec<_>>()
    };

    let check = ["--memory", "run", &host, "--check"];
    let (output, _) = outcome(command(project, &check));
    let missing = found(&output);
    assert_eq!(missing.len(), 2, "{missing:?}");
    assert!(missing[0].contains("model todo"), "{missing:?}");
    assert!(missing[1].contains("@team/board@1.0.0"), "{missing:?}");
    let inspected = outcome(command(project, &["host", "inspect", "host.json"])).0;
    assert_eq!(found(&inspected), missing);

    let start = ["--memory", "run", &host, "--port", "0"];
    let (_, error) = outcome(command(project, &start));
    for notice in &missing {
        assert!(error.contains(notice), "{error}");
    }
    assert!(error.contains("--allow-missing-packages"), "{error}");

    let mut supplied = vec![];
    for notice in &missing {
        let commands: Vec<_> = notice.split('`').skip(1).step_by(2).collect();
        let [.., import, package] = commands[..] else {
            panic!("{notice}")
        };
        let import: Vec<_> = import.split(' ').skip(1).collect();
        let (imported, error) = outcome(command(project, &import));
        assert!(!imported.is_empty(), "{import:?}: {error}");
        supplied.extend(package.split(' '));
        // One is not enough, unless the operator says so.
        let mut some = start.to_vec();
        some.extend(&supplied);
        if supplied.len() < 4 {
            assert!(outcome(command(project, &some)).0.is_empty());
            some.push("--allow-missing-packages");
        }
        Server::start(command(project, &some));
    }
    let mut check = check.to_vec();
    check.extend(supplied);
    let (output, message) = outcome(command(project, &check));
    assert_eq!(found(&output), [""; 0]);
    assert!(!message.contains("no effect"), "{message}");
    let status: Value = serde_json::from_str(&output).unwrap();
    let status = status["switchboard"].to_string();
    assert!(status.contains("team/Todo") && status.contains("team/Board"));
}

/// A host file needs the exporter that the project has installed.
#[test]
fn a_host_is_exported_by_the_packages_of_its_project() {
    let folder = tempfile::tempdir().unwrap();
    let project = folder.path().join("project");
    let write = |path: &Path, text: &str| {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    };
    // The exporter tells which one it is.
    let core = |place: &Path, name: &str| {
        let exports = json!({".": {"import": "./dist/index.mjs", "default": "./dist/index.mjs"}});
        let package = json!({"name": "@powerhousedao/host-core", "exports": exports});
        write(&place.join("package.json"), &package.to_string());
        let source = format!(
            r#"export const exportHost = (project, host) => ({{
                format: "ph-host-export", version: 1, members: {{}}, name: host,
                project: {{ name: "{name}", root: project }},
                host: {{ name: host, runner: {{ module: "@powerhousedao/ph-cli/runners/switchboard" }} }},
            }});"#
        );
        write(&place.join("dist/index.mjs"), &source);
    };
    let cli = |place: &Path| {
        let exports = json!({"./package.json": "./package.json"});
        let package = json!({"name": "@powerhousedao/ph-cli", "exports": exports});
        write(&place.join("package.json"), &package.to_string());
    };
    let export = |arguments: &[&str]| {
        let mut args = vec!["host", "export", "switchboard", "-o", "out.json"];
        args.extend(["--project", "project"].iter().chain(arguments));
        let (output, error) = outcome(command(folder.path(), &args));
        let file = folder.path().join("out.json");
        if output.is_empty() {
            assert!(!file.exists());
            return error;
        }
        let export: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        fs::remove_file(file).unwrap();
        export["project"]["name"].as_str().unwrap().to_owned()
    };
    write(&project.join("package.json"), r#"{"name": "@team/app"}"#);
    let error = export(&[]);
    assert!(error.contains("@powerhousedao/host-core"), "{error}");

    // npm keeps a second version inside the package that needs it.
    let modules = project.join("node_modules/@powerhousedao");
    cli(&modules.join("ph-cli"));
    let nested = modules.join("ph-cli/node_modules/@powerhousedao/host-core");
    core(&nested, "nested");
    assert_eq!(export(&[]), "nested");

    // pnpm links to the package beside its dependencies.
    #[cfg(unix)]
    {
        fs::remove_dir_all(&modules).unwrap();
        let store = project.join("node_modules/.pnpm/ph-cli/node_modules/@powerhousedao");
        cli(&store.join("ph-cli"));
        core(&store.join("host-core"), "linked");
        fs::create_dir(&modules).unwrap();
        std::os::unix::fs::symlink(store.join("ph-cli"), modules.join("ph-cli")).unwrap();
        assert_eq!(export(&[]), "linked");
    }

    // The package of the project itself wins, and a checkout wins over it.
    core(&modules.join("host-core"), "direct");
    assert_eq!(export(&[]), "direct");
    core(
        &folder.path().join("checkout/packages/host-core"),
        "checkout",
    );
    assert_eq!(export(&["--source", "checkout"]), "checkout");
    let error = export(&["--source", "missing"]);
    assert!(error.contains("host-core"), "{error}");

    let run = ["--memory", "run", "switchboard", "--project", "project"];
    let run = [&run[..], &["--check"]].concat();
    let (output, error) = outcome(command(folder.path(), &run));
    let status: Value = serde_json::from_str(&output).expect(&error);
    assert_eq!(status["project"], "direct");
}

/// A server creates its drives, so a host file can only refer to their ids.
#[test]
fn a_site_gets_the_ids_of_the_drives_and_the_plain_value_of_an_escape() {
    let folder = tempfile::tempdir().unwrap();
    let id = json!({"$output": {"host": "api", "path": ["drives", "team", "id"]}});
    let url = json!({"$concat": ["${origin}/d/", id]});
    let member = |module: &str, rest: Value| {
        let mut host = json!({"name": module, "runner": {
            "module": format!("@powerhousedao/ph-cli/runners/{module}"),
        }});
        host.as_object_mut()
            .unwrap()
            .extend(rest.as_object().unwrap().clone());
        host
    };
    let drives = json!({"drives": [{"slug": "team", "name": "Team"}]});
    let config = json!({
        "branding": {"appName": {"$$": "${projectRoot}"}},
        "drives": {"defaultDrives": [{"url": url, "name": "Team"}]},
    });
    let export = json!({
        "format": "ph-host-export", "version": 1, "name": "both",
        "project": {"name": "team", "root": "/project"},
        "host": {
            "name": "both",
            "runner": {"module": "@powerhousedao/host-core/runners/compound"},
            "children": {"api": {"host": "api"}, "web": {"host": "web"}},
        },
        "members": {
            "api": member("switchboard", json!({"reactor": drives})),
            "web": member("connect", json!({"config": config})),
        },
    });
    let write = |name: &str, text: &str| fs::write(folder.path().join(name), text).unwrap();
    write("host.json", &export.to_string());
    let (output, error) = outcome(command(folder.path(), &["host", "inspect", "host.json"]));
    let inspected: Value = serde_json::from_str(&output).expect(&error);

    // A site that was built before the server has its drives.
    fs::create_dir(folder.path().join("site")).unwrap();
    write("site/index.html", "<!doctype html><title>Team</title>");
    write(
        "site/powerhouse.config.json",
        &inspected["connect"].to_string(),
    );
    outcome(command(
        folder.path(),
        &["connect", "pack", "site", "-o", "site.zip"],
    ));
    let run = ["--memory", "run", "host.json", "--connect", "site.zip"];
    let check = [&run[..], &["--check"]].concat();
    let (output, error) = outcome(command(folder.path(), &check));
    assert!(!output.is_empty(), "{error}");

    let start = [&run[..], &["--port", "0"]].concat();
    let server = Server::start(command(folder.path(), &start));
    let site = server.read("/powerhouse.config.json");
    let drive = server.read("/d/team")["id"].as_str().unwrap().to_owned();
    let default = &site["connect"]["drives"]["defaultDrives"][0];
    assert_eq!(default["url"], format!("${{origin}}/d/{drive}"));
    let name = &site["connect"]["branding"]["appName"];
    assert_eq!(*name, "${projectRoot}");
}

/// A host reads the outputs of another one that runs, without a file of them.
/// They also have the drive that the package of a plugin declares.
#[test]
fn a_site_uses_the_outputs_of_a_running_server() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let write = |name: &str, text: &str| fs::write(folder.join(name), text).unwrap();
    let host = |name: &str, runner: Value, config: Value| {
        let export = json!({
            "format": "ph-host-export", "version": 1, "name": name, "members": {},
            "project": {"name": "team", "root": "/project"},
            "host": {"name": name, "runner": runner, "config": config},
        });
        write(&format!("{name}.json"), &export.to_string());
    };
    let module = |name: &str| format!("@powerhousedao/ph-cli/runners/{name}");
    let read = |path: Value| json!({"$output": {"host": "api", "path": path}});
    let site = |slug: &str| {
        let drive = read(json!(["drives", slug, "url"]));
        let config = json!({"drives": {"defaultDrives": [{"url": drive, "name": "Notes"}]}});
        host("web", json!({"module": module("connect")}), config);
    };
    let plugin = r#"export const plugin = {
        name: "notes",
        contributions: { drives: [{ slug: "notes", name: "Notes", projectHash: true }] },
    };"#;
    let mut package = ph_packages::PackageManifest::new("@team/notes");
    write("plugin.mjs", plugin);
    let artifact = ph_packages::Artifact::capture(folder, "plugin.mjs").unwrap();
    package.artifacts.push(artifact);
    package.extensions.push(ph_packages::ExtensionEntry {
        kind: "plugin".into(),
        export: "plugin".into(),
        path: "plugin.mjs".into(),
        options: json!({"module": "@team/notes"}),
    });
    write("powerhouse.json", &json!(package).to_string());
    let plugins = ["@team/notes", "@powerhousedao/switchboard/plugins/mcp"];
    let runner = json!({"module": module("switchboard"), "plugins": plugins});
    host("api", runner, json!({}));
    site("notes");

    let check = |more: &[&str], others: &str| {
        let run = ["run", "web.json", "--connect", "site.zip", "--check"];
        let mut command = command(folder, &[&run[..], more].concat());
        command.env("PH_OUTPUT_DATA_DIRS", others);
        outcome(command)
    };
    let missing = |(output, error): (String, String)| {
        assert!(output.is_empty(), "{output}");
        assert!(error.contains("Start it first: ph-rs run api,"), "{error}");
    };
    missing(check(&[], ""));

    let start = [
        "--memory",
        "--package",
        "powerhouse.json",
        "run",
        "api.json",
    ];
    let start = [&start[..], &["--port", "0", "--user-data", "data"]].concat();
    let mut start = command(folder, &start);
    start.env("MCP_ENABLED", "false");
    let server = Server::start(start);
    let record = fs::read(folder.join("data/.ph/run/api.json")).unwrap();
    let record: Value = serde_json::from_slice(&record).unwrap();
    // The variable of the server wins over its host file.
    assert!(record["outputs"]["endpoints"]["mcp"].is_null(), "{record}");
    let drives = &record["outputs"]["drives"];
    let slugs: Vec<_> = drives.as_object().unwrap().keys().collect();
    assert_eq!(slugs, ["notes", "powerhouse"]);
    let url = drives["notes"]["url"].as_str().unwrap();
    let path = url.split_once("/d/").unwrap().1;
    let id = &server.read(&format!("/d/{path}"))["id"];
    assert_eq!(drives["notes"]["id"], *id);

    // A site that was built for these outputs.
    write(
        "outputs.json",
        &json!({"api": record["outputs"]}).to_string(),
    );
    let inspect = ["host", "inspect", "web.json", "--outputs", "outputs.json"];
    let (output, error) = outcome(command(folder, &inspect));
    let inspected: Value = serde_json::from_str(&output).expect(&error);
    let public = &inspected["connect"];
    assert_eq!(public["connect"]["drives"]["defaultDrives"][0]["url"], url);
    fs::create_dir(folder.join("site")).unwrap();
    write("site/index.html", "<!doctype html><title>Team</title>");
    write("site/powerhouse.config.json", &public.to_string());
    let pack = ["connect", "pack", "site", "-o", "site.zip"];
    outcome(command(folder, &pack));

    missing(check(&[], ""));
    for (more, others) in [(&["--user-data", "data"][..], ""), (&[], "data")] {
        let (output, error) = check(more, others);
        assert!(!output.is_empty(), "{error}");
    }
    // The host reads another address now, and the finished site keeps its own.
    site("powerhouse");
    let (_, error) = check(&[], "data");
    assert!(error.contains("built for other addresses"), "{error}");
    assert!(error.contains("/d/powerhouse"), "{error}");
    // The settings of one deployment can choose another address.
    let run = ["run", "web.json", "--connect", "site.zip", "--check"];
    let mut chosen = command(folder, &[&run[..], &["--user-data", "data"]].concat());
    let settings =
        r#"{"connect":{"drives":{"defaultDrives":[{"url":"https://example.org/d/x"}]}}}"#;
    chosen.env("PH_CONNECT_CONFIG_JSON", settings);
    let (output, error) = outcome(chosen);
    assert!(!output.is_empty(), "{error}");

    // A token names the folder of a host, and the record its name.
    let core = folder.join("node_modules/@powerhousedao/host-core");
    fs::create_dir_all(&core).unwrap();
    let package = json!({"name": "@powerhousedao/host-core", "exports": "./index.mjs"});
    fs::write(core.join("package.json"), package.to_string()).unwrap();
    let exporter = r#"import { readFileSync } from "node:fs";
        export const exportHost = (project, folder) =>
            JSON.parse(readFileSync(`${project}/${folder}.json`, "utf8"));"#;
    fs::write(core.join("index.mjs"), exporter).unwrap();
    fs::copy(folder.join("api.json"), folder.join("backend.json")).unwrap();
    fs::create_dir_all(folder.join("hosts/web")).unwrap();
    write("hosts/web/host.js", "");
    site("notes");
    let web = fs::read_to_string(folder.join("web.json")).unwrap();
    write(
        "web.json",
        &web.replace(r#""host":"api""#, r#""host":"backend""#),
    );
    let run = ["run", "web", "--connect", "site.zip", "--check"];
    let by_folder = [&run[..], &["--user-data", "data"]].concat();
    let (output, error) = outcome(command(folder, &by_folder));
    assert!(!output.is_empty(), "{error}");
    let (_, error) = outcome(command(folder, &run));
    assert!(error.contains("ph-rs run backend"), "{error}");

    site("note");
    let (_, error) = check(&[], "data");
    assert!(
        error.contains("drives.note. At this level is: notes"),
        "{error}"
    );
}

/// The error about workflows without an administrator is a set of instructions.
/// Follow them literally, in an empty folder.
#[test]
fn the_error_about_workflows_leads_to_the_first_run() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let mut settings = json!({"node":{"dataDir":"my data"},"workflows":[{"id":"hello","definition":{
        "trigger":{"id":"start","pieceName":"@powerhousedao/piece-core","pieceVersion":"1","triggerName":"manual"},
        "steps":[],"edges":[]}}]});
    let write = |settings: &Value| {
        fs::write(folder.join("server.json"), settings.to_string()).unwrap();
    };
    write(&settings);
    let args = [
        "--switchboard-config",
        "server.json",
        "switchboard",
        "--port",
        "0",
    ];
    let refused = command(folder, &args).output().unwrap();
    assert!(!refused.status.success());
    let help = String::from_utf8(refused.stderr).unwrap();

    // Each command of the message, without `ph-rs` and the quotes.
    let mut commands = help.lines().filter_map(|line| {
        let rest = line.trim().strip_prefix("ph-rs ")?;
        let parts = rest.split('"').enumerate();
        Some(
            parts
                .flat_map(|(i, part)| match i % 2 {
                    0 => part.split_whitespace().map(str::to_owned).collect(),
                    _ => vec![part.to_owned()],
                })
                .collect::<Vec<_>>(),
        )
    });
    let mut run = |extra: &[&str], input: &str| -> Value {
        let args = commands.next().expect("the next command");
        let args: Vec<_> = args
            .iter()
            .map(String::as_str)
            .chain(extra.to_vec())
            .collect();
        let mut child = command(folder, &args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
        let output = child.wait_with_output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{args:?}: {error}");
        let text = String::from_utf8(output.stdout).unwrap();
        // The token is the only output that is not JSON.
        serde_json::from_str(&text).unwrap_or_else(|_| text.trim_end().into())
    };
    // A test has no terminal for the password.
    let created = run(&["--password-stdin"], "a password\n");
    let admin = created["account"]["address"].as_str().unwrap();
    let granted = run(&[], "");
    assert_eq!(granted["granted"]["address"], admin, "{granted}");
    let access = help
        .lines()
        .find(|line| line.contains("\"authorization\":"));
    let access = access.unwrap().replace("<account.address>", admin);
    let access: Value = serde_json::from_str(&format!("{{{access}}}")).unwrap();
    settings["authorization"] = access["authorization"].clone();
    write(&settings);

    let server = Server::start(command(folder, &args));
    // The server is running, and owns the store.
    let token = format!("Bearer {}", run(&[], "").as_str().unwrap());
    let query = help
        .lines()
        .find(|line| line.contains("mutation {"))
        .unwrap();
    let answer = server.ask(Some(&token), query);
    assert!(answer.contains(r#""status":"SUCCEEDED""#), "{answer}");
    let answer = server.ask(None, query);
    assert!(answer.contains("UNAUTHENTICATED"), "{answer}");
}

#[test]
fn a_host_starts_with_the_verb_that_somebody_types() {
    let folder = tempfile::tempdir().unwrap();
    let host = export_with(folder.path(), |host| {
        host["runner"]["defaultVerb"] = json!("dev");
        host["runner"]["plugins"] = json!([
            {"module": "@powerhousedao/switchboard/plugins/analytics", "verbs": ["serve"]},
            {"module": "studio", "verbs": ["dev"]},
        ]);
    });
    let project = ["--project-name", "team"];
    let serve = ["--memory", "run", &host, "serve", "--port", "0"];
    let server = Server::start(command(folder.path(), &[&serve[..], &project].concat()));
    let ps = command(folder.path(), &[&["ps"], &project[..]].concat())
        .output()
        .unwrap();
    let ps: Value = serde_json::from_slice(&ps.stdout).unwrap();
    assert_eq!(ps["team-switchboard"]["record"]["verb"], "serve", "{ps}");
    drop(server);

    // All folders of a Rust project have the same list.
    let apps = "[package]\nname = \"team\"\n[package.metadata.powerhouse.connect]\n";
    let project = folder.path().join("project");
    fs::create_dir_all(project.join("deploy")).unwrap();
    fs::write(project.join("Cargo.toml"), apps).unwrap();
    let run = ["--memory", "run", &host, "--port", "0"];
    let server = Server::start(command(&project.join("deploy"), &run));
    for place in [project.join("deploy"), project] {
        let ps = command(&place, &["ps"]).output().unwrap();
        let ps: Value = serde_json::from_slice(&ps.stdout).unwrap();
        assert!(ps.get("team-switchboard").is_some(), "{ps}");
    }
    drop(server);

    let check = |verb: &str| {
        let args = ["--memory", "run", &host, verb, "--check"];
        command(folder.path(), &args).output().unwrap()
    };
    let output = check("run");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("runner.defaultVerb has no effect"), "{text}");
    for (verb, instead) in [("dev", "ph-rs dev"), ("migrate", "ph-rs import-server")] {
        let output = check(verb);
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            !output.status.success() && error.contains(instead),
            "{error}"
        );
    }
    let args = ["run", &host, "--format", "dmg"];
    let output = command(folder.path(), &args).output().unwrap();
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("verb build"), "{error}");
}

#[test]
fn a_host_can_give_the_server_to_its_first_account() {
    let folder = tempfile::tempdir().unwrap();
    let check = |auth: Value, extra: &[&str]| {
        let host = export_with(folder.path(), |host| {
            host["config"] = json!({"switchboard": {"auth": auth}});
        });
        let args = [&["run", &host, "--check"], extra].concat();
        let output = command(folder.path(), &args).output().unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        (output.status.success(), error)
    };
    let owner = json!({"enabled": true, "ownerClaim": true});
    let (started, error) = check(owner.clone(), &[]);
    assert!(started, "{error}");
    // The limits of a standalone server stay.
    let (started, error) = check(owner.clone(), &["--memory"]);
    assert!(!started && error.contains("ownerClaim needs"), "{error}");
    let offline = json!({"enabled": true, "ownerClaim": true, "offlineCredentials": true});
    let (started, error) = check(offline, &[]);
    assert!(
        !started && error.contains("remote Renown service"),
        "{error}"
    );

    let host = export_with(folder.path(), |host| {
        host["config"] = json!({"switchboard": {"auth": owner}});
    });
    let args = ["host", "import", &host, "--output", "out"];
    let output = command(folder.path(), &args).output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        output.status.success() && !text.contains("administrator"),
        "{text}"
    );
    let file = fs::read(folder.path().join("out/switchboard.json")).unwrap();
    let settings: Value = serde_json::from_slice(&file).unwrap();
    let access = json!({"policy": "ADMIN_ONLY", "ownerClaim": true});
    assert_eq!(settings["authorization"], access);
}
