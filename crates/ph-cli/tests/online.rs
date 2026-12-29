//! Commands and agents beside a running server that has the store.
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, ChildStdout, Command, Output, Stdio},
    sync::mpsc,
};

const TOKEN: &str = "TEAM_TOKEN";

fn command(folder: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-rs"));
    // Nothing of the developer's own environment may decide the result.
    let system = ["PATH", "SystemRoot", "TEMP"];
    let system = system
        .iter()
        .filter_map(|name| Some((name, std::env::var_os(name)?)));
    command
        .current_dir(folder)
        .env_clear()
        .envs(system)
        .args(args);
    command
}
fn error(output: &Output) -> String {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    String::from_utf8(output.stderr.clone()).unwrap()
}
fn json(command: &mut Command) -> Value {
    let output = command.output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    serde_json::from_slice(&output.stdout).unwrap()
}

struct Server {
    child: Child,
    url: String,
    // It stops when nobody can read its output.
    _output: BufReader<ChildStdout>,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Server {
    /// A server whose administrator is the key of its own folder.
    fn start(folder: &Path, settings: Value) -> Self {
        fs::write(folder.join("server.json"), settings.to_string()).unwrap();
        let args = ["--switchboard-config", "server.json", "--data-dir", "data"];
        let args = [&args[..], &["switchboard", "--port", "0"]].concat();
        let mut child = command(folder, &args)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let url = (&mut output).lines().find_map(|line| {
            let line = line.unwrap();
            let (_, rest) = line.split_once("\"http://")?;
            Some(format!("http://{}", rest.split('"').next()?))
        });
        Self {
            child,
            url: url.expect("the server prints its address"),
            _output: output,
        }
    }
    /// End it the way an operator does, so that it gives its leases back.
    fn stop(mut self) {
        let id = self.child.id();
        #[cfg(windows)]
        let asked = fs::File::options()
            .write(true)
            .open(format!(r"\\.\pipe\ph-stop-{id}"));
        #[cfg(not(windows))]
        let asked = Command::new("kill").arg(id.to_string()).status();
        asked.unwrap();
        assert!(self.child.wait().unwrap().success());
    }
    fn token(folder: &Path) -> String {
        let args = ["--data-dir", "data", "identity", "token", "--expiry", "1h"];
        let output = command(folder, &args).output().unwrap();
        assert!(output.status.success());
        let token = String::from_utf8(output.stdout).unwrap();
        format!("Bearer {}", token.trim_end())
    }
}

fn open() -> Value {
    json!({"node":{"examples":true}})
}
/// A new account for this folder, and settings that admit only this account.
fn private(folder: &Path) -> Value {
    let identity = |args: &[&str]| {
        let args = [&["--data-dir", "data", "identity"], args].concat();
        let mut child = command(folder, &args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        // Only one of the two commands reads it.
        let _ = writeln!(child.stdin.take().unwrap(), "a password");
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let created = identity(&["create", "--password-stdin"]);
    // The server then needs no authority on the network for the account.
    identity(&["grant"]);
    json!({"node":{"examples":true},"authorization":{
        "policy":"ADMIN_ONLY",
        "requireAuthenticatedCaller":true,
        "admins":[created["account"]["address"]],
    }})
}

#[test]
fn a_command_without_the_store_names_its_owner_and_the_url() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let server = Server::start(folder, open());
    let owner = format!("Process {}", server.child.id());

    let listed = command(folder, &["--data-dir", "data", "document", "list"]).output();
    let text = error(&listed.unwrap());
    assert!(text.contains(&owner) && text.contains("--url"), "{text}");
    // This server needs no token.
    let there = ["document", "list", "--url", &server.url];
    assert_eq!(json(&mut command(folder, &there)), json!([]));
    // A server cannot do these.
    for line in [
        &["document", "duplicate", "x", "y"][..],
        &["document", "list", "--deleted"],
    ] {
        let args = [&["--data-dir", "data"], line].concat();
        let text = error(&command(folder, &args).output().unwrap());
        assert!(text.contains(&owner) && text.contains("Stop"), "{text}");
    }
}

#[test]
fn the_server_accepts_a_token_made_while_it_runs() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let server = Server::start(folder, private(folder));
    let token = Server::token(folder);
    let list = |args: &[&str], value: &str| {
        let args = [&["document", "list", "--url", &server.url], args].concat();
        command(folder, &args).env(TOKEN, value).output().unwrap()
    };
    let named = ["--token-env", TOKEN];

    assert!(token.starts_with("Bearer "));
    for value in [&token, &token["Bearer ".len()..]] {
        let output = list(&named, value);
        let text = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{text}");
        assert_eq!(output.stdout, b"[]\n");
    }
    let text = error(&list(&[], &token));
    assert!(text.contains("--token-env"), "{text}");
    let text = error(&list(&named, "Bearer wrong"));
    assert!(
        text.contains("refused the token") && !text.contains("wrong"),
        "{text}"
    );
    let text = error(&list(&named, " "));
    assert!(text.contains("no value"), "{text}");
    // A token in the place of the name does not reach the terminal.
    let raw = &token["Bearer ".len()..];
    let text = error(&list(&["--token-env", raw], ""));
    assert!(
        text.contains("not a token") && !text.contains(raw),
        "{text}"
    );
}

#[test]
fn document_commands_change_a_running_server() {
    // Commands with a server must not open a store of this folder.
    let elsewhere = tempfile::tempdir().unwrap();
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let server = Server::start(folder, private(folder));
    let token = Server::token(folder);
    let call = |args: &[&str]| {
        let args = [args, &["--url", &server.url, "--token-env", TOKEN]].concat();
        json(command(elsewhere.path(), &args).env(TOKEN, &token))
    };
    let id = |value: &Value| value["header"]["id"].as_str().unwrap().to_owned();

    let drive = call(&["drive", "create", "Team"]);
    assert_eq!(drive["header"]["name"], "Team");
    let drive = id(&drive);
    let plans = call(&["drive", "mkdir", &drive, "Plans"]);
    let plans = plans["id"].as_str().unwrap();
    let create = [
        "document",
        "create",
        "lab/sprint",
        "Winter",
        "--drive",
        &drive,
    ];
    let sprint = call(&[&create[..], &["--folder", plans]].concat());
    assert_eq!(sprint["header"]["name"], "Winter");
    let sprint = id(&sprint);
    let files = call(&["drive", "list", &drive, "--folder", plans]);
    let file = json!([{"id":sprint,"name":"Winter","driveId":drive,"kind":"file","parentFolder":plans,"documentType":"lab/sprint"}]);
    assert_eq!(files, file);
    let archive = call(&["drive", "mkdir", &drive, "Archive"]);
    let archive = archive["id"].as_str().unwrap();
    let moved = call(&["drive", "move", &drive, &sprint, "--folder", archive]);
    assert_eq!(moved["parentFolder"], archive);
    let renamed = call(&["drive", "rename", &drive, &sprint, "Spring"]);
    assert_eq!(renamed["name"], "Spring");

    let applied = call(&[
        "document",
        "apply",
        &sprint,
        "SET_NAME",
        r#"{"name":"Summer"}"#,
    ]);
    assert_eq!(applied["header"]["name"], "Summer");
    assert_eq!(
        call(&["document", "rename", &sprint, "Autumn"])["header"]["name"],
        "Autumn"
    );
    let got = call(&["document", "get", &sprint]);
    assert_eq!(got["header"]["name"], "Autumn");
    assert!(got["state"]["global"].is_object());
    let goal = call(&[
        "document",
        "apply",
        &sprint,
        "SET_GOAL",
        r#"{"goal":"Ship"}"#,
    ]);
    assert_eq!(goal["state"]["global"]["goal"], "Ship");
    let undone = call(&["document", "undo", &sprint]);
    assert_eq!(undone["state"]["global"]["goal"], "");
    let redone = call(&["document", "redo", &sprint]);
    assert_eq!(redone["state"]["global"]["goal"], "Ship");
    let version = redone["state"]["document"]["version"].to_string();
    let same = call(&["document", "upgrade", &sprint, &version]);
    assert_eq!(same["header"]["revision"], redone["header"]["revision"]);
    let history = call(&["document", "history", &sprint]);
    let names = history
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o["action"]["type"] == "SET_NAME");
    assert!(names.count() >= 4, "{history}");

    let child = call(&["document", "list", "--parent", &drive]);
    assert_eq!(child[0]["id"], sprint);
    assert_eq!(child[0]["documentType"], "lab/sprint");
    let all = call(&["document", "list"]);
    let all = all.as_array().unwrap().iter().map(|header| &header["id"]);
    let all: Vec<_> = all.collect();
    assert!(all.len() == 2 && all.contains(&&json!(sprint)), "{all:?}");
    assert_eq!(
        call(&["drive", "remove", &drive, &sprint]),
        json!({"removed":1})
    );
    assert_eq!(call(&["drive", "add", &drive, &sprint])["name"], "Autumn");
    assert_eq!(
        call(&["document", "delete", &sprint]),
        json!({"deleted":true})
    );
    assert_eq!(
        call(&["document", "list", "--model", "lab/sprint"]),
        json!([])
    );
    assert!(!elsewhere.path().join(".powerhouse").exists());
}

#[test]
fn options_of_the_local_store_do_not_reach_a_server() {
    let folder = tempfile::tempdir().unwrap();
    // Nothing listens there, so an accepted option gives another error.
    let url = "http://127.0.0.1:1";
    for (line, option) in [
        (
            &["document", "create", "lab/sprint", "x", "--protected"][..],
            "--protected",
        ),
        (
            &["document", "create", "lab/sprint", "x", "--version", "1"],
            "--version",
        ),
        (&["document", "list", "--deleted"], "--deleted"),
        (&["document", "apply", "x", "Y", "--group"], "--group"),
        (&["document", "history", "x", "--effective"], "--effective"),
        (
            &["document", "delete", "x", "--cascade-files"],
            "--cascade-files",
        ),
        (&["document", "delete", "x", "--keep-slug"], "--keep-slug"),
        (&["document", "delete", "x", "--branch", "draft"], "main"),
        (&["drive", "copy", "x", "y"], "drive copy"),
        (
            &["drive", "remove", "x", "y", "--delete-files"],
            "--delete-files",
        ),
    ] {
        let args = [line, &["--url", url]].concat();
        let output = command(folder.path(), &args).output();
        let text = error(&output.unwrap());
        assert!(text.contains(option) && text.contains("--url"), "{text}");
    }
}

/// Copies the files of a server that does not run.
fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).unwrap();
        }
    }
}

#[test]
fn the_work_on_a_whole_store_has_the_same_report_on_a_running_server() {
    let elsewhere = tempfile::tempdir().unwrap();
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let mut settings = private(folder);
    settings["server"] = json!({"inspectionAdmin":true});
    settings["analytics"] = json!(true);
    let server = Server::start(folder, settings.clone());
    let token = Server::token(folder);
    let online = |server: &Server, args: &[&str]| {
        let args = [args, &["--url", &server.url, "--token-env", TOKEN]].concat();
        json(command(elsewhere.path(), &args).env(TOKEN, &token))
    };
    for i in 0..5 {
        let name = format!("Sprint {i}");
        online(&server, &["document", "create", "lab/sprint", &name]);
    }
    // The processor reads them.
    for _ in 0..200 {
        let list = online(&server, &["processors", "list"]);
        if list["processors"][0]["lastOrdinal"] == list["head"] {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    server.stop();
    copy(&folder.join("data"), &folder.join("copy"));

    let server = Server::start(folder, settings);
    let offline = |args: &[&str]| {
        let store = ["--switchboard-config", "server.json", "--data-dir", "copy"];
        json(&mut command(folder, &[&store, args].concat()))
    };
    for args in [
        &["doctor"][..],
        &["compact"],
        &["rebuild"],
        &["processors", "list"],
    ] {
        let mut reports = [online(&server, args), offline(args)];
        for report in &mut reports {
            // The files differ in what the server wrote after its start.
            report.as_object_mut().unwrap().remove("bytes");
        }
        assert_eq!(reports[0], reports[1], "{args:?}");
    }
    let last = online(&server, &["maintenance", "status"]);
    assert_eq!(
        (&last["kind"], &last["state"]),
        (&json!("rebuild"), &json!("done"))
    );
    assert_eq!(last["report"], json!({"rebuilt":5}));
    let list = online(&server, &["processors", "list"]);
    let id = list["processors"][0]["processorId"].as_str().unwrap();
    for args in [
        &["processors", "retry", id][..],
        &["processors", "replay", id],
    ] {
        let list = online(&server, args);
        assert_eq!(list["processors"][0]["processorId"], id, "{args:?}");
    }

    // This server has no vault, and only one signing key.
    for (args, reason) in [
        (
            &["workflow", "secrets", "rotate"][..],
            "no encrypted values",
        ),
        (&["identity", "rotate"], "PH_RENOWN_NEXT_PRIVATE_KEY"),
    ] {
        let args = [args, &["--url", &server.url, "--token-env", TOKEN]].concat();
        let output = command(elsewhere.path(), &args).env(TOKEN, &token).output();
        let text = error(&output.unwrap());
        assert!(text.contains(reason), "{text}");
    }

    // Without the token, the server refuses each of them.
    for args in [
        &["doctor"][..],
        &["compact"],
        &["rebuild"],
        &["workflow", "secrets", "rotate"],
        &["identity", "rotate"],
        &["processors", "list"],
        &["maintenance", "status"],
        &["maintenance", "cancel"],
    ] {
        let args = [args, &["--url", &server.url]].concat();
        let text = error(&command(elsewhere.path(), &args).output().unwrap());
        assert!(text.contains("--token-env"), "{text}");
    }
    let text = error(
        &command(folder, &["maintenance", "status"])
            .output()
            .unwrap(),
    );
    assert!(text.contains("--url"), "{text}");
}

/// Reads one HTTP request and answers it.
fn answer(stream: &mut TcpStream, head: &str) -> String {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request = String::new();
    let mut length = 0;
    loop {
        let start = request.len();
        reader.read_line(&mut request).unwrap();
        let line = request[start..].trim().to_ascii_lowercase();
        if let Some(value) = line.strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
        if line.is_empty() {
            break;
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    write!(
        stream,
        "HTTP/1.1 {head}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    request
}

#[test]
fn a_token_goes_only_to_the_address_of_the_caller() {
    let folder = tempfile::tempdir().unwrap();
    let secret = "eyJ0.eyJz.c2ln";
    let run = |url: &str, args: &[&str], proxy: &str| {
        let args = [args, &["--url", url, "--token-env", TOKEN]].concat();
        let mut command = command(folder.path(), &args);
        command
            .env(TOKEN, secret)
            .env("HTTP_PROXY", proxy)
            .env("http_proxy", proxy);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let ping = json!({"jsonrpc":"2.0","id":1,"method":"ping"});
        // Only the bridge reads it.
        let _ = writeln!(child.stdin.take().unwrap(), "{ping}");
        let output = child.wait_with_output().unwrap();
        let text = [output.stdout, output.stderr].concat();
        let text = String::from_utf8(text).unwrap();
        assert!(!text.contains(secret), "{text}");
        text
    };
    for args in [&["document", "list"][..], &["mcp"]] {
        for url in [
            "http://example.org",
            "http://192.0.2.1:4001",
            "http://localhost.example.org",
        ] {
            let text = run(url, args, "");
            assert!(text.contains("https"), "{text}");
        }
        let text = run("https://user:password@example.org", args, "");
        assert!(!text.contains("password"), "{text}");

        // Neither the target of the redirect nor the proxy gets a request.
        let other = TcpListener::bind("127.0.0.1:0").unwrap();
        other.set_nonblocking(true).unwrap();
        let elsewhere = format!("http://{}", other.local_addr().unwrap());
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        let (sender, requests) = mpsc::channel();
        let target = format!("307 Temporary Redirect\r\nLocation: {elsewhere}/");
        std::thread::spawn(move || {
            let mut stream = server.accept().unwrap().0;
            sender.send(answer(&mut stream, &target)).unwrap();
        });
        let text = run(&url, args, &elsewhere);
        assert!(text.contains("redirect"), "{text}");
        let request = requests.recv().unwrap().to_ascii_lowercase();
        let sent = format!("authorization: bearer {}", secret.to_ascii_lowercase());
        assert!(request.contains(&sent), "the server did not get the token");
        let refused = other.accept().unwrap_err();
        assert_eq!(refused.kind(), std::io::ErrorKind::WouldBlock);
    }
}

/// An MCP client that starts the bridge as its stdio server.
struct Agent {
    child: Child,
    output: BufReader<ChildStdout>,
}
impl Drop for Agent {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Agent {
    fn start(folder: &Path, args: &[&str], token: &str) -> Self {
        let args = [&["mcp"], args].concat();
        let mut command = command(folder, &args);
        command
            .env(TOKEN, token)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        Self { child, output }
    }
    fn send(&mut self, line: &str) {
        writeln!(self.child.stdin.as_mut().unwrap(), "{line}").unwrap();
    }
    fn receive(&mut self) -> Value {
        let mut line = String::new();
        self.output.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    }
    fn ask(&mut self, id: &str, method: &str, params: Value) -> Value {
        self.send(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string());
        let answer = self.receive();
        assert_eq!(answer["id"], id, "{answer}");
        answer
    }
    fn hello(&mut self) -> Value {
        let client = json!({"name":"agent","version":"1"});
        let params = json!({"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":client});
        self.ask("hello", "initialize", params)
    }
}

#[test]
fn an_agent_over_stdio_uses_the_documents_of_a_running_server() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let server = Server::start(folder, private(folder));
    let token = Server::token(folder);
    let mut agent = Agent::start(
        folder,
        &["--url", &server.url, "--token-env", TOKEN],
        &token,
    );

    let hello = agent.hello();
    assert_eq!(hello["result"]["protocolVersion"], "2025-06-18");
    // It gets no answer, so the next line answers the next request.
    agent.send(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
    let tools = agent.ask("tools", "tools/list", json!({}));
    let tools = tools["result"]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|tool| tool["name"] == "getDrives"));
    let mut call = |id: &str, name: &str, arguments: Value| {
        let answer = agent.ask(id, "tools/call", json!({"name":name,"arguments":arguments}));
        answer["result"]["structuredContent"].clone()
    };
    let added = call(
        "a",
        "addDrive",
        json!({"driveInput":{"global":{"name":"Team"}}}),
    );
    let id = added["driveId"]
        .as_str()
        .unwrap_or_else(|| panic!("{added}"))
        .to_owned();
    let drives = call("b", "getDrives", json!({}));
    assert_eq!(drives["drives"][0]["id"], id, "{drives}");
    let drive = call("c", "getDocument", json!({"id":id}));
    assert_eq!(drive["document"]["name"], "Team", "{drive}");

    // Later revisions of MCP have no `initialize`.
    let mut agent = Agent::start(
        folder,
        &["--url", &server.url, "--token-env", TOKEN],
        &token,
    );
    let params = json!({"name":"getDrives","arguments":{},"_meta":{
        "io.modelcontextprotocol/protocolVersion":"2026-07-28",
        "io.modelcontextprotocol/clientInfo":{"name":"agent","version":"1"},
        "io.modelcontextprotocol/clientCapabilities":{},
    }});
    let direct = agent.ask("d", "tools/call", params);
    let direct = &direct["result"]["structuredContent"]["drives"][0];
    assert_eq!(direct["id"], id, "{direct}");

    agent.send("not json");
    assert_eq!(agent.receive()["error"]["code"], -32700);
    // The end of the input ends the bridge, and the server continues.
    drop(agent.child.stdin.take());
    assert!(agent.child.wait().unwrap().success());
    let list = [
        "document",
        "list",
        "--url",
        &server.url,
        "--token-env",
        TOKEN,
    ];
    let list = json(command(folder, &list).env(TOKEN, &token));
    assert_eq!(list[0]["id"], id);
}

#[test]
fn an_agent_gets_the_refusal_of_the_server_as_an_answer() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let server = Server::start(folder, private(folder));
    let mut agent = Agent::start(folder, &["--url", &server.url], "");
    let refused = agent.hello();
    let text = refused["error"]["message"].as_str().unwrap();
    assert!(text.contains("--token-env"), "{refused}");
    assert_eq!(refused["error"]["code"], -32000);

    let mut agent = Agent::start(folder, &["--url", "http://127.0.0.1:1"], "");
    let missing = agent.hello();
    let text = missing["error"]["message"].as_str().unwrap();
    assert!(text.contains("no server answers"), "{missing}");

    // It never opens a store or starts a server by itself.
    let text = error(&command(folder, &["mcp"]).output().unwrap());
    assert!(text.contains("--url") && text.contains("ph-mcp"), "{text}");
}

#[test]
fn an_administrator_cleans_up_the_keyframes_of_a_running_server() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let mut settings = private(folder);
    settings["authorization"]["policy"] = json!("DOCUMENT_PERMISSIONS");
    settings["server"] = json!({"inspectionAdmin": true});
    settings["node"]["keyframes"] = json!({"default":{"interval":1,"keep":1}});
    // Another account that the server knows, and that is no administrator.
    let member = tempfile::tempdir().unwrap();
    let member = member.path();
    private(member);
    let args = ["--data-dir", "data", "identity", "credential"];
    let credential = json(&mut command(member, &args)).to_string();
    fs::write(folder.join("member.json"), credential).unwrap();
    let args = ["--data-dir", "data", "identity", "grant", "member.json"];
    assert!(command(folder, &args).output().unwrap().status.success());
    let server = Server::start(folder, settings);
    let token = Server::token(folder);
    let named = ["--url", &server.url, "--token-env", TOKEN];
    let create = [
        &["document", "create", "lab/sprint", "Plan"][..],
        &named[..],
    ]
    .concat();
    let plan = json(command(folder, &create).env(TOKEN, &token));
    let id = plan["header"]["id"].as_str().unwrap();
    for goal in ["a", "b", "c"] {
        let input = json!({ "goal": goal }).to_string();
        let args = ["document", "apply", id, "SET_GOAL", &input];
        json(command(folder, &[&args[..], &named[..]].concat()).env(TOKEN, &token));
    }
    let keyframes = |args: &[&str], token: &str| {
        let args = [&["keyframes"], args, &named].concat();
        command(folder, &args).env(TOKEN, token).output().unwrap()
    };

    // The command and the API give the same answer.
    let preview: Value =
        serde_json::from_slice(&keyframes(&["preview", "--json"], &token).stdout).unwrap();
    assert_eq!(
        (&preview["state"], &preview["dryRun"]),
        (&json!("done"), &json!(true))
    );
    let status = keyframes(&["status", "--json"], &token).stdout;
    let status: Value = serde_json::from_slice(&status).unwrap();
    assert_eq!(status, json!({"run":preview,"reclaim":null}));
    let shown = String::from_utf8(keyframes(&["status"], &token).stdout).unwrap();
    let totals = &preview["totals"];
    for line in [
        "Preview: done, 1 of 1 documents".to_owned(),
        format!("Would remove: {} (", totals["removableRows"]),
        "  lab/sprint (interval 1, keep 1): ".to_owned(),
    ] {
        assert!(shown.contains(&line), "{line}: {shown}");
    }

    for action in ["clean", "reclaim"] {
        let text = error(&keyframes(&[action], &token));
        assert!(text.contains("--yes"), "{text}");
    }
    let cleaned = keyframes(&["clean", "--yes", "--json"], &token);
    let cleaned: Value = serde_json::from_slice(&cleaned.stdout).unwrap();
    assert_eq!(cleaned["dryRun"], false);
    assert_eq!(cleaned["totals"]["removedRows"], totals["removableRows"]);
    let stopped = keyframes(&["cancel"], &token);
    assert!(stopped.status.success());

    let text = error(&keyframes(&["status"], &Server::token(member)));
    assert!(text.contains("one of the administrators"), "{text}");
    let guest = tempfile::tempdir().unwrap();
    let args = ["keyframes", "status", "--url", &server.url];
    let text = error(&command(guest.path(), &args).output().unwrap());
    assert!(text.contains("not signed in"), "{text}");
}

#[test]
fn the_identity_in_a_store_changes_through_the_running_server() {
    let temp = tempfile::tempdir().unwrap();
    let (folder, client) = (temp.path(), tempfile::tempdir().unwrap());
    let mut settings = private(folder);
    let admin = settings["authorization"]["admins"][0].clone();
    settings["node"]["identityStore"] = json!("store");
    settings["node"]["leaseMs"] = json!(1000);
    private(client.path());
    let local = |folder: &Path, args: &[&str]| {
        let data = ["--data-dir", "data", "identity"];
        command(folder, &[&data[..], args].concat())
    };
    let proof = json(&mut local(client.path(), &["credential"]));
    let file = client.path().join("client.json");
    fs::write(&file, proof.to_string()).unwrap();
    let file = file.to_str().unwrap();
    let app = proof["credentialSubject"]["id"].as_str().unwrap();
    let address = proof["issuer"]["ethereumAddress"].as_str().unwrap();

    let server = Server::start(folder, settings);
    // Without the setting, a command must not use or create other files.
    let message = error(&local(folder, &["grant", file]).output().unwrap());
    assert!(message.contains("PH_IDENTITY_STORE"), "{message}");
    assert!(!folder.join("data/credentials.json").exists());

    let set = ["--switchboard-config", "server.json", "--data-dir", "data"];
    let own = |args: &[&str]| command(folder, &[&set[..], &["identity"], args].concat());
    assert_eq!(json(&mut own(&["status"]))["account"]["address"], admin);
    let message = error(&own(&["revoke", address, app]).output().unwrap());
    assert!(message.contains("stop the server first"), "{message}");
    let token = own(&["token", "--expiry", "1h"]).output().unwrap();
    let token = String::from_utf8(token.stdout).unwrap();

    let online = |args: &[&str]| {
        let place = ["--url", &server.url, "--token-env", TOKEN];
        let mut command = command(client.path(), &[&["identity"], args, &place].concat());
        command.env(TOKEN, token.trim());
        command
    };
    let list = json(&mut online(&["accepted"]));
    assert_eq!(list.as_array().unwrap().len(), 1, "{list}");
    let granted = json(&mut online(&["grant", file]));
    assert_eq!(granted["granted"]["appKey"], app, "{granted}");
    let list = json(&mut own(&["accepted"]));
    assert_eq!(list.as_array().unwrap().len(), 2, "{list}");
    let revoked = json(&mut online(&["revoke", address, app]));
    assert_eq!(revoked, json!({"revoked":1}));
    let revoked = json(&mut online(&["revoke", address, app]));
    assert_eq!(revoked, json!({"revoked":0}));

    // What the client may not do, and what only its own folder can do.
    let message = error(&online(&["grant", "--token-env", "OTHER"]).output().unwrap());
    assert!(!message.contains(token.trim()), "{message}");
    let foreign = local(client.path(), &["token"]).output().unwrap();
    let foreign = String::from_utf8(foreign.stdout).unwrap();
    let message = online(&["accepted"]).env(TOKEN, foreign.trim()).output();
    let message = error(&message.unwrap());
    assert!(message.contains("refused the token"), "{message}");
    drop(server);

    // The file `.env` of the server is enough for a command in its folder.
    let env = "PH_IDENTITY_STORE=store\nPH_DATA_DIR=data\nPH_SWITCHBOARD_CONFIG=server.json\n";
    fs::write(folder.join(".env"), env).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    json(&mut command(folder, &["identity", "grant", file]));
    let list = json(&mut command(folder, &["identity", "accepted"]));
    assert_eq!(list.as_array().unwrap().len(), 2, "{list}");
    let status = json(&mut command(folder, &["logout"]));
    assert_eq!(status["mode"], "device");
    assert!(!folder.join("data/member.json").exists());
}

#[test]
fn a_backup_of_an_identity_in_the_store_opens_under_its_own_and_another_key() {
    let (first, own, other) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let run = |folder: &Path, store: &str, args: &[&str]| {
        let mut command = command(folder, &[&["--data-dir", "data"], args].concat());
        json(command.env("PH_IDENTITY_STORE", store))
    };
    private(first.path());
    let accepted = run(first.path(), "store", &["identity", "accepted"]);
    // The first change moves the files.
    run(first.path(), "store", &["identity", "grant"]);
    assert!(!first.path().join("data/member.json").exists());
    let backup = own.path().join("snapshot");
    let backup = backup.to_str().unwrap();
    run(first.path(), "store", &["backup", backup]);

    // Another key gives another key pair, and no account.
    run(other.path(), "file", &["identity", "status"]);
    let restored = run(other.path(), "store", &["restore", backup]);
    assert_eq!(restored["sameIdentity"], false);
    let status = run(other.path(), "store", &["identity", "status"]);
    assert_eq!(status["mode"], "device");
    run(other.path(), "store", &["doctor"]);

    fs::create_dir(own.path().join("data")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let private = fs::Permissions::from_mode(0o700);
        fs::set_permissions(own.path().join("data"), private).unwrap();
    }
    let key = "data/app-key.der";
    fs::copy(first.path().join(key), own.path().join(key)).unwrap();
    let restored = run(own.path(), "store", &["restore", backup]);
    assert_eq!(restored["sameIdentity"], true);
    let status = run(own.path(), "store", &["identity", "status"]);
    assert_eq!(status["account"]["address"], accepted[0]["address"]);
    for folder in [own.path(), other.path()] {
        assert_eq!(run(folder, "store", &["identity", "accepted"]), accepted);
    }
}

#[test]
fn an_account_in_a_variable_stops_a_change_before_it_begins() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    private(folder);
    let run = |args: &[&str]| command(folder, &[&["--data-dir", "data"], args].concat());
    let proof = json(&mut run(&["identity", "credential"])).to_string();
    let key = fs::read(folder.join("data/app-key.der")).unwrap();
    fs::remove_file(folder.join("data/wallet.json")).unwrap();
    // Nothing listens there, so a sign-in that began would fail differently.
    let login = [
        "login",
        "--no-browser",
        "--renown-url",
        "http://127.0.0.1:1",
    ];
    for args in [
        &["identity", "rotate"][..],
        &["identity", "create", "--password-stdin"],
        &login,
    ] {
        let output = run(args).env("PH_ACCOUNT_CREDENTIAL", &proof).output();
        let message = error(&output.unwrap());
        assert!(message.contains("PH_ACCOUNT_CREDENTIAL"), "{message}");
        assert!(!message.contains("proofValue"), "{message}");
    }
    assert_eq!(fs::read(folder.join("data/app-key.der")).unwrap(), key);
    assert!(!folder.join("data/wallet.json").exists());
}

#[test]
fn a_backup_of_a_running_server_restores_into_another_one() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let server = Server::start(folder, private(folder));
    let token = Server::token(folder);
    let there = ["--url", &server.url, "--token-env", TOKEN];
    let run = |args: &[&str]| {
        let mut command = command(folder, args);
        command.env(TOKEN, &token);
        command
    };
    let create = ["document", "create", "lab/sprint", "Kept"];
    json(&mut run(&[&create[..], &there].concat()));

    let saved = json(&mut run(
        &[&["backup", "store.jsonl.gz"][..], &there].concat()
    ));
    assert!(saved["operations"].as_u64().unwrap() > 0, "{saved}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let file = fs::metadata(folder.join("store.jsonl.gz")).unwrap();
        assert_eq!(file.permissions().mode() & 0o777, 0o600);
    }
    let refused = |args: &[&str], reason: &str| {
        let text = error(&run(args).output().unwrap());
        assert!(text.contains(reason), "{text}");
        assert!(!text.contains(&token[7..]), "{text}");
    };
    // It overwrites nothing, neither a file nor the store of a server.
    refused(
        &[&["backup", "store.jsonl.gz"][..], &there].concat(),
        "exists",
    );
    refused(
        &[&["restore", "store.jsonl.gz"][..], &there].concat(),
        "Stop it",
    );
    refused(&["backup", "other", "--url", &server.url], "--token-env");
    let nobody = ["restore", "store.jsonl.gz", "--url", "http://127.0.0.1:1"];
    refused(&nobody, "no answer from http://127.0.0.1:1");
    assert!(!folder.join("other").exists());

    let restore = [
        "restore",
        "store.jsonl.gz",
        "--data-dir",
        "new",
        "--examples",
    ];
    assert_eq!(json(&mut run(&restore))["head"], saved["head"]);
    let list = ["document", "list", "--data-dir", "new"];
    assert_eq!(json(&mut run(&list))[0]["name"], "Kept");
}
