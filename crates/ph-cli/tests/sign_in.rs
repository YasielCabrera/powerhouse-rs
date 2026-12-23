//! Sign in through a Renown service, use a key of the TypeScript tools, and
//! print tokens for scripts.
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ph_runtime::{AppKey, Wallet};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    path::Path,
    process::{Child, ChildStdout, Command, Output, Stdio},
    sync::{Arc, Mutex},
    thread,
};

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
        .args(["--data-dir", "data"])
        .args(args);
    command
}
fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}
fn text(output: Output) -> String {
    assert!(output.status.success(), "{}", stderr(&output));
    String::from_utf8(output.stdout).unwrap()
}
fn ph(folder: &Path, args: &[&str]) -> Value {
    serde_json::from_str(&text(command(folder, args).output().unwrap())).unwrap()
}
fn refused(folder: &Path, args: &[&str]) -> String {
    let output = command(folder, args).output().unwrap();
    assert!(!output.status.success() && output.stdout.is_empty());
    stderr(&output)
}
fn app_key(folder: &Path) -> String {
    let status = ph(folder, &["identity", "status"]);
    status["account"]["appKey"].as_str().unwrap().to_owned()
}

/// How the console page of the fake service ends.
#[derive(Clone)]
enum Page {
    Approve(Value),
    /// The page finishes, but no credential exists.
    Empty(String),
    Deny,
    NeverOpened,
}
/// A Renown service on this computer, and the paths that it was asked for.
fn renown(page: Page) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(Mutex::new(Vec::new()));
    let log = asked.clone();
    thread::spawn(move || {
        let mut polls = 0;
        for socket in listener.incoming() {
            let Ok(mut socket) = socket else { return };
            let mut lines = BufReader::new(socket.try_clone().unwrap()).lines();
            let Some(Ok(first)) = lines.next() else {
                continue;
            };
            let _ = lines.find(|line| line.as_ref().is_ok_and(String::is_empty));
            let path = first.split(' ').nth(1).unwrap().to_owned();
            let ready = |address: &str| json!({"status":"ready","did":format!("did:pkh:eip155:1:{address}")});
            let answer = if path.starts_with("/api/console/session/") {
                polls += 1;
                // The first answers of a real service say the same.
                match (&page, polls) {
                    (Page::NeverOpened, _) | (_, 1) => Some(json!({"status":"pending"})),
                    (Page::Approve(proof), _) => {
                        Some(ready(proof["issuer"]["ethereumAddress"].as_str().unwrap()))
                    }
                    (Page::Empty(address), _) => Some(ready(address)),
                    (Page::Deny, _) => Some(json!({"status":"denied"})),
                }
            } else if let (Page::Approve(proof), true) =
                (&page, path.starts_with("/api/auth/credential?"))
            {
                Some(json!({ "credential": proof }))
            } else {
                None
            };
            log.lock().unwrap().push(path);
            let status = if answer.is_some() {
                "200 OK"
            } else {
                "404 Not Found"
            };
            let body = answer.unwrap_or(json!({"error":"none"})).to_string();
            let _ = write!(
                socket,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, asked)
}
/// The page that the command asks the user to open.
fn page(output: &Output, service: &str) -> String {
    let error = stderr(output);
    let start = format!("{service}/console?session=");
    let line = error.lines().map(str::trim).find(|l| l.starts_with(&start));
    line.unwrap_or_else(|| panic!("no address in {error}"))
        .to_owned()
}

struct Server(Child, String, #[allow(dead_code)] BufReader<ChildStdout>);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Server {
    fn start(folder: &Path, settings: Value) -> Self {
        fs::write(folder.join("server.json"), settings.to_string()).unwrap();
        let args = ["--switchboard-config", "server.json"];
        let mut child = command(
            folder,
            &[&args[..], &["switchboard", "--port", "0"]].concat(),
        )
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let url = (&mut output).lines().find_map(|line| {
            let line = line.unwrap();
            let (_, rest) = line.split_once("\"http://")?;
            Some(format!("http://{}", rest.split('"').next()?))
        });
        Self(child, url.expect("the server prints its address"), output)
    }
    fn status(&self, authorization: Option<String>) -> u16 {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let mut request = reqwest::Client::new()
                .post(format!("{}/graphql", self.1))
                .json(&json!({"query":"{findDocuments(search:{type:\"none\"}){items{id}}}"}));
            if let Some(value) = authorization {
                request = request.header("authorization", value);
            }
            request.send().await.unwrap().status().as_u16()
        })
    }
}

#[test]
fn a_browser_login_gives_tokens_that_a_server_accepts() {
    let folder = tempfile::tempdir().unwrap();
    let (client, host) = (folder.path().join("client"), folder.path().join("host"));
    fs::create_dir(&client).unwrap();
    fs::create_dir(&host).unwrap();
    let did = app_key(&client);
    let wallet = Wallet::create(folder.path().join("wallet.json"), "password").unwrap();
    let proof = wallet.delegate(&did, "test", 1, 7).unwrap();
    let (service, asked) = renown(Page::Approve(proof.clone()));

    // This computer has no browser. The page can be open on another one.
    let args = ["login", "--renown-url", &service, "--timeout", "60"];
    let output = command(&client, &args)
        .env("PATH", folder.path().join("none"))
        .env("BROWSER", "no-such-browser")
        .output()
        .unwrap();
    let url = page(&output, &service);
    assert!(
        stderr(&output).contains("No browser"),
        "{}",
        stderr(&output)
    );
    let result: Value = serde_json::from_str(&text(output)).unwrap();
    assert_eq!(
        (&result["mode"], &result["account"]["appKey"]),
        (&json!("wallet"), &json!(did))
    );
    assert_eq!(result["account"]["address"], wallet.address());

    let query = url.split_once('?').unwrap().1.replace("%3A", ":");
    let session = query.split(['=', '&']).nth(1).unwrap().to_owned();
    assert_eq!(query, format!("session={session}&connect={did}&app={did}"));
    let asked = asked.lock().unwrap().clone();
    assert_eq!(asked[0], format!("/api/console/session/{session}"));
    let stored = ph(&client, &["identity", "credential"]);
    assert_eq!(stored, proof);

    let server = Server::start(
        &host,
        json!({
            "node":{"renown":{"source":"rest","url":service}},
            "authorization":{"policy":"ADMIN_ONLY","admins":[wallet.address()],"requireAuthenticatedCaller":true}
        }),
    );
    assert_eq!(server.status(None), 401);
    let output = command(&client, &["access-token", "--expiry", "1h"])
        .output()
        .unwrap();
    // The details stay out of the output that a script reads.
    for detail in [&did, &wallet.address(), "1 hour"] {
        assert!(stderr(&output).contains(detail), "{detail}");
    }
    let token = text(output);
    let token = token.trim_end();
    assert!(!token.contains([' ', '"', '\n']), "one bare token");
    assert_eq!(server.status(Some(format!("Bearer {token}"))), 200);

    let status = ph(&client, &["login", "--status"]);
    assert_eq!(status["account"]["address"], wallet.address());
    let ended = ph(&client, &["logout"]);
    assert_eq!(
        (&ended["mode"], &ended["account"]["appKey"]),
        (&json!("device"), &json!(did))
    );
    assert!(refused(&client, &["access-token"]).contains("ph-rs login"));
    let shown = text(command(&client, &["login", "--show-did"]).output().unwrap());
    assert_eq!(shown.trim_end(), did);
}

#[test]
fn the_variable_of_typescript_names_the_renown_service() {
    let folder = tempfile::tempdir().unwrap();
    let (service, _) = renown(Page::Deny);
    let output = command(folder.path(), &["login", "--no-browser"])
        .env("PH_CONNECT_RENOWN_URL", &service)
        .output()
        .unwrap();
    page(&output, &service);
    assert!(stderr(&output).contains("denied"), "{}", stderr(&output));
}

#[test]
fn an_unfinished_browser_login_says_why_and_changes_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let before = ph(folder, &["identity", "status"]);
    let address = "0x0000000000000000000000000000000000001234";
    let taken = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    // It accepts connections and never answers.
    let silent = format!("http://{}", taken.local_addr().unwrap());
    for (service, seconds, reason) in [
        (renown(Page::NeverOpened).0, "5", "nobody finished"),
        (silent, "1", "no usable answer"),
        (renown(Page::Deny).0, "60", "denied"),
        (
            renown(Page::Empty(address.into())).0,
            "60",
            "did not approve",
        ),
    ] {
        let args = [
            "login",
            "--no-browser",
            "--timeout",
            seconds,
            "--renown-url",
            &service,
        ];
        let output = command(folder, &args).output().unwrap();
        page(&output, &service);
        assert!(!output.status.success() && output.stdout.is_empty());
        let error = stderr(&output);
        assert!(error.contains(reason), "{reason}: {error}");
        assert!(!error.contains("No browser"), "{error}");
        assert_eq!(ph(folder, &["identity", "status"]), before);
    }
    for bad in [
        "http://renown.example.test",
        "https://a:secret@example.test",
    ] {
        let error = refused(folder, &["login", "--renown-url", bad]);
        assert!(error.contains("https"), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }
}

/// The key file of the TypeScript tools.
fn key_file(path: &Path, key: &AppKey) -> String {
    let secret = URL_SAFE_NO_PAD.encode(key.signing_key().to_bytes());
    let public = key.public_jwk();
    let mut private = public.clone();
    private["d"] = json!(secret);
    private["key_ops"] = json!(["sign"]);
    let pair = json!({"keyPair":{"publicKey":public,"privateKey":private}});
    fs::write(path, serde_json::to_vec_pretty(&pair).unwrap()).unwrap();
    secret
}

#[test]
fn a_key_of_the_typescript_tools_is_imported_only_on_request() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    fs::create_dir(folder.join(".ph")).unwrap();
    let source = folder.join(".ph").join(".keypair.json");
    let key = AppKey::generate();
    let secret = key_file(&source, &key);
    let bytes = fs::read(&source).unwrap();
    let import = ["identity", "import-key", ".ph/.keypair.json"];

    let output = command(folder, &import).output().unwrap();
    assert!(!stderr(&output).contains(&secret));
    let result = text(output);
    assert!(!result.contains(&secret));
    assert_eq!(app_key(folder), key.did());
    // Again, it changes nothing.
    assert_eq!(ph(folder, &import)["replaced"], Value::Null);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let stored = fs::metadata(folder.join("data/app-key.der")).unwrap();
        assert_eq!(stored.permissions().mode() & 0o777, 0o600);
    }

    // The file alone does nothing, and another key is not replaced by accident.
    let other = tempfile::tempdir().unwrap();
    let other = other.path();
    fs::create_dir(other.join(".ph")).unwrap();
    fs::copy(&source, other.join(".ph").join(".keypair.json")).unwrap();
    let own = app_key(other);
    assert_ne!(own, key.did());
    assert!(refused(other, &import).contains("--replace"));
    let replace = [&import[..], &["--replace"]].concat();
    assert!(refused(other, &replace).contains("--abandon-documents"));
    assert_eq!(app_key(other), own);
    ph(other, &["drive", "create", "Workspace"]);
    let result = ph(other, &replace);
    assert_eq!(result["replaced"]["previousAppKey"], own);
    assert_eq!(app_key(other), key.did());

    let folders = fs::read_dir(folder.join(".ph")).unwrap();
    assert_eq!(folders.count(), 1, "no file beside the source");
    assert_eq!(fs::read(&source).unwrap(), bytes);

    let broken = String::from_utf8(bytes).unwrap().replace("P-256", "P-384");
    fs::write(folder.join("broken.json"), broken).unwrap();
    let error = refused(folder, &["identity", "import-key", "broken.json"]);
    assert!(error.contains("holds no P-256 key pair"), "{error}");
    assert!(!error.contains(&secret));
}

#[test]
fn a_token_lasts_as_long_as_its_caller_says_within_the_limit() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    let lasts = |args: &[&str]| {
        let args = [&["identity", "token"], args].concat();
        let token = text(command(folder, &args).output().unwrap());
        let claims = token.split('.').nth(1).unwrap();
        let claims: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(claims).unwrap()).unwrap();
        claims["exp"].as_i64().unwrap() - claims["iat"].as_i64().unwrap()
    };
    let default = lasts(&["--expiry", "600s"]) - 600;
    for (expiry, seconds) in [
        ("1d", 86_400),
        ("24h", 86_400),
        ("90s", 90),
        ("90", 90),
        ("7d", 604_800),
    ] {
        assert_eq!(lasts(&["--expiry", expiry]) - default, seconds, "{expiry}");
    }
    for bad in ["8d", "604801"] {
        let error = refused(folder, &["identity", "token", "--expiry", bad]);
        assert!(error.contains("604800 seconds at most"), "{error}");
    }
    assert_eq!(lasts(&[]) - default, 604_800, "the default of TypeScript");
    for bad in ["", "0", "1w", "1.5h", "-1d", "d", "1ds"] {
        refused(folder, &["identity", "token", &format!("--expiry={bad}")]);
    }
    let settings = json!({"authorization":{"maxTokenSeconds":864_000}});
    fs::write(folder.join("server.json"), settings.to_string()).unwrap();
    let higher = ["--expiry", "8d", "--switchboard-config", "server.json"];
    assert_eq!(lasts(&higher) - default, 691_200);
}
