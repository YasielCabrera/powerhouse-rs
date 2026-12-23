//! Start the real binary in a project folder, as an operator does.
use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const ADMIN: &str = "0x1111111111111111111111111111111111111111";
const CREATE: &str =
    r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;

fn command(folder: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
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
        .envs(env.iter().copied())
        .args(args);
    command
}

struct Server {
    child: Child,
    ready: Value,
}
impl Server {
    fn start(folder: &Path, args: &[&str], env: &[(&str, &str)]) -> Result<Self> {
        Self::start_stored(folder, &[&["--memory"], args].concat(), env)
    }
    /// Keep the documents in the data directory that the settings name.
    fn start_stored(folder: &Path, args: &[&str], env: &[(&str, &str)]) -> Result<Self> {
        let args = [&["--port", "0"], args].concat();
        let mut child = command(folder, &args, env)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().context("stdout")?).read_line(&mut line)?;
        let mut server = Self {
            child,
            ready: Value::Null,
        };
        if line.is_empty() {
            anyhow::bail!("{}", server.log()?);
        }
        server.ready = serde_json::from_str(&line)?;
        Ok(server)
    }
    /// Stop the server and return what it logged.
    fn log(&mut self) -> Result<String> {
        self.child.kill()?;
        let mut text = String::new();
        let mut stderr = self.child.stderr.take().context("stderr")?;
        stderr.read_to_string(&mut text)?;
        Ok(text)
    }
    /// Create a document without credentials. Return the status and whether
    /// the server did it, because GraphQL also reports a refusal with 200.
    async fn create(&self) -> Result<(u16, bool)> {
        let url = self.ready["url"].as_str().context("url")?;
        let request = reqwest::Client::new()
            .post(format!("{url}/graphql"))
            .json(&json!({"query": CREATE}));
        let response = request.send().await?;
        let status = response.status().as_u16();
        let body: Value = response.json().await?;
        Ok((
            status,
            body["data"]["createEmptyDocument"]["id"].is_string(),
        ))
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn check(folder: &Path, args: &[&str], env: &[(&str, &str)]) -> Result<Value> {
    let output = command(folder, &[&["--check"], args].concat(), env).output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(serde_json::from_slice(&output.stdout)?)
}

#[tokio::test]
async fn a_protected_project_folder_never_gives_an_open_server() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let env = folder.path().join(".env");
    let open = (200, true);
    let server = Server::start(folder.path(), &[], &[])?;
    assert_eq!(server.create().await?, open);

    std::fs::write(
        &env,
        format!("AUTH_ENABLED=true\nREQUIRE_AUTHENTICATED_CALLER=true # all\nADMINS={ADMIN}\n"),
    )?;
    let server = Server::start(folder.path(), &[], &[])?;
    assert_eq!(server.create().await?, (401, false));
    let shell = [
        ("AUTH_ENABLED", "false"),
        ("REQUIRE_AUTHENTICATED_CALLER", "false"),
    ];
    let server = Server::start(folder.path(), &[], &shell)?;
    assert_eq!(server.create().await?, open);
    let server = Server::start(folder.path(), &[], &[("PH_NO_DOTENV", "1")])?;
    assert_eq!(server.create().await?, open);

    // The file also carries what only the process environment provides.
    std::fs::write(&env, "PH_SWITCHBOARD_CONFIG=team.json\nLOG_LEVEL=error\n")?;
    let policy = json!({"authorization": {"policy": "ADMIN_ONLY", "admins": [ADMIN]}});
    std::fs::write(folder.path().join("team.json"), policy.to_string())?;
    let mut server = Server::start(folder.path(), &[], &[])?;
    assert!(!server.create().await?.1);
    assert_eq!(server.log()?, "");

    std::fs::remove_file(&env)?;
    let project = folder.path().join("powerhouse.config.json");
    std::fs::write(
        &project,
        json!({"auth": {"enabled": true, "admins": [ADMIN]}, "packages": ["a"]}).to_string(),
    )?;
    let mut server = Server::start(folder.path(), &[], &[])?;
    assert!(!server.create().await?.1);
    let log = server.log()?;
    assert_eq!(log.matches("powerhouse.config.json").count(), 1, "{log}");
    std::fs::write(&project, r#"{"auth": {"enabled": true}"#)?;
    let error = Server::start(folder.path(), &[], &[])
        .err()
        .context("open")?;
    assert!(error.to_string().contains("powerhouse.config.json"));
    Ok(())
}

#[cfg(unix)]
#[test]
fn an_unreadable_environment_file_stops_the_server() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let folder = tempfile::tempdir()?;
    let env = folder.path().join(".env");
    std::fs::write(&env, "AUTH_ENABLED=true\n")?;
    std::fs::set_permissions(&env, std::fs::Permissions::from_mode(0o000))?;
    // The administrator of the machine can read every file.
    if std::fs::read(&env).is_err() {
        let error = check(folder.path(), &["--memory"], &[]).unwrap_err();
        assert!(error.to_string().contains(".env"), "{error}");
    }
    // A secret that is not mounted leaves a link without a target.
    for name in [".env", "powerhouse.config.json"] {
        let folder = tempfile::tempdir()?;
        std::os::unix::fs::symlink("missing", folder.path().join(name))?;
        let error = check(folder.path(), &["--memory"], &[]).unwrap_err();
        assert!(error.to_string().contains(name), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn a_bare_public_domain_reaches_drive_discovery() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let domain = [("PUBLIC_URL", "app.example.org")];
    let server = Server::start(folder.path(), &[], &domain)?;
    let url = server.ready["url"].as_str().context("url")?;
    let client = reqwest::Client::new();
    let created: Value = client
        .post(format!("{url}/graphql"))
        .json(&json!({"query": CREATE}))
        .send()
        .await?
        .json()
        .await?;
    let id = created["data"]["createEmptyDocument"]["id"]
        .as_str()
        .context("drive")?;
    let link = client.get(format!("{url}/d/{id}")).send().await?;
    let body = link.text().await?;
    assert!(body.contains("https://app.example.org/"), "{body}");
    Ok(())
}

#[test]
fn the_configured_key_pair_is_the_identity_of_the_server() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let key = AppKey::generate();
    let mut private = key.public_jwk();
    private["d"] = json!(base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        key.signing_key().to_bytes()
    ));
    let pair = json!({"keyPair": {"publicKey": key.public_jwk(), "privateKey": private}});
    std::fs::write(
        folder.path().join(".env"),
        format!("PH_RENOWN_PRIVATE_KEY='{pair}'\n"),
    )?;
    let status = check(folder.path(), &["--memory"], &[])?;
    assert!(status.to_string().contains(key.did()), "{status}");
    let secret = private["d"].as_str().context("key")?;
    for broken in [
        format!(r#"{{"privateKey":{{"d":"{secret}"}}"#),
        json!({"publicKey": AppKey::generate().public_jwk(), "privateKey": private}).to_string(),
    ] {
        let env = [("PH_RENOWN_PRIVATE_KEY", &*broken)];
        let error = check(folder.path(), &["--memory"], &env).unwrap_err();
        assert!(error.to_string().contains("PH_RENOWN_PRIVATE_KEY"));
        assert!(!error.to_string().contains(secret));
    }
    Ok(())
}

#[tokio::test]
async fn examples_are_opt_in_and_a_store_that_needs_them_says_so() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let status = check(folder.path(), &["--memory"], &[])?;
    let text = status.to_string();
    assert!(text.contains("powerhouse/reactor-drive") && !text.contains("lab/"));
    let status = check(folder.path(), &["--memory", "--examples"], &[])?;
    assert!(status.to_string().contains("lab/sprint"));

    let mut config = Config::default();
    config.node.data_dir = folder.path().join("store");
    config.node.examples = true;
    config.server.port = 0;
    let server = Switchboard::start(config).await?;
    let client = &server.app.runtime.client;
    client.create_named(ph_examples::SPRINT, "Release").await?;
    server.stop().await?;
    let output = command(folder.path(), &["--check", "--data-dir", "store"], &[]).output()?;
    assert!(output.status.success());
    let status: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(
        status["readOnlyModels"],
        json!([{"documentType": "lab/sprint", "version": 1, "documents": 1}])
    );
    let log = String::from_utf8(output.stderr)?;
    assert!(
        log.contains("--examples") && log.contains("lab/sprint"),
        "{log}"
    );
    check(folder.path(), &["--data-dir", "store", "--examples"], &[])?;
    Ok(())
}

/// The two servers differ in the default, so an operator must choose.
#[tokio::test]
async fn default_protection_decides_who_reads_a_document_without_permissions() -> Result<()> {
    for protected in [true, false] {
        let folder = tempfile::tempdir()?;
        let mut config = Config::default();
        config.node.data_dir = folder.path().into();
        config.server.port = 0;
        config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
        config.authorization.protected_by_default = protected;
        let caller = AppKey::generate();
        config.node.credentials()?.grant(
            &Claims {
                address: ADMIN.into(),
                app_key: caller.did().into(),
                network_id: "eip155".into(),
                chain_id: 1,
                expires_at: None,
            },
            None,
        )?;
        let server = Switchboard::start(config).await?;
        let client = &server.app.runtime.client;
        let drive = client
            .create_named(ph_switchboard::sdk::system_models::DRIVE, "Older")
            .await?;
        let token = caller.bearer(ADMIN, "eip155", 1, now(), 60, None)?;
        let query = format!(
            r#"{{document(identifier:"{}"){{document{{name}}}}}}"#,
            drive.header.id
        );
        let answer: Value = reqwest::Client::new()
            .post(format!("{}/graphql", server.url()))
            .header("authorization", token)
            .json(&json!({"query": query}))
            .send()
            .await?
            .json()
            .await?;
        let name = &answer["data"]["document"]["document"]["name"];
        assert_eq!(name == "Older", !protected, "{answer}");
        server.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_missing_settings_file_does_not_open_a_protected_store() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let env = folder.path().join(".env");
    let protected = format!("AUTH_ENABLED=true\nADMINS={ADMIN}\n");
    // A killed server keeps its lease on the store for a moment.
    std::fs::write(
        folder.path().join("server.json"),
        json!({"node": {"dataDir": "data", "leaseMs": 1200}}).to_string(),
    )?;
    let start = |args: &[&str]| {
        let args = [&["--config", "server.json"], args].concat();
        let limit = Instant::now() + Duration::from_secs(20);
        loop {
            match Server::start_stored(folder.path(), &args, &[]) {
                Err(error)
                    if error.to_string().contains("writer lease") && Instant::now() < limit =>
                {
                    std::thread::sleep(Duration::from_millis(200));
                }
                result => return result,
            }
        }
    };
    std::fs::write(&env, &protected)?;
    assert!(!start(&[])?.create().await?.1);

    std::fs::remove_file(&env)?;
    let error = start(&[]).err().context("open")?.to_string();
    assert!(error.contains("--confirm-open"), "{error}");
    assert!(start(&["--confirm-open"])?.create().await?.1);
    // The confirmation counts once, and the store remembers the result.
    assert!(start(&[])?.create().await?.1);
    std::fs::write(&env, &protected)?;
    assert!(!start(&[])?.create().await?.1);
    // A settings file cannot confirm.
    let setting = json!({"authorization": {"confirmOpen": true}});
    assert!(serde_json::from_value::<Config>(setting).is_err());
    Ok(())
}

#[test]
fn a_server_that_no_other_page_can_use_says_so() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let line = "Web pages from another origin cannot use this server";
    for (env, told) in [
        (&[][..], 1),
        (&[("LOG_LEVEL", "warn")], 1),
        (&[("PH_SWITCHBOARD_ORIGINS", "http://localhost:3000")], 0),
        (&[("PH_SWITCHBOARD_ORIGINS", "*")], 0),
    ] {
        let log = Server::start(folder.path(), &[], env)?.log()?;
        assert_eq!(log.matches(line).count(), told, "{log}");
        ensure!(told == 0 || log.contains("PH_SWITCHBOARD_ORIGINS"));
    }
    Ok(())
}

#[test]
fn a_peer_uses_plain_http_only_with_a_permission() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let drive = "0b9e3b7e-2f0f-4c39-8c1f-3a3e6f0a1b2c";
    let file = folder.path().join("settings.json");
    let args = ["--config", file.to_str().context("path")?];
    let start = |peer: Value| {
        fs::write(&file, json!({ "peers": [peer] }).to_string())?;
        check(folder.path(), &[&["--memory"], &args[..]].concat(), &[])
    };
    let peer = |url: &str| json!({ "id": "hub", "url": url, "drive": drive });
    let plain = peer("http://192.0.2.1:4001/graphql/r");
    let error = start(plain.clone()).err().context("accepted plain HTTP")?;
    let error = format!("{error:#}");
    assert!(error.contains("allowInsecureHttp"), "{error}");
    assert!(error.contains("hub"), "{error}");
    let mut permitted = plain;
    permitted["allowInsecureHttp"] = json!(true);
    start(permitted)?;
    let log = Server::start(folder.path(), &args, &[])?.log()?;
    assert!(log.contains("this peer uses plain HTTP"), "{log}");
    start(peer("http://127.0.0.1:4001/graphql/r"))?;
    start(peer("https://hub.example/graphql/r"))?;
    Ok(())
}
