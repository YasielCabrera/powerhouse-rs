//! The service of an installed app, with the environment that the published
//! shell prepares from the `settings.json` of a person.
use anyhow::{Context, Result, bail, ensure};
use ph_packages::archive::{Application, file_digest};
use ph_switchboard::{Config, SERVER_KEYS};
use ph_window::{Service, Stack, environment};
use serde_json::{Value, json};
use std::{env, fs, net::TcpListener, path::Path, process::Command};
use tempfile::TempDir;

const PUBLISHER: &str = "0x1111111111111111111111111111111111111111";
const OTHER: &str = "0x2222222222222222222222222222222222222222";

struct Installed {
    folder: TempDir,
    port: u16,
}
impl Installed {
    fn new(services: Value, sign_in: bool) -> Result<Self> {
        let folder = tempfile::tempdir()?;
        let resources = folder.path().join("resources");
        let site = folder.path().join("site");
        fs::create_dir_all(site.join("__reactor_worker__"))?;
        fs::create_dir(&resources)?;
        fs::write(site.join("index.html"), "Connect")?;
        fs::write(site.join("__reactor_worker__/runtime.wasm"), "wasm")?;
        fs::write(site.join("powerhouse.config.json"), r#"{"connect":{}}"#)?;
        ph_connect::pack(&site, &resources.join("connect.zip"))?;
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let shell = json!({"connectPort": port, "signIn": sign_in});
        fs::write(resources.join("shell.json"), shell.to_string())?;
        fs::write(resources.join("services.json"), services.to_string())?;
        fs::write(folder.path().join("node"), "")?;
        Ok(Self { folder, port })
    }
    /// The folder of the person who uses the app.
    fn root(&self) -> std::path::PathBuf {
        self.folder.path().join("data").join("local")
    }
    async fn start(&self, variables: &[(&str, &str)]) -> Result<Service> {
        let resources = self.folder.path().join("resources");
        let mut app: Application = serde_json::from_value(json!({
            "identifier": "org.example.notes", "productName": "Notes",
            "format": "app", "packages": []
        }))?;
        for name in ["connect.zip", "shell.json", "services.json"] {
            let digest = file_digest(&resources.join(name))?;
            app.resources.insert(name.into(), digest);
        }
        fs::create_dir_all(self.root())?;
        let read = |name: &str| {
            let found = variables.iter().find(|(key, _)| *key == name)?;
            Some(found.1.to_owned())
        };
        let stack = Stack::open(app, resources)?;
        Box::pin(stack.start(&self.root(), self.folder.path().join("node"), &read)).await
    }
}
fn services() -> Value {
    json!({
        "workflowRuntime": true,
        "authorization": {"policy": "ADMIN_ONLY", "admins": [PUBLISHER]}
    })
}

#[tokio::test]
async fn the_settings_of_a_person_reach_the_service() -> Result<()> {
    let app = Installed::new(services(), false)?;
    for (variable, runtime, memory) in [
        (
            ("PH_WORKFLOWS_WORKER_MEMORY_MB", "640"),
            "active",
            Some(640),
        ),
        (("PH_WORKFLOWS_ENABLED", "false"), "disabled", None),
    ] {
        let Service::Node(service) = app.start(&[variable]).await? else {
            bail!("expected local services")
        };
        assert_eq!(service.app.status()["workflowRuntime"], runtime);
        assert_eq!(service.app.config.workflow_limits.worker_memory_mb, memory);
        service.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_environment_cannot_move_or_open_the_app() -> Result<()> {
    let app = Installed::new(services(), false)?;
    let elsewhere = app.folder.path().join("elsewhere");
    let elsewhere = elsewhere.to_str().context("folder")?;
    let hostile = [
        ("PORT", "1"),
        ("PH_SWITCHBOARD_PORT", "2"),
        ("PH_SWITCHBOARD_HOST", "0.0.0.0"),
        ("PH_USER_DATA_DIR", elsewhere),
        ("PH_REACTOR_DATABASE_URL", "postgres://127.0.0.1:1/other"),
        ("DATABASE_URL", "postgres://127.0.0.1:1/other"),
        ("PH_CONNECT_BUNDLE", "other.zip"),
        ("AUTH_ENABLED", "false"),
        ("SKIP_CREDENTIAL_VERIFICATION", "true"),
        ("RENOWN_SOURCE", "other"),
        ("ADMINS", OTHER),
        ("PH_SWITCHBOARD_ADMINS", OTHER),
        // For a server that shares its work with others.
        ("PH_INSTANCES", "many"),
        ("PH_ROLE", "requests"),
        ("PH_IDENTITY_STORE", "store"),
    ];
    let service = app.start(&hostile).await?;
    assert_eq!(service.address(), ([127, 0, 0, 1], app.port).into());
    let Service::Node(service) = service else {
        bail!("expected local services")
    };
    let config = &service.app.config;
    assert_eq!(config.authorization.admins, [PUBLISHER]);
    assert_eq!(
        serde_json::to_value(config.authorization.policy)?,
        "ADMIN_ONLY"
    );
    assert!(config.node.data_dir.starts_with(app.root()));
    assert!(app.root().join(".ph/switchboard/reactor.sqlite3").is_file());
    assert!(!Path::new(elsewhere).exists());
    service.stop().await?;
    Ok(())
}

/// The test starts itself again, because only a new process can have other
/// variables. Each value here would stop a server.
#[tokio::test]
async fn an_app_beside_a_server_uses_its_own_keys() -> Result<()> {
    let keys = SERVER_KEYS.iter().map(|name| (*name, "broken"));
    if env::var_os("PH_RENOWN_PRIVATE_KEY").is_none() {
        let output = Command::new(env::current_exe()?)
            .args(["--exact", "an_app_beside_a_server_uses_its_own_keys"])
            .envs(keys)
            .output()?;
        let text = String::from_utf8_lossy(&output.stdout);
        let errors = String::from_utf8_lossy(&output.stderr);
        ensure!(output.status.success(), "{text}{errors}");
        ensure!(text.contains("1 passed"), "{text}");
        return Ok(());
    }
    let app = Installed::new(services(), false)?;
    let keys: Vec<_> = keys.collect();
    let Service::Node(service) = app.start(&keys).await? else {
        bail!("expected local services")
    };
    assert_eq!(service.app.status()["workflowRuntime"], "active");
    service.stop().await?;
    for name in ["app-key.der", "secrets.key"] {
        let file = app.root().join(".ph/switchboard").join(name);
        assert!(file.is_file(), "missing {name}");
    }
    Ok(())
}

#[tokio::test]
async fn only_the_account_of_the_sign_in_is_the_administrator() -> Result<()> {
    let app = Installed::new(services(), true)?;
    let account = [
        ("ADMINS", OTHER),
        ("PH_SWITCHBOARD_ADMINS", PUBLISHER),
        ("SWITCHBOARD_URL", "http://127.0.0.1:9/graphql/renown"),
    ];
    let Service::Node(service) = app.start(&account).await? else {
        bail!("expected local services")
    };
    let config = &service.app.config;
    assert_eq!(config.authorization.admins, [OTHER]);
    assert!(config.authorization.require_authenticated_caller);
    let renown = config.node.renown.as_ref().context("missing authority")?;
    assert_eq!(renown.url, account[2].1);
    service.stop().await
}

#[test]
fn a_notice_names_each_setting_without_effect() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let file = folder.path().join("settings.json");
    fs::write(
        &file,
        r#"{"memory":{"mainMb":4096,"workflowWorkerMb":512},"registryUrl":"https://registry.example","logLevel":"debug"}"#,
    )?;
    // The shell sets the last three in every app.
    let variables = [
        ("PORT", "1"),
        ("ADMINS", OTHER),
        ("PH_REGISTRY_URL", "https://registry.example"),
        ("SENTRY_TRACING_ENABLED", "true"),
        ("PH_WORKFLOWS_WORKER_MEMORY_MB", "512"),
        ("PH_TELEMETRY", "on"),
        ("PH_MEMORY_TELEMETRY", "on"),
        ("NODE_OPTIONS", "--max-old-space-size=4096"),
    ];
    let read = |name: &str| {
        let found = variables.iter().find(|(key, _)| *key == name)?;
        Some(found.1.to_owned())
    };
    let named = |signed_in| -> Result<Vec<String>> {
        let notices = environment::apply(&mut Config::default(), Some(&file), signed_in, &read)?;
        let first = |text: &String| text.split(' ').next().unwrap_or_default().to_owned();
        Ok(notices.iter().map(first).collect())
    };
    let own = ["memory.mainMb", "registryUrl", "SENTRY_TRACING_ENABLED"];
    assert_eq!(named(true)?, [&["PORT"], &own[..]].concat());
    // Without the sign-in page of the shell, nobody reads this name.
    assert_eq!(named(false)?, [&["PORT", "ADMINS"], &own[..]].concat());
    Ok(())
}

#[test]
fn a_person_can_turn_off_what_the_publisher_turned_on() -> Result<()> {
    let mut config: Config = serde_json::from_value(json!({
        "errorReports": {"dsn": "https://key@reports.example/1"}
    }))?;
    environment::apply(&mut config, None, true, &|name| {
        (name == "PH_NO_TELEMETRY").then(|| "1".into())
    })?;
    assert!(config.error_reports.is_none());
    environment::apply(&mut config, None, true, &|_| None)
        .map(|notices| assert_eq!(notices, Vec::<String>::new()))
}
