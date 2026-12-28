use anyhow::{Context, Result, ensure};
use clap::Parser;
use ph_identity::AuthorizationPolicy;
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Builder, Config, Options, Switchboard};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};

/// As long as the import of the model and of the extensions of a package may
/// take, one after the other.
const PACKAGE_START: Duration = Duration::from_secs(240);

async fn graphql(url: &str, q: &str, auth: Option<&str>) -> Result<Value> {
    let mut r = Client::new()
        .post(format!("{url}/graphql"))
        .json(&json!({"query":q}));
    if let Some(v) = auth {
        r = r.header("authorization", v)
    }
    let answer = r.send().await?;
    let status = answer.error_for_status_ref().map(|_| ());
    let body = answer.text().await?;
    status.with_context(|| format!("{q}: {body}"))?;
    Ok(serde_json::from_str(&body)?)
}

#[test]
fn switchboard_s3_configuration_never_contains_provider_credentials() -> Result<()> {
    let apply = |mut cfg: Config, overrides: &[(&str, &str)]| -> Result<Config> {
        let vars = [
            ("PH_ATTACHMENT_STORAGE", "s3"),
            ("PH_ATTACHMENT_S3_BUCKET", "docs"),
            ("PH_ATTACHMENT_S3_ENDPOINT", "https://s3.example.test/"),
            ("PH_ATTACHMENT_S3_ACCESS_KEY_ID", "test-access-key"),
            ("PH_ATTACHMENT_S3_SECRET_ACCESS_KEY", "test-secret-key"),
            ("PH_ATTACHMENT_S3_REGION", "us-east-1"),
        ];
        cfg.apply_environment(|k| {
            overrides
                .iter()
                .chain(&vars)
                .find(|p| p.0 == k)
                .map(|p| p.1.into())
        })?;
        cfg.validate()?;
        Ok(cfg)
    };
    let parse = |overrides: &[(&str, &str)]| apply(Config::default(), overrides);
    let cfg = parse(&[])?;
    assert_eq!(cfg.attachments.reservation_ttl_seconds, 900);
    assert_eq!(cfg.attachments.download_ttl_seconds, 300);
    let s = cfg.attachments.s3.as_ref().unwrap();
    assert!(!s.force_path_style);
    assert_eq!(s.prefix, "attachments");
    assert_eq!(s.endpoint, "https://s3.example.test");
    for view in [format!("{cfg:?}"), serde_json::to_string(&cfg)?] {
        assert!(!view.contains("test-access-key") && !view.contains("test-secret-key"));
    }
    let cfg = parse(&[
        ("PH_ATTACHMENT_S3_ENDPOINT", "http://[::1]:9009/"),
        ("S3_ATTACHMENT_PREFIX", "myteam/images///"),
        ("PH_ATTACHMENT_S3_FORCE_PATH_STYLE", "true"),
        ("ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS", "111"),
    ])?;
    assert_eq!(cfg.attachments.s3.unwrap().prefix, "myteam/images");
    assert_eq!(cfg.attachments.download_ttl_seconds, 111);
    // The variable for S3 counts only without the general one.
    let general = "ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS";
    let own = ("PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS", "60");
    for (variables, expected) in [
        (vec![own], 60),
        (vec![own, (general, "900")], 900),
        (vec![own, (general, "30")], 30),
        (vec![], 1200),
        // The routes cut it to seven days.
        (vec![(general, "1000000")], 1_000_000),
    ] {
        let mut file = Config::default();
        file.attachments.download_ttl_seconds = 1200;
        let cfg = apply(file, &variables)?;
        let seconds = cfg.attachments.download_ttl_seconds;
        assert_eq!(seconds, expected, "{variables:?}");
    }
    for bad in [
        ("PH_ATTACHMENT_STORAGE", "external"),
        ("PH_ATTACHMENT_S3_ENDPOINT", "http://s3.example.test/"),
        (
            "PH_ATTACHMENT_S3_ENDPOINT",
            "https://user:pass@example.test/",
        ),
        (
            "PH_ATTACHMENT_S3_ENDPOINT",
            "http://localhost.attacker.test/",
        ),
        ("PH_ATTACHMENT_S3_ENDPOINT", "http://127.0.0.1/p?q=1"),
        ("PH_ATTACHMENT_S3_ACCESS_KEY_ID", " "),
        ("PH_ATTACHMENT_S3_SECRET_ACCESS_KEY", "abc "),
        ("S3_ATTACHMENT_PREFIX", "/bad"),
        ("S3_ATTACHMENT_PREFIX", "path/../x"),
        ("S3_ATTACHMENT_PREFIX", "uploads//file"),
        ("S3_ATTACHMENT_PREFIX", "x/%2e"),
        ("PH_ATTACHMENT_S3_BUCKET", "docs@elsewhere"),
        ("PH_ATTACHMENT_S3_FORCE_PATH_STYLE", "1"),
        ("PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS", "604801"),
        ("PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS", "01"),
        ("PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS", "0"),
    ] {
        assert!(parse(&[bad]).is_err(), "{bad:?}");
    }
    Ok(())
}

#[test]
fn switchboard_authentication_environment_is_consistent_across_plugins() -> Result<()> {
    fn parse(pairs: &[(&str, &str)]) -> Result<Config> {
        let mut config = Config::default();
        config
            .apply_environment(|name| pairs.iter().find(|p| p.0 == name).map(|p| p.1.to_owned()))?;
        config.validate()?;
        Ok(config)
    }
    let admin = ("ADMINS", " 0x000000000000000000000000000000000000ABcd, ");
    let enabled = ("AUTH_ENABLED", "true");
    let docs = ("DOCUMENT_PERMISSIONS_ENABLED", "true");
    for fields in [
        vec![enabled],
        vec![docs],
        vec![enabled, admin, ("PH_SWITCHBOARD_AUTH_POLICY", "OPEN")],
        vec![enabled, admin, ("RESOLVE_CALLER_IDENTITY", "false")],
        vec![enabled, admin, ("SKIP_CREDENTIAL_VERIFICATION", "true")],
        vec![("AUTH_ENABLED", "enabled")],
        vec![("PH_PRIVACY_ENABLED", "true")],
        vec![("INSPECTION_ADMIN_ENABLED", "true")],
        vec![
            enabled,
            admin,
            ("PH_PRIVACY_ENABLED", "true"),
            ("PH_PRIVACY_DEADLINE_DAYS", "18446744073709551615"),
        ],
        vec![
            ("PH_SWITCHBOARD_AUTH_POLICY", "ADMIN_ONLY"),
            admin,
            ("AUTH_ENABLED", "false"),
        ],
    ] {
        assert!(parse(&fields).is_err(), "{fields:?}");
    }
    let cfg = parse(&[
        enabled,
        admin,
        ("PUBLIC_URL", "https://example.com/"),
        ("BASE_PATH", "/app/"),
        ("PH_WORKFLOWS_ENABLED", "true"),
        ("PH_PRIVACY_ENABLED", "true"),
        ("PH_PRIVACY_INTERVAL_MS", "3000"),
        ("PH_PRIVACY_PURGE_TIMEOUT_MINUTES", "7"),
        ("PH_PRIVACY_MARKER_GRACE_DAYS", "5"),
        ("PH_PRIVACY_DEADLINE_DAYS", "11"),
        ("INSPECTION_ADMIN_ENABLED", "true"),
    ])?;
    assert_eq!(cfg.authorization.policy, AuthorizationPolicy::AdminOnly);
    assert_eq!(
        cfg.authorization.admins,
        ["0x000000000000000000000000000000000000abcd"]
    );
    assert_eq!(
        cfg.server.public_url.as_deref(),
        Some("https://example.com")
    );
    assert_eq!(cfg.server.prefix, "/app");
    assert!(cfg.server.inspection_admin);
    assert_eq!(cfg.workflow_runtime, Some(true));
    let privacy = cfg.privacy.unwrap();
    assert_eq!(privacy.interval_ms, 3000);
    assert_eq!(privacy.purge_timeout_ms, 420_000);
    assert_eq!(privacy.marker_grace_ms, 5 * 86_400_000);
    assert_eq!(privacy.deadline_ms, 11 * 86_400_000);
    let cfg = parse(&[enabled, admin, docs, ("DEFAULT_PROTECTION", "false")])?;
    assert_eq!(
        cfg.authorization.policy,
        AuthorizationPolicy::DocumentPermissions
    );
    assert!(!cfg.authorization.protected_by_default);
    Ok(())
}

#[test]
fn worker_options_validate_in_files_environment_and_the_actual_server() -> Result<()> {
    let mut cfg: Config =
        serde_json::from_value(json!({"node":{"workers":3,"projectionWorker":true}}))?;
    assert_eq!(cfg.node.workers, Some(3));
    assert!(cfg.node.projection_worker);
    cfg.apply_environment(|k| match k {
        "REACTOR_WORKERS" => Some("auto".into()),
        "REACTOR_PROJECTION_WORKER" => Some("off".into()),
        _ => None,
    })?;
    assert_eq!(cfg.node.workers, None);
    assert!(!cfg.node.projection_worker);
    assert!(
        cfg.apply_environment(|k| (k == "REACTOR_PROJECTION_WORKER").then(|| "unknown".into()))
            .is_err()
    );
    let invalid = Options::try_parse_from(["switchboard", "--workers", "257"])?;
    assert!(invalid.resolve().is_err());
    let temp = tempfile::tempdir()?;
    for (n, flag, expected) in [
        ("0", "--projection-worker=false", 1),
        ("4", "--projection-worker", 4),
    ] {
        let run = std::process::Command::new(env!("CARGO_BIN_EXE_ph-switchboard"))
            .current_dir(temp.path())
            .env("REACTOR_WORKERS", "8")
            .env("REACTOR_PROJECTION_WORKER", "false")
            .args(["--check", "--memory", "--workers", n, flag])
            .output()?;
        ensure!(
            run.status.success(),
            "{}",
            String::from_utf8_lossy(&run.stderr)
        );
        let value: Value = serde_json::from_slice(&run.stdout)?;
        assert_eq!(value["execution"]["executors"], expected);
        assert_eq!(value["execution"]["projectionWorker"], expected == 4);
    }
    Ok(())
}

#[test]
fn config_precedence_strict_parsing_and_binding_policy() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("switchboard.json");
    std::fs::write(
        &path,
        r#"{"server":{"port":4002},"node":{"dataDir":"state"}}"#,
    )?;
    let mut config = Config::load(&path)?;
    assert_eq!(config.server.port, 4002);
    assert_eq!(
        config.node.data_dir,
        dunce::canonicalize(tmp.path())?.join("state")
    );
    config.apply_environment(|k| match k {
        "PORT" => Some("4003".into()),
        "PH_SWITCHBOARD_PORT" => Some("4004".into()),
        _ => None,
    })?;
    assert_eq!(config.server.port, 4004);
    let cli = Options::try_parse_from(["switchboard", "--port", "4005", "--memory"])?;
    assert_eq!(cli.resolve()?.server.port, 4005);
    config.server.host = "0.0.0.0".parse()?;
    assert!(config.validate().is_err());
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    assert!(config.validate().is_err());
    config
        .authorization
        .admins
        .push("0x0000000000000000000000000000000000001234".into());
    config.validate()?;
    assert!(serde_json::from_value::<Config>(json!({"node":{"datDir":"wrong"}})).is_err());
    Ok(())
}

#[tokio::test]
async fn serve_explorer_metrics_persist_permissions_recheck_credentials_and_release_store()
-> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.data_dir = tmp.path().into();
    cfg.server.port = 0;
    cfg.server.prefix = "/project".into();
    cfg.server.origins.push("http://localhost:3000".into());
    cfg.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    cfg.authorization.audience = Some("test".into());
    let app = AppKey::generate();
    let address = "0x0000000000000000000000000000000000001234";
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        network_id: "eip155".into(),
        chain_id: 1,
        expires_at: None,
    };
    let bearer = app.bearer(address, "eip155", 1, now(), 60, Some("test"))?;
    cfg.node.credentials()?.grant(&claims, None)?;
    let sb = Switchboard::start(cfg.clone()).await?;
    let url = sb.url();
    for route in ["ready", "health"] {
        assert_eq!(
            reqwest::get(format!("{url}/{route}")).await?.text().await?,
            "OK"
        );
    }
    let explorer = reqwest::get(format!(
        "{url}/explorer/sprint?query=%3Cscript%3Ebad%3C%2Fscript%3E"
    ))
    .await?
    .text()
    .await?;
    assert!(
        explorer.contains("phPreset")
            && explorer.contains("/project/graphql/sprint")
            && explorer.contains("explorerPlugin")
    );
    assert!(!explorer.contains("<script>bad</script>"));
    let root = graphql(
        &url,
        r#"mutation{Sprint{createDocument(name:"keep",slug:"sample"){id}}}"#,
        Some(&bearer),
    )
    .await?;
    ensure!(root["errors"].is_null(), "{root}");
    let id = root["data"]["Sprint"]["createDocument"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let query = r#"{document(idOrSlug:"sample"){document{id name}}}"#;
    let doc = graphql(&url, query, Some(&bearer)).await?;
    assert_eq!(doc["data"]["document"]["document"]["id"], id);
    assert!(!graphql(&url, query, None).await?.to_string().contains(&id));
    let link = format!("{url}/d/sample");
    let anonymous = reqwest::get(&link).await?;
    assert_eq!(anonymous.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        anonymous.json::<Value>().await?,
        reqwest::get(format!("{url}/d/unknown"))
            .await?
            .json::<Value>()
            .await?
    );
    let client = Client::new();
    let refused = client
        .get(&link)
        .header("authorization", "Bearer malformed")
        .send()
        .await?;
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
    let metadata = client
        .get(&link)
        .header("authorization", &bearer)
        .header("x-forwarded-host", "ignored.invalid")
        .send()
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(metadata["id"], id);
    assert_eq!(metadata["slug"], "sample");
    assert_eq!(metadata["name"], "keep");
    assert_eq!(metadata["graphqlEndpoint"], format!("{url}/graphql/r"));
    assert_eq!(
        reqwest::get(format!("{url}/metrics")).await?.status(),
        StatusCode::FORBIDDEN
    );
    let response = Client::new()
        .get(format!("{url}/ready"))
        .header("origin", "http://localhost:3000")
        .send()
        .await?;
    assert_eq!(
        response.headers()["access-control-allow-origin"],
        "http://localhost:3000"
    );
    let did = sb.app.runtime.key.did().to_owned();
    sb.stop().await?;
    let sb = Switchboard::start(cfg.clone()).await?;
    assert_eq!(sb.app.runtime.key.did(), did);
    assert_eq!(graphql(&sb.url(), query, Some(&bearer)).await?, doc);
    cfg.node.credentials()?.revoke(&claims)?;
    let err = graphql(&sb.url(), query, Some(&bearer)).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<reqwest::Error>().unwrap().status(),
        Some(StatusCode::UNAUTHORIZED)
    );
    sb.stop().await
}

fn planning_package() -> Result<(tempfile::TempDir, PathBuf)> {
    use ph_packages::{Binding, ModelPin};
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let tmp = tempfile::tempdir_in(root.join("target"))?;
    let mut manifest = PackageManifest::new("planning");
    for name in ["sprint.ts", "extensions.ts"] {
        std::fs::copy(root.join("interop").join(name), tmp.path().join(name))?;
        manifest
            .artifacts
            .push(Artifact::capture(tmp.path(), name)?);
    }
    manifest.models.push(Binding::Node {
        path: "sprint.ts".into(),
        export: "Sprint".into(),
        args: vec![],
        provides: vec![ModelPin::new(&ph_examples::sprint()?)?],
    });
    for (kind, export, options) in [
        ("subgraph", "Planning", json!({})),
        ("processor", "countActions", json!({"scopes":["global"]})),
    ] {
        manifest.extensions.push(ExtensionEntry {
            kind: kind.into(),
            path: "extensions.ts".into(),
            export: export.into(),
            options,
        });
    }
    let lock = tmp.path().join("approved.json");
    std::fs::write(&lock, serde_json::to_vec(&manifest)?)?;
    Ok((tmp, lock))
}

#[tokio::test]
async fn one_manifest_loads_typescript_model_subgraph_and_processor_on_rust() -> Result<()> {
    let (_tmp, lock) = planning_package()?;
    let mut cfg = Config::default();
    cfg.node.packages.push(lock);
    cfg.node.examples = false;
    cfg.node.memory = true;
    cfg.server.port = 0;
    let sb = Builder::new(cfg).start().await?;
    let data = graphql(
        &sb.url(),
        r#"mutation{Sprint{createDocument(name:"Team"){id}}}"#,
        None,
    )
    .await?;
    ensure!(data["errors"].is_null(), "{data}");
    let id = data["data"]["Sprint"]["createDocument"]["id"]
        .as_str()
        .unwrap();
    let data = graphql(
        &sb.url(),
        &format!(r#"mutation{{planningSetGoal(id:"{id}",goal:"Plan")}}"#),
        None,
    )
    .await?;
    ensure!(data["data"]["planningSetGoal"] == "Plan", "{data}");
    let checkpoint = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let cp = sb.app.processors[0].checkpoint().await.unwrap();
            if cp.processed > 0 {
                return cp;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(checkpoint.state["count"], 1);
    let metrics = reqwest::get(format!("{}/metrics", sb.url()))
        .await?
        .text()
        .await?;
    assert!(metrics.contains("powerhouse_http_requests_total"));
    sb.stop().await
}

#[tokio::test]
async fn authenticated_package_install_reopens_and_refuses_to_orphan_history() -> Result<()> {
    let (tmp, lock) = planning_package()?;
    let mut cfg = Config::default();
    cfg.node.data_dir = tmp.path().join("data");
    cfg.node.examples = false;
    cfg.server.port = 0;
    // Each activation starts Node. Its first imports can take more than the
    // minute that a request has by default.
    cfg.server.request_seconds = PACKAGE_START.as_secs();
    let mut approved = ph_runtime::Approved::local(&lock);
    approved.version = Some("1.0.0".into());
    approved.registry_url = "https://packages.example.org".into();
    cfg.node.catalog.push(approved);
    cfg.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    let key = AppKey::generate();
    let address = "0x0000000000000000000000000000000000001234";
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        network_id: "eip155".into(),
        chain_id: 1,
        expires_at: None,
    };
    cfg.authorization.admins.push(address.into());
    cfg.node.credentials()?.grant(&claims, None)?;
    let auth = key.bearer(address, "eip155", 1, now(), 3600, None)?;
    let sb = Switchboard::start(cfg.clone()).await?;
    let url = sb.url();
    let install = r#"mutation{Packages{installPackage(name:"planning"){documentModelsLoaded package{name version documentTypes registryUrl installedAt}}}}"#;
    let list = r#"{Packages{installedPackages{name version documentTypes registryUrl installedAt}installedPackage(name:"planning"){name}}}"#;
    let remove = r#"mutation{Packages{uninstallPackage(name:"planning")}}"#;
    let wrong = r#"mutation{Packages{installPackage(name:"planning",registryUrl:"http://localhost:6001/rogue"){documentModelsLoaded}}}"#;
    let refused = graphql(&url, install, None).await?;
    assert!(refused["errors"].is_array(), "{refused}");
    let refused = graphql(&url, wrong, Some(&auth)).await?;
    assert!(refused["errors"].is_array(), "{refused}");
    let current = graphql(&url, list, None).await?;
    assert_eq!(
        current["data"]["Packages"]["installedPackages"],
        json!([]),
        "{current}"
    );
    assert!(sb.app.api.schema("sprint").is_err());
    let original = std::fs::read(tmp.path().join("sprint.ts"))?;
    std::fs::write(
        tmp.path().join("sprint.ts"),
        "throw new Error('should not execute')",
    )?;
    let rejected = graphql(&url, install, Some(&auth)).await?;
    assert!(rejected["errors"].is_array(), "{rejected}");
    assert!(sb.app.api.schema("sprint").is_err());
    assert!(
        sb.app
            .runtime
            .reactor()
            .registry()
            .latest("lab/sprint")
            .is_none()
    );
    std::fs::write(tmp.path().join("sprint.ts"), original)?;
    let data = graphql(&url, install, Some(&auth)).await?;
    assert_eq!(
        data["data"]["Packages"]["installPackage"]["documentModelsLoaded"], 1,
        "{data}"
    );
    assert!(sb.app.api.schema("sprint").is_ok() && sb.app.api.schema("planning").is_ok());
    let listed = graphql(&url, list, None).await?;
    assert_eq!(
        listed["data"]["Packages"]["installedPackages"][0],
        data["data"]["Packages"]["installPackage"]["package"],
        "{listed}"
    );
    let removed = graphql(&url, remove, Some(&auth)).await?;
    assert_eq!(
        removed["data"]["Packages"]["uninstallPackage"], true,
        "{removed}"
    );
    assert!(sb.app.api.schema("sprint").is_err() && sb.app.api.schema("planning").is_err());
    // Leave the request while the package starts, as a client does that
    // disconnects. A request that did not get its turn yet installs nothing,
    // so ask again until one did.
    let identity = sb.app.api.host.authenticate(Some(&auth))?;
    tokio::time::timeout(PACKAGE_START, async {
        while sb.app.api.schema("sprint").is_err() {
            let request = sb.app.api.execute("packages", identity.clone(), install);
            if let Ok(answer) = tokio::time::timeout(Duration::from_millis(20), request).await {
                let answer = answer?;
                ensure!(answer.is_err(), "expected pending activation {answer:?}");
            }
        }
        Ok(())
    })
    .await
    .context("the abandoned install did not finish")??;
    assert!(
        sb.app
            .runtime
            .reactor()
            .registry()
            .latest("lab/sprint")
            .is_some()
    );
    assert!(sb.app.api.schema("planning").is_ok());
    let removed = graphql(&url, remove, Some(&auth)).await?;
    assert_eq!(
        removed["data"]["Packages"]["uninstallPackage"], true,
        "{removed}"
    );
    let (a, b) = tokio::join!(
        graphql(&url, install, Some(&auth)),
        graphql(&url, install, Some(&auth))
    );
    let (a, b) = (a?, b?);
    assert_ne!(a["errors"].is_null(), b["errors"].is_null(), "{a} {b}");
    let record = graphql(&url, list, None).await?;
    let created = graphql(
        &url,
        r#"mutation{Sprint{createDocument(name:"Live"){id}}}"#,
        Some(&auth),
    )
    .await?;
    let id = created["data"]["Sprint"]["createDocument"]["id"]
        .as_str()
        .with_context(|| created.to_string())?;
    let applied = graphql(
        &url,
        &format!(r#"mutation{{planningSetGoal(id:"{id}",goal:"Reopen")}}"#),
        Some(&auth),
    )
    .await?;
    assert_eq!(applied["data"]["planningSetGoal"], "Reopen", "{applied}");
    let timing = "{inspection{processorTiming{processors{lastOrdinal total{live{opsDelivered}replay{opsDelivered}}}}}}";
    let started = std::time::Instant::now();
    loop {
        let info = graphql(&url, timing, Some(&auth)).await?;
        let totals = &info["data"]["inspection"]["processorTiming"]["processors"][0]["total"];
        let delivered = |kind: &str| totals[kind]["opsDelivered"].as_f64().unwrap_or_default();
        if delivered("live") + delivered("replay") > 0. {
            break;
        }
        let waited = started.elapsed();
        ensure!(waited < Duration::from_secs(60), "not processed: {info}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let held = graphql(&url, remove, Some(&auth)).await?;
    assert!(
        held["errors"].to_string().contains("PackageInUseError"),
        "{held}"
    );
    assert!(sb.app.api.schema("planning").is_ok());
    sb.stop().await?;
    let mut unauthorized = cfg.clone();
    unauthorized.node.catalog.clear();
    assert!(Switchboard::start(unauthorized).await.is_err());
    let sb = Switchboard::start(cfg.clone()).await?;
    assert_eq!(graphql(&sb.url(), list, None).await?, record);
    let doc = sb
        .app
        .runtime
        .client
        .read()
        .require(&ph_sdk::DocumentKey::main(id))
        .await?;
    assert_eq!(doc.state["global"]["goal"], "Reopen");
    assert_eq!(
        graphql(&sb.url(), "{planningCount}", Some(&auth)).await?["data"]["planningCount"],
        1
    );
    sb.stop().await
}

#[tokio::test]
async fn licensed_mode_and_caller_floor_validate_config_before_listening() -> Result<()> {
    use ph_switchboard::AccessMode;
    let mut cfg = Config::default();
    cfg.server.port = 0;
    cfg.node.memory = true;
    assert!(
        cfg.apply_environment(|k| (k == "ACCESS").then(|| "members".into()))
            .is_err()
    );
    cfg.apply_environment(|k| (k == "ACCESS").then(|| "licensed".into()))?;
    assert_eq!(cfg.authorization.access.mode, AccessMode::Licensed);
    assert!(cfg.validate().is_err());
    cfg.apply_environment(|k| match k {
        "VETRA_GATE_URL" => Some("https://test.invalid/apps/gate/check".into()),
        "ACCESS_GATE_GRACE_MS" => Some("1200".into()),
        "PH_GATE_CACHE_ENTRIES" => Some("60".into()),
        "REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS" => {
            Some("/graphql/public, /graphql/join".into())
        }
        _ => None,
    })?;
    assert_eq!(cfg.authorization.access.grace_ms, 1200);
    assert_eq!(cfg.authorization.access.cache_entries, 60);
    cfg.authorization.access.gate_token_env = "PH_NO_TOKEN_FOR_THIS_TEST".into();
    cfg.validate()?;
    let result = Switchboard::start(cfg.clone()).await;
    assert!(
        result
            .err()
            .is_some_and(|e| e.to_string().contains("gate token"))
    );
    cfg.authorization.access.mode = AccessMode::Open;
    assert!(cfg.validate().is_err());
    cfg.authorization.require_authenticated_caller = true;
    cfg.validate()?;
    cfg.authorization
        .require_authenticated_caller_exempt_paths
        .push("/graphql/*".into());
    assert!(cfg.validate().is_err());
    Ok(())
}

#[test]
fn typescript_deployment_settings_reach_their_rust_option() -> Result<()> {
    let parse = |pairs: &[(&str, &str)]| -> Result<Config> {
        let mut config = Config::default();
        config
            .apply_environment(|name| pairs.iter().find(|p| p.0 == name).map(|p| p.1.to_owned()))?;
        config.validate()?;
        Ok(config)
    };
    let cfg = parse(&[
        ("REACTOR_DB_POOL_SIZE_HOST", "24"),
        ("REACTOR_DB_ACQUIRE_TIMEOUT_MS", "5000"),
        ("MAX_SKIP_THRESHOLD", "1000"),
        ("PH_JOB_RETENTION_DAYS", "30"),
        ("PH_CHANNEL_RETENTION_DAYS", "365"),
        ("PH_CHANNEL_CACHE_MINUTES", "2"),
        ("PH_STATE_CACHE_MB", "8"),
        ("PH_RECORD_CACHE_MB", "16"),
        ("PH_RENOWN_CACHE_ENTRIES", "50"),
        (
            "PH_KEYFRAMES",
            r#"{"default":{"interval":25},"types":{"lab/sprint":{"keep":2}}}"#,
        ),
        ("DOCUMENT_MODEL_SUBGRAPHS_ENABLED", "false"),
        ("INSPECTION_ENABLED", "false"),
        ("PH_MCP_ALLOW_WRITES", "false"),
        ("HEROKU_APP_DEFAULT_DOMAIN_NAME", "team.example.test"),
        ("RENOWN_URL", "https://renown.example.test"),
        ("CREDENTIAL_VERIFICATION_CACHE_TTL_MS", "1500"),
        ("PH_WORKFLOWS_RUNS_IN_FLIGHT", "12"),
        ("PH_WORKFLOWS_WEBHOOK_TIMEOUT_MS", "9000"),
        ("PH_WORKFLOWS_RUN_RETENTION_DAYS", "Off"),
        ("PH_WORKFLOWS_EGRESS_ALLOW_ADDRESSES", "10.0.0.0/8, ::1"),
    ])?;
    let limits = &cfg.workflow_limits;
    assert_eq!(limits.max_parallel, 12);
    assert_eq!(limits.webhook_timeout.as_secs(), 9);
    assert_eq!(limits.retention_days, None);
    assert_eq!(limits.allow_addresses, ["10.0.0.0/8", "::1"]);
    assert_eq!(cfg.node.postgres_connections, Some(24));
    assert_eq!(cfg.node.postgres_acquire_timeout_ms, Some(5000));
    assert_eq!(cfg.node.max_rewind, Some(1000));
    assert_eq!(cfg.node.job_retention_days, 30);
    assert_eq!(cfg.node.channel_retention_days, 365);
    assert_eq!(cfg.node.channel_cache_minutes, 2);
    assert_eq!(cfg.node.state_cache_mb, 8);
    assert_eq!(cfg.node.record_cache_mb, Some(16));
    let renown = cfg.node.renown.as_ref().context("Renown")?;
    assert_eq!(renown.cache_entries, 50);
    assert_eq!(cfg.node.keyframes.rule("lab/sprint").interval, 25);
    assert!(!cfg.server.model_graphs && !cfg.server.inspection);
    assert!(!cfg.tools().context("MCP")?.writes());
    assert_eq!(
        cfg.server.public_url.as_deref(),
        Some("https://team.example.test")
    );
    let renown = cfg.node.renown.context("Renown")?;
    assert_eq!(
        (renown.url.as_str(), renown.cache_ttl_ms),
        ("https://renown.example.test", 1500)
    );
    // The TypeScript server prefers its Switchboard address over the site.
    let cfg = parse(&[
        ("RENOWN_URL", "https://renown.example.test"),
        (
            "SWITCHBOARD_URL",
            "https://credentials.example.test/graphql",
        ),
    ])?;
    assert_eq!(
        cfg.node.renown.context("Renown")?.url,
        "https://credentials.example.test/graphql"
    );
    for bad in [
        ("REACTOR_DB_POOL_SIZE_HOST", "0"),
        ("REACTOR_DB_POOL_SIZE_HOST", "many"),
        ("MAX_SKIP_THRESHOLD", "-1"),
        ("PH_KEYFRAMES", r#"{"default":{"interval":0}}"#),
        ("PH_KEYFRAMES", "often"),
        ("PH_JOB_RETENTION_DAYS", "never"),
        ("PH_CHANNEL_RETENTION_DAYS", "-1"),
        ("RENOWN_SOURCE", "self"),
        ("PH_WORKFLOWS_POLL_INTERVAL_MS", "5"),
        ("PH_WORKFLOWS_RUN_RETENTION_DAYS", "soon"),
    ] {
        assert!(parse(&[bad]).is_err(), "{bad:?}");
    }
    Ok(())
}

#[tokio::test]
async fn a_refused_channel_has_the_answer_of_typescript() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = Config::default();
    cfg.node.data_dir = tmp.path().into();
    cfg.server.port = 0;
    cfg.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    cfg.authorization.audience = Some("test".into());
    let account = |address: &str| -> Result<String> {
        let app = AppKey::generate();
        let claims = Claims {
            address: address.into(),
            app_key: app.did().into(),
            network_id: "eip155".into(),
            chain_id: 1,
            expires_at: None,
        };
        cfg.node.credentials()?.grant(&claims, None)?;
        Ok(app.bearer(address, "eip155", 1, now(), 60, Some("test"))?)
    };
    let owner = account("0x0000000000000000000000000000000000001234")?;
    let stranger = account("0x0000000000000000000000000000000000005678")?;
    let sb = Switchboard::start(cfg).await?;
    let create = r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;
    let drive = graphql(&sb.url(), create, Some(&owner)).await?;
    let drive = drive["data"]["createEmptyDocument"]["id"].as_str().unwrap();
    let touch = |id: &str| {
        format!(
            r#"mutation{{touchChannel(input:{{id:"{id}",name:"{id}",collectionId:"drive.main.{drive}",filter:{{documentId:[],scope:[],branch:"main"}},sinceTimestampUtcMs:"0"}}){{success}}}}"#
        )
    };
    for caller in [None, Some(stranger.as_str())] {
        let refused = graphql(&sb.url(), &touch("refused"), caller).await?;
        let error = &refused["errors"][0];
        assert_eq!(
            error["message"], "Forbidden: insufficient permissions to read this document",
            "{refused}"
        );
        assert_eq!(error["extensions"]["code"], "FORBIDDEN");
    }
    let accepted = graphql(&sb.url(), &touch("own"), Some(&owner)).await?;
    assert_eq!(accepted["data"]["touchChannel"]["success"], true);
    sb.stop().await
}
