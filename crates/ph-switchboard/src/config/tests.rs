use super::*;
use serde_json::json;
use std::collections::BTreeMap;

const ADMIN: &str = "0x1111111111111111111111111111111111111111";

struct Folder(tempfile::TempDir);
impl Folder {
    fn new(project: Value) -> Self {
        let folder = Self(tempfile::tempdir().unwrap());
        folder.write(project::FILE, project);
        folder
    }
    fn write(&self, name: &str, value: Value) -> PathBuf {
        let path = self.0.path().join(name);
        std::fs::write(&path, value.to_string()).unwrap();
        path
    }
    fn load(&self, file: Option<Value>, pairs: &[(&str, &str)]) -> Result<(Config, Vec<String>)> {
        let file = file
            .map(|value| ConfigFile::read(&self.write("team.json", value)))
            .transpose()?;
        let (mut config, json) = file.map_or_else(Default::default, |f| (f.config, f.json));
        let set = |pointer: &str| json.pointer(pointer).is_some_and(|v| !v.is_null());
        let notices = config.layers(self.0.path(), &set, &|name| lookup(pairs, name))?;
        config.validate()?;
        Ok((config, notices))
    }
}
fn lookup(pairs: &[(&str, &str)], name: &str) -> Option<String> {
    pairs.iter().find(|p| p.0 == name).map(|p| p.1.to_owned())
}
fn environment(pairs: &[(&str, &str)]) -> Result<(Config, Vec<String>)> {
    let mut config = Config::default();
    let notices = config.environment(&|name| lookup(pairs, name))?;
    config.validate()?;
    Ok((config, notices))
}

#[test]
fn the_project_file_is_the_lowest_layer() -> Result<()> {
    let folder = Folder::new(json!({
        "auth": {"enabled": true, "admins": [ADMIN.to_uppercase().replace("0X", "0x")],
                 "renown": {"url": "https://renown.example.test"}},
        "reactor": {"keyframes": {"default": {"interval": 7}}},
        "switchboard": {"port": 5001},
        "workflows": {"enabled": true, "documents": true},
    }));
    let (config, notices) = folder.load(None, &[])?;
    assert_eq!(config.authorization.policy, AuthorizationPolicy::AdminOnly);
    assert_eq!(config.authorization.admins, [ADMIN]);
    assert_eq!(config.server.port, 5001);
    assert_eq!(config.workflow_runtime, Some(true));
    assert!(config.workflow_documents);
    assert_eq!(config.node.keyframes.rule("any/type").interval, 7);
    assert_eq!(
        config.node.renown.unwrap().url,
        "https://renown.example.test"
    );
    assert_eq!(notices, [""; 0]);

    // Each setting of the --config file and of the environment wins alone.
    let other = ADMIN.replace('1', "2");
    let team = json!({
        "server": {"port": 5002},
        "authorization": {"admins": [other]},
        "node": {"keyframes": {"default": {"interval": 8}},
                 "renown": {"source": "rest", "url": "https://team.example.test", "cacheTtlMs": 1}},
        "workflowRuntime": false,
        "workflowDocuments": false,
    });
    let (config, _) = folder.load(Some(team.clone()), &[])?;
    assert_eq!(config.authorization.policy, AuthorizationPolicy::AdminOnly);
    assert_eq!(config.authorization.admins, [other]);
    assert_eq!(config.server.port, 5002);
    assert_eq!(config.workflow_runtime, Some(false));
    assert!(!config.workflow_documents);
    assert_eq!(config.node.keyframes.rule("any/type").interval, 8);
    assert_eq!(config.node.renown.unwrap().url, "https://team.example.test");
    let (config, _) = folder.load(Some(team), &[("ADMINS", ADMIN), ("PORT", "5003")])?;
    assert_eq!(config.authorization.admins, [ADMIN]);
    assert_eq!(config.server.port, 5003);
    let on = ("PH_WORKFLOWS_DOCUMENTS", "true");
    let (config, _) = folder.load(Some(json!({"workflowDocuments": false})), &[on])?;
    assert!(config.workflow_documents);

    // TypeScript merges the Renown keys with their variables one by one.
    let hub = ("SWITCHBOARD_URL", "https://hub.example.test/graphql");
    let (config, _) = folder.load(None, &[hub])?;
    assert_eq!(config.node.renown.unwrap().url, hub.1);

    // An explicit choice of an open server is respected, in every layer.
    let open = json!({"authorization": {"policy": "OPEN"}});
    for (file, pairs) in [
        (Some(open), vec![]),
        (None, vec![("AUTH_ENABLED", "false")]),
        (None, vec![("PH_SWITCHBOARD_AUTH_POLICY", "OPEN")]),
    ] {
        let (config, notices) = folder.load(file, &pairs)?;
        assert_eq!(config.authorization.policy, AuthorizationPolicy::Open);
        assert!(notices.iter().any(|n| n.contains("auth.enabled")));
    }
    Ok(())
}

#[test]
fn a_project_policy_that_cannot_apply_stops_the_server() {
    let admins = json!([ADMIN]);
    for (value, expected) in [
        (json!({"auth": {"enabled": true}}), "auth.admins"),
        (json!({"auth": {"enabled": "true"}}), "auth.enabled"),
        (json!({"auth": {"admins": ADMIN}}), "auth.admins"),
        (json!({"auth": []}), "auth"),
        (
            json!({"workflows": {"documents": "yes"}}),
            "workflows.documents",
        ),
        (
            json!({"auth": {"enabled": true, "admins": admins, "renown": {"source": "self"}}}),
            "auth.renown.source",
        ),
        (
            json!({"reactor": {"keyframes": {"default": {"interval": 0}}}}),
            "reactor.keyframes",
        ),
        (json!([]), project::FILE),
    ] {
        let error = format!("{:#}", Folder::new(value).load(None, &[]).err().unwrap());
        assert!(
            error.contains(expected) && error.contains(project::FILE),
            "{error}"
        );
    }
    let folder = Folder::new(json!({}));
    let text = r#"{"auth": {"enabled": true, "token": "do-not-show" oops}"#;
    std::fs::write(folder.0.path().join(project::FILE), text).unwrap();
    let error = format!("{:#}", folder.load(None, &[]).err().unwrap());
    assert!(error.contains(project::FILE) && !error.contains("do-not-show"));
}

#[test]
fn unused_project_keys_share_one_warning_without_values() -> Result<()> {
    let folder = Folder::new(json!({
        "documentModelsDir": "./document-models",
        "studio": {"port": 3000},
        "packages": [{"packageName": "@example/private"}],
        "packageRegistryUrl": "https://registry.example.test",
        "auth": {"enabled": false, "admins": []},
        "switchboard": {"database": {"url": "postgres://secret"}},
        "workflows": {"oauthApps": []},
        "ai": {"demoKeyFile": "demo.key"},
    }));
    let (_, notices) = folder.load(None, &[])?;
    let [notice] = &notices[..] else {
        panic!("{notices:?}")
    };
    assert!(
        notice.contains(
            "ai.demoKeyFile, switchboard.database, workflows.oauthApps, packageRegistryUrl, packages."
        ),
        "{notice}"
    );
    assert!(!notice.contains("secret") && !notice.contains("studio"));
    let gateway = json!({"ai": {"defaultModel": "example/model"}});
    let (config, _) = folder.load(Some(gateway), &[])?;
    assert_eq!(
        config.ai.unwrap().demo_key_file,
        Some(folder.0.path().join("demo.key"))
    );
    Ok(())
}

#[test]
fn an_installed_package_of_the_project_needs_no_warning() -> Result<()> {
    let named = |names: &[&str]| {
        let packages: Vec<_> = names.iter().map(|n| json!({"packageName": n})).collect();
        Folder::new(json!({"packages": packages, "packageRegistryUrl": "https://npm.test"}))
    };
    let approve = |folder: &Folder| -> Result<()> {
        let packages = folder.0.path().join("ph-packages");
        std::fs::create_dir(&packages)?;
        let manifest = ph_packages::PackageManifest::new("@team/one");
        std::fs::write(packages.join("one.json"), serde_json::to_vec(&manifest)?)?;
        let catalog = json!({"packages": ["one.json"]});
        Ok(std::fs::write(
            packages.join("catalog.json"),
            catalog.to_string(),
        )?)
    };
    for (names, expected) in [(&["@team/one"][..], 0), (&["@team/one", "@team/two"], 1)] {
        let folder = named(names);
        assert_eq!(folder.load(None, &[])?.1.len(), 1, "nothing is approved");
        approve(&folder)?;
        assert_eq!(folder.load(None, &[])?.1.len(), expected, "{names:?}");
    }
    assert_eq!(named(&[]).load(None, &[])?.1.len(), 0);
    Ok(())
}

#[test]
fn an_unset_default_protection_is_reported() -> Result<()> {
    let folder = Folder::new(json!({}));
    let docs = [
        ("AUTH_ENABLED", "true"),
        ("DOCUMENT_PERMISSIONS_ENABLED", "true"),
        ("DEFAULT_PROTECTION", "false"),
    ];
    let warned = |file: Option<Value>, pairs: &[(&str, &str)]| -> Result<bool> {
        let (_, notices) = folder.load(file, pairs)?;
        Ok(notices.iter().any(|n| n.starts_with("DEFAULT_PROTECTION")))
    };
    assert!(warned(None, &docs[..2])?);
    assert!(!warned(None, &docs)?);
    assert!(!warned(
        None,
        &[("DEFAULT_PROTECTION", "true"), docs[0], docs[1]]
    )?);
    let policy = json!({"authorization": {"policy": "DOCUMENT_PERMISSIONS"}});
    assert!(warned(Some(policy), &docs[..1])?);
    let chosen = json!({"authorization": {"protectedByDefault": true}});
    assert!(!warned(Some(chosen), &docs[..2])?);
    assert!(!warned(None, &[docs[0], ("ADMINS", ADMIN)])?);
    Ok(())
}

#[test]
fn a_public_url_needs_no_scheme() -> Result<()> {
    for (name, value, expected) in [
        ("PUBLIC_URL", "app.example.org", "https://app.example.org"),
        (
            "PUBLIC_URL",
            "app.example.org:8443/",
            "https://app.example.org:8443",
        ),
        (
            "PUBLIC_URL",
            "http://localhost:4001",
            "http://localhost:4001",
        ),
        (
            "HEROKU_APP_DEFAULT_DOMAIN_NAME",
            "app.example.org",
            "https://app.example.org",
        ),
    ] {
        let (config, _) = environment(&[(name, value)])?;
        assert_eq!(config.server.public_url.as_deref(), Some(expected));
    }
    for value in ["not a domain", "https://user:private@host", "host/path"] {
        let error = format!("{:#}", environment(&[("PUBLIC_URL", value)]).err().unwrap());
        assert!(
            error.contains("PUBLIC_URL") && !error.contains("private"),
            "{error}"
        );
    }
    let folder = Folder::new(json!({}));
    let file = json!({"server": {"publicUrl": "app.example.org"}});
    let (config, _) = folder.load(Some(file), &[])?;
    assert_eq!(
        config.server.public_url.as_deref(),
        Some("https://app.example.org")
    );
    Ok(())
}

#[test]
fn a_server_offers_examples_only_on_request() -> Result<()> {
    assert!(!Config::default().node.examples);
    let parse = |value: Value| serde_json::from_value::<Config>(value);
    assert!(!parse(json!({"node": {"memory": true}}))?.node.examples);
    assert!(parse(json!({"node": {"examples": true}}))?.node.examples);
    let folder = Folder::new(json!({}));
    let runtime = |value| ConfigFile::read_node(&folder.write("runtime.json", value));
    assert!(!runtime(json!({"memory": true}))?.config.node.examples);
    assert!(runtime(json!({"examples": true}))?.config.node.examples);
    let options = |flags: &[&str]| Options::try_parse_from([&["server"], flags].concat());
    assert!(options(&["--examples"])?.resolve()?.node.examples);
    assert!(options(&["--examples", "--no-examples"]).is_err());
    Ok(())
}

#[test]
fn trusted_pages_and_names_come_from_the_file_or_the_environment() -> Result<()> {
    let folder = Folder::new(json!({}));
    let file = json!({"server": {
        "origins": ["https://app.example.org"], "allowedHosts": ["a.example.org"],
    }});
    let (config, _) = folder.load(Some(file.clone()), &[])?;
    assert_eq!(config.server.origins, ["https://app.example.org"]);
    assert_eq!(config.server.allowed_hosts, ["a.example.org"]);
    let pairs = [
        (
            "PH_SWITCHBOARD_ORIGINS",
            "http://localhost:3000, https://b.example.org/,",
        ),
        ("PH_SWITCHBOARD_ALLOWED_HOSTS", "b.example.org:4001"),
    ];
    let (config, _) = folder.load(Some(file), &pairs)?;
    let origins = ["http://localhost:3000", "https://b.example.org/"];
    assert_eq!(config.server.origins, origins);
    assert_eq!(config.server.allowed_hosts, ["b.example.org:4001"]);
    environment(&[
        ("PH_SWITCHBOARD_ORIGINS", "*"),
        ("PH_SWITCHBOARD_ALLOWED_HOSTS", "*"),
    ])?;
    for (name, value, setting) in [
        (pairs[0].0, "app.example.org", "server.origins"),
        (pairs[0].0, "https://a.example.org/x", "server.origins"),
        (pairs[0].0, "https://*.example.org", "server.origins"),
        (pairs[1].0, "https://a.example.org", "server.allowedHosts"),
    ] {
        let error = format!("{:#}", environment(&[(name, value)]).err().unwrap());
        assert!(error.contains(setting) && error.contains(value), "{error}");
    }
    Ok(())
}

#[test]
fn mcp_is_on_and_writes_only_on_loopback() -> Result<()> {
    let folder = Folder::new(json!({}));
    let remote = [
        ("PH_SWITCHBOARD_HOST", "0.0.0.0"),
        ("AUTH_ENABLED", "true"),
        ("PH_SWITCHBOARD_ADMINS", ADMIN),
    ];
    // None is off. Otherwise: whether tools write, and whether they delete.
    let tools = |file: Value, pairs: &[(&str, &str)]| -> Result<_> {
        let (config, notices) = folder.load(Some(file), pairs)?;
        let saved: Config = serde_json::from_value(serde_json::to_value(&config)?)?;
        let view = |c: &Config| c.tools().map(|t| (t.writes(), t.deletes()));
        assert_eq!(view(&saved), view(&config));
        Ok((view(&config), notices.join("\n")))
    };
    let on = ("PH_MCP_ALLOW_WRITES", "true");
    let off = ("PH_MCP_ALLOW_WRITES", "false");
    let with = |pair| [&remote[..], &[pair]].concat();
    for (file, pairs, expected) in [
        (json!({}), vec![], Some((true, true))),
        (json!({}), vec![off], Some((false, false))),
        (json!({}), remote.to_vec(), Some((false, false))),
        (json!({}), with(on), Some((true, true))),
        (json!({"mcp": true}), vec![], Some((true, true))),
        (
            json!({"mcp": {"allowWrites": false}}),
            vec![],
            Some((false, false)),
        ),
        (
            json!({"mcp": {"allowWrites": true}}),
            remote.to_vec(),
            Some((true, true)),
        ),
        (
            json!({"mcp": {"allowDelete": false}}),
            with(on),
            Some((true, false)),
        ),
        (json!({"mcp": false}), vec![], None),
        (json!({"mcp": null}), vec![], None),
        (json!({}), vec![("MCP_ENABLED", "false")], None),
    ] {
        let (found, notices) = tools(file.clone(), &pairs)?;
        assert_eq!(found, expected, "{file} {pairs:?}");
        assert!(!notices.contains("MCP"), "{notices}");
    }
    for pair in [("MCP_ENABLED", "true"), on] {
        let (found, notices) = tools(json!({"mcp": false}), &[pair])?;
        assert_eq!(found, None);
        assert!(notices.contains(pair.0), "{notices}");
    }
    assert!(tools(json!({"mcp": {"allowWrite": true}}), &[]).is_err());
    assert!(tools(json!({}), &[("PH_MCP_ALLOW_WRITES", "maybe")]).is_err());
    Ok(())
}

/// A value for a variable, and the variables that it needs beside it.
type Example = (&'static str, Vec<(&'static str, &'static str)>);

/// `typescript-environment.txt` lists every variable that the TypeScript
/// server reads. Each one must change this server's settings, stop it, or
/// produce a warning, so that a moved deployment never loses a choice.
#[test]
fn every_typescript_variable_is_mapped_refused_or_reported() {
    // A name without a line here must be reported with any value.
    let base = [("PH_SWITCHBOARD_ADMINS", ADMIN)];
    let auth = ("AUTH_ENABLED", "true");
    let otel = ("PH_OTEL_ENDPOINT", "http://127.0.0.1:4318");
    let dsn = ("SENTRY_DSN", "https://key@errors.example.test/7");
    let gate = ("VETRA_GATE_URL", "https://gate.example.test");
    let renown = ("RENOWN_URL", "https://renown.example.test");
    let privacy = vec![auth, ("PH_PRIVACY_ENABLED", "true")];
    let mut s3 = vec![
        ("PH_ATTACHMENT_STORAGE", "s3"),
        ("PH_ATTACHMENT_S3_BUCKET", "docs"),
        ("PH_ATTACHMENT_S3_ENDPOINT", "https://s3.example.test"),
        ("PH_ATTACHMENT_S3_ACCESS_KEY_ID", "id"),
        ("PH_ATTACHMENT_S3_SECRET_ACCESS_KEY", "key"),
        ("PH_ATTACHMENT_S3_REGION", "eu-west-1"),
    ];
    let mapped: BTreeMap<&str, Example> = [
        ("ACCESS", "licensed", vec![gate]),
        ("ACCESS_GATE_GRACE_MS", "5", vec![]),
        ("ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS", "5", vec![]),
        ("AUTH_ENABLED", "true", vec![]),
        ("BASE_PATH", "/app", vec![]),
        ("CREATE_SIGNATURE_POLICY", "v2-required", vec![]),
        ("CREDENTIAL_VERIFICATION_CACHE_TTL_MS", "5", vec![renown]),
        ("DATABASE_URL", "postgres://db", vec![]),
        ("DEFAULT_PROTECTION", "false", vec![]),
        ("DOCUMENT_MODEL_SUBGRAPHS_ENABLED", "false", vec![]),
        ("DOCUMENT_PERMISSIONS_ENABLED", "true", vec![auth]),
        ("HEROKU_APP_DEFAULT_DOMAIN_NAME", "a.example.test", vec![]),
        ("INSPECTION_ADMIN_ENABLED", "true", vec![auth]),
        ("INSPECTION_ENABLED", "false", vec![]),
        ("MAX_SKIP_THRESHOLD", "5", vec![]),
        ("MCP_ENABLED", "false", vec![]),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", otel.1, vec![]),
        ("OTEL_METRIC_EXPORT_INTERVAL", "500", vec![otel]),
        ("OTEL_SERVICE_NAME", "team", vec![otel]),
        ("PH_INSPECTION_CALLS_PER_MINUTE", "5", vec![]),
        ("PH_KEYFRAMES", r#"{"default":{"interval":5}}"#, vec![]),
        ("PH_PRIVACY_DEADLINE_DAYS", "5", privacy.clone()),
        ("PH_PRIVACY_ENABLED", "true", vec![auth]),
        ("PH_PRIVACY_INTERVAL_MS", "5", privacy.clone()),
        ("PH_PRIVACY_MARKER_GRACE_DAYS", "5", privacy.clone()),
        ("PH_PRIVACY_PURGE_TIMEOUT_MINUTES", "5", privacy.clone()),
        ("PH_REACTOR_DATABASE_URL", "postgres://db", vec![]),
        ("PH_SWITCHBOARD_DATABASE_URL", "postgres://db", vec![]),
        ("PH_SWITCHBOARD_PORT", "5", vec![]),
        ("PH_SWITCHBOARD_PUBLIC_URL", "a.example.test", vec![]),
        ("PH_USER_DATA_DIR", "data", vec![]),
        ("PH_WORKFLOWS_EGRESS_ALLOW_ADDRESSES", "10.0.0.1", vec![]),
        ("PH_WORKFLOWS_ENABLED", "1", vec![]),
        ("PH_WORKFLOWS_MAX_QUEUED_FIRINGS", "5", vec![]),
        ("PH_WORKFLOWS_PIECE_MAX_FILE_BYTES", "4096", vec![]),
        ("PH_WORKFLOWS_POLL_INTERVAL_MS", "5000", vec![]),
        ("PH_WORKFLOWS_RUNS_IN_FLIGHT", "5", vec![]),
        ("PH_WORKFLOWS_RUN_RETENTION_DAYS", "5", vec![]),
        ("PH_WORKFLOWS_WEBHOOK_RECONCILE_MS", "5000", vec![]),
        ("PH_WORKFLOWS_WEBHOOK_TIMEOUT_MS", "5000", vec![]),
        ("PH_WORKFLOWS_WORKER_MAX_REQUESTS", "500", vec![]),
        ("PH_WORKFLOWS_WORKER_MEMORY_MB", "500", vec![]),
        ("PORT", "5", vec![]),
        ("PUBLIC_URL", "a.example.test", vec![]),
        ("REACTOR_AUTH_CONDITIONS", "false", vec![]),
        ("REACTOR_AUTH_ENFORCEMENT", "false", vec![]),
        ("REACTOR_AUTH_GROUPS", "false", vec![]),
        ("REACTOR_DB_ACQUIRE_TIMEOUT_MS", "5", vec![]),
        ("REACTOR_DB_POOL_SIZE_HOST", "5", vec![]),
        ("REACTOR_DOCUMENT_DECISIONS", "true", vec![]),
        ("REACTOR_PROJECTION_WORKER", "true", vec![]),
        ("REACTOR_UNDO_V3", "true", vec![]),
        ("REACTOR_UNSUPPORTED_STORED_DOCUMENTS", "refuse", vec![]),
        ("REACTOR_WORKERS", "5", vec![]),
        ("RENDER_EXTERNAL_URL", "https://a.example.test", vec![]),
        ("RENOWN_URL", renown.1, vec![]),
        ("REQUIRE_AUTHENTICATED_CALLER", "true", vec![]),
        (
            "REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS",
            "/graphql/open",
            vec![("REQUIRE_AUTHENTICATED_CALLER", "true")],
        ),
        ("SENTRY_DSN", dsn.1, vec![]),
        ("SENTRY_ENV", "staging", vec![dsn]),
        ("SENTRY_RELEASE", "team@7", vec![dsn]),
        ("SWITCHBOARD_URL", "https://a.example.test/graphql", vec![]),
        ("TEMPO_ENDPOINT", "http://127.0.0.1:4318/v1/traces", vec![]),
        ("TENANT_ID", "team", vec![otel]),
        ("VETRA_APP_ID", "team", vec![]),
        ("VETRA_GATE_URL", gate.1, vec![]),
    ]
    .into_iter()
    .map(|(name, value, needs)| (name, (value, needs)))
    .collect();
    let refused = BTreeMap::from([
        ("PH_SECRETS_MASTER_KEY", "private-value"),
        ("RENOWN_SOURCE", "self"),
        ("RESOLVE_CALLER_IDENTITY", "false"),
        ("SKIP_CREDENTIAL_VERIFICATION", "true"),
    ]);
    // Secrets stay out of the settings. The component that needs one reads it.
    let direct = [
        "LOG_LEVEL",
        "PH_ATTACHMENT_URL_SIGNING_SECRET",
        "PH_NO_DOTENV",
        "PH_PRIVACY_DEPLOYMENT_SECRET",
        "PH_RENOWN_PRIVATE_KEY",
        "PH_WORKFLOWS_SECRETS_MASTER_KEY",
        "VETRA_GATE_TOKEN",
    ];

    let view = |config: &Config| serde_json::to_value(config).unwrap();
    let names: Vec<&str> = include_str!("typescript-environment.txt")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect();
    assert!(names.len() > 150);
    for name in &names {
        if direct.contains(name) {
            continue;
        }
        if name.starts_with("PH_ATTACHMENT_S") || *name == "S3_ATTACHMENT_PREFIX" {
            // One group, which needs most of its names together.
            if s3.iter().all(|pair| pair.0 != *name) {
                s3.push((name, if name.contains("STYLE") { "true" } else { "77" }));
            }
            continue;
        }
        if *name == "OTEL_SDK_DISABLED" {
            let (config, _) = environment(&[otel, (name, "true")]).unwrap();
            assert!(config.telemetry.is_none());
            continue;
        }
        if *name == "ADMINS" {
            let (config, _) = environment(&[(name, ADMIN)]).unwrap();
            assert_eq!(config.authorization.admins, [ADMIN]);
            continue;
        }
        if let Some(value) = refused.get(name) {
            let error = environment(&[base[0], auth, (name, value)]).err();
            let error = format!("{:#}", error.expect(name));
            assert!(error.contains(name) || error.contains("caller identity"));
            assert!(!error.contains("private-value"));
        } else if let Some((value, needs)) = mapped.get(name) {
            let mut pairs = [&base[..], &needs[..]].concat();
            let (before, _) = environment(&pairs).unwrap();
            pairs.push((name, value));
            let (after, notices) = environment(&pairs).unwrap();
            assert_ne!(view(&before), view(&after), "{name}");
            assert!(notices.is_empty(), "{notices:?}");
        } else {
            let (_, notices) = environment(&[(name, "private-value")]).unwrap();
            let [notice] = &notices[..] else {
                panic!("{name} is silently ignored")
            };
            assert!(notice.starts_with(name) && !notice.contains("private-value"));
        }
    }
    let store = ("PH_IDENTITY_STORE", "store");
    let (config, _) = environment(&[store]).unwrap();
    assert!(config.node.stores_identity());
    let error = environment(&[("PH_IDENTITY_STORE", "database")]).err();
    assert!(format!("{:#}", error.unwrap()).contains("PH_IDENTITY_STORE"));
    let (config, _) = environment(&[
        ("PH_ATTACHMENT_MAX_OPEN_RESERVATIONS", "1"),
        ("PH_ATTACHMENT_ACCOUNT_MAX_BYTES", "2"),
        ("PH_ATTACHMENT_ANONYMOUS_MAX_BYTES", "6"),
        ("PH_ATTACHMENT_MAX_BYTES", "5"),
        ("PH_ATTACHMENT_TOTAL_MAX_BYTES", "3"),
        ("PH_ATTACHMENT_UNUSED_DAYS", "4"),
        ("PH_ATTACHMENT_UPLOAD_MEMORY_MB", "20"),
    ])
    .unwrap();
    let a = config.attachments;
    assert_eq!((a.max_open_reservations, a.unused_days), (1, 4));
    assert_eq!((a.max_account_bytes, a.max_total_bytes), (2, 3));
    assert_eq!(a.upload_memory_mb, 20);
    assert_eq!((a.max_bytes, a.max_anonymous_bytes), (5, 6));
    assert!(environment(&[("PH_ATTACHMENT_UNUSED_DAYS", "-1")]).is_err());
    let (config, _) = environment(&[("PH_TOKEN_MAX_SECONDS", "600")]).unwrap();
    assert_eq!(config.authorization.max_token_seconds, 600);
    assert!(environment(&[("PH_TOKEN_MAX_SECONDS", "never")]).is_err());
    let (config, _) = environment(&s3).unwrap();
    let text = view(&config).to_string();
    assert_eq!(config.attachments.reservation_ttl_seconds, 77);
    assert_eq!(config.attachments.download_ttl_seconds, 77);
    assert!(config.attachments.s3.unwrap().force_path_style);
    assert!(text.contains(r#""prefix":"77""#) && !text.contains("\"key\""));
    for name in mapped.keys().chain(refused.keys()).chain(&direct) {
        assert!(names.contains(name), "{name} is not in the list");
    }
}

#[test]
fn the_otlp_endpoint_of_typescript_turns_on_export() -> Result<()> {
    for value in ["http://127.0.0.1:4318", "http://127.0.0.1:4318/v1/metrics/"] {
        let (config, _) = environment(&[("OTEL_EXPORTER_OTLP_ENDPOINT", value)])?;
        assert_eq!(config.telemetry.unwrap().endpoint, "http://127.0.0.1:4318");
    }
    Ok(())
}

#[test]
fn an_open_server_on_a_network_address_needs_a_confirmation() {
    let host = ("PH_SWITCHBOARD_HOST", "0.0.0.0");
    let check = |pairs: &[(&str, &str)]| environment(pairs).map(|_| ());
    let error = format!("{:#}", check(&[host]).unwrap_err());
    assert!(error.contains("PH_ALLOW_PUBLIC_OPEN=true"), "{error}");
    assert!(check(&[host, ("PH_ALLOW_PUBLIC_OPEN", "false")]).is_err());
    check(&[host, ("PH_ALLOW_PUBLIC_OPEN", "true")]).unwrap();
    check(&[host, ("AUTH_ENABLED", "true"), ("ADMINS", ADMIN)]).unwrap();
    assert!(check(&[("PH_ALLOW_PUBLIC_OPEN", "yes")]).is_err());
}

#[test]
fn the_environment_wins_over_the_model_limits_of_the_file() -> Result<()> {
    let mut config: Config = serde_json::from_value(serde_json::json!({"node": {
        "limits": {"maxActions": 90},
        "modelLimits": {"callSeconds": 5, "packages": {"@team/a": {"callSeconds": 7}}}
    }}))?;
    let pairs = [
        ("PH_MODEL_CALL_SECONDS", "6"),
        ("PH_MODEL_WORKER_MEMORY_MB", "512"),
        ("PH_MODEL_MAX_MESSAGE_BYTES", "2097152"),
    ];
    config.apply_environment(|name| lookup(&pairs, name))?;
    config.validate()?;
    let limits = &config.node.model_limits;
    let other = limits.of("@team/b");
    assert_eq!(other.call_seconds, Some(6));
    assert_eq!(other.worker_memory_mb, Some(512));
    assert_eq!(other.max_message_bytes, Some(2 << 20));
    assert_eq!(limits.of("@team/a").call_seconds, Some(7));
    config.apply_environment(|name| lookup(&[("PH_MODEL_WORKER_MEMORY_MB", "1")], name))?;
    let error = config.validate().unwrap_err().to_string();
    assert!(
        error.contains("node.modelLimits.workerMemoryMb is 1"),
        "{error}"
    );
    Ok(())
}

#[test]
fn settings_of_a_site_do_not_depend_on_who_names_the_archive() -> Result<()> {
    let folder = Folder::new(json!({}));
    let name = |n: u8| format!(r#"{{"connect":{{"branding":{{"appName":"{n}"}}}}}}"#);
    let file = json!({"server":{"connect":{"bundle":"site.zip","settings":{
        "connect":{"branding":{"appName":"0"},"app":{"logLevel":"warn"}}}}}});
    let merged = json!({"connect":{"branding":{"appName":"1"},"app":{"logLevel":"warn"}}});

    let (config, notices) = folder.load(
        Some(file),
        &[
            ("PH_CONNECT_CONFIG_JSON", &name(1)),
            ("PH_CONNECT_BUNDLE", "other.zip"),
            ("PH_CONNECT_BASE_PATH", "/team"),
            (
                "PH_CONNECT_CONTENT_SECURITY_POLICY",
                r#"{"img-src":["data:"]}"#,
            ),
        ],
    )?;
    let mut server = config.server;
    server.select_site("last.zip".into(), None);
    let connect = server.connect.unwrap();
    assert_eq!(connect.settings, merged);
    assert_eq!(connect.bundle, Path::new("last.zip"));
    assert_eq!(
        connect.content_security_policy,
        json!({"img-src":["data:"]})
    );
    assert!(notices[0].contains("PH_CONNECT_BASE_PATH"), "{notices:?}");

    // The environment of a Connect container does not stop a server.
    let (config, _) = folder.load(None, &[("PH_CONNECT_CONFIG_JSON", &name(2))])?;
    assert!(config.server.site().is_none());
    for text in ["{", "[]"] {
        let error = folder.load(None, &[("PH_CONNECT_CONFIG_JSON", text)]);
        let error = error.err().unwrap().to_string();
        assert!(error.contains("PH_CONNECT_CONFIG_JSON"), "{error}");
    }
    Ok(())
}

#[test]
fn credential_sources_of_typescript_map_or_name_their_replacement() -> Result<()> {
    let hosted = json!({"node":{"renownDirectory":{"chainId":1,"accounts":[ADMIN]}}});
    let folder = Folder::new(json!({}));
    let own = ("RENOWN_SOURCE", "self");
    // TypeScript ignores both addresses with this source.
    let unused = [
        own,
        ("RENOWN_URL", "https://renown.example.test"),
        ("SWITCHBOARD_URL", "https://a.example.test/graphql"),
    ];
    for pairs in [&[own][..], &unused] {
        let (config, _) = folder.load(Some(hosted.clone()), pairs)?;
        assert!(config.node.renown.is_none() && config.node.renown_directory.is_some());
    }
    for (name, value, advice) in [
        ("RENOWN_SOURCE", "self", "node.renownDirectory"),
        ("RENOWN_SOURCE", "kept", "identity grant"),
        ("RENOWN_SOURCE", "local", "asks the remote Renown service"),
        ("SKIP_CREDENTIAL_VERIFICATION", "true", "identity grant"),
    ] {
        let error = environment(&[(name, value)]).unwrap_err().to_string();
        assert!(error.contains(name) && error.contains(advice), "{error}");
    }
    // A value that TypeScript would read as `remote` never turns into another source.
    let local = [("RENOWN_SOURCE", "local")];
    assert!(folder.load(Some(hosted.clone()), &local).is_err());
    assert!(environment(&[("SKIP_CREDENTIAL_VERIFICATION", "false")]).is_ok());
    Ok(())
}

#[test]
fn the_settings_of_a_private_server_need_a_loopback_address() -> Result<()> {
    let service = json!({"source":"rest","url":"https://renown.example.test"});
    let check = |change: Value| -> Result<()> {
        let mut file = json!({
            "node":{"renown":service},
            "server":{"host":"127.0.0.1"},
            "authorization":{"policy":"ADMIN_ONLY","ownerClaim":true,"offlineCredentials":true},
        });
        for (section, values) in change.as_object().unwrap() {
            for (name, value) in values.as_object().unwrap() {
                file[section][name] = value.clone();
            }
        }
        let (config, _) = Folder::new(json!({})).load(Some(file), &[])?;
        config.validate()
    };
    check(json!({}))?;
    check(json!({"authorization":{"policy":"DOCUMENT_PERMISSIONS"}}))?;
    let admins = json!([ADMIN]);
    for (change, reason) in [
        (
            json!({"server":{"host":"0.0.0.0"},"authorization":{"offlineCredentials":false}}),
            "ownerClaim needs a loopback",
        ),
        (
            json!({"server":{"host":"0.0.0.0"},"authorization":{"ownerClaim":false,"admins":admins}}),
            "offlineCredentials needs a loopback",
        ),
        (
            json!({"server":{"publicUrl":"https://a.example.test"}}),
            "ownerClaim needs a loopback",
        ),
        (
            json!({"server":{"trustForwardedHeaders":true}}),
            "ownerClaim needs a loopback",
        ),
        (
            json!({"server":{"allowedHosts":["docs.example.test"]}}),
            "ownerClaim needs a loopback",
        ),
        (
            json!({"authorization":{"policy":"OPEN"}}),
            "ownerClaim needs the policy",
        ),
        (
            json!({"node":{"memory":true}}),
            "ownerClaim needs the policy",
        ),
        (
            json!({"node":{"renown":null}}),
            "offlineCredentials needs a remote",
        ),
        // Neither setting is on by itself.
        (
            json!({"authorization":{"ownerClaim":false}}),
            "ADMIN_ONLY needs at least one administrator",
        ),
    ] {
        let error = format!("{:#}", check(change.clone()).unwrap_err());
        assert!(error.contains(reason), "{change}: {error}");
    }
    assert!(!Access::default().owner_claim && !Access::default().offline_credentials);
    Ok(())
}

#[test]
fn several_servers_refuse_what_only_one_can_have() -> Result<()> {
    let base = [
        ("PH_INSTANCES", "many"),
        ("PH_IDENTITY_STORE", "store"),
        ("PH_REACTOR_DATABASE_URL", "postgres://db.example/docs"),
    ];
    let with = |change: fn(&mut Config)| {
        let mut config = Config::default();
        config.environment(&|name| lookup(&base, name))?;
        assert!(config.is_one_of_many());
        change(&mut config);
        config.check_instances()
    };
    let refused = |change| with(change).unwrap_err().to_string();
    with(|config| config.attachments.enabled = false)?;
    let error = refused(|config| config.attachments.enabled = true);
    assert!(error.contains("PH_ATTACHMENT_STORAGE=s3"), "{error}");
    let error = refused(|config| {
        config.attachments.enabled = false;
        config.authorization.owner_claim = true;
    });
    assert!(error.contains("ownerClaim"), "{error}");
    let error = refused(|config| {
        config.attachments.enabled = false;
        config.authorization.offline_credentials = true;
    });
    assert!(error.contains("offlineCredentials"), "{error}");
    let error = refused(|config| {
        config.attachments.enabled = false;
        config.privacy = Some(serde_json::from_value(json!({})).unwrap());
    });
    assert!(error.contains("privacy"), "{error}");
    assert!(environment(&[("PH_INSTANCES", "3")]).is_err());

    let roles = [("PH_ROLE", "requests"), ("PH_ROLE", "background")];
    for role in roles {
        let mut config = Config::default();
        let read = |name: &str| lookup(&base, name).or_else(|| lookup(&[role], name));
        config.environment(&read)?;
        assert_eq!(serde_json::to_value(config.node.role)?, role.1);
        config.node.validate()?;
        // Only one of several servers can leave work to another one.
        config.node.instances = Default::default();
        let error = config.node.validate().unwrap_err().to_string();
        assert!(error.contains("node.role"), "{error}");
    }
    assert!(environment(&[("PH_ROLE", "worker")]).is_err());
    let mut one = Config::default();
    one.server.run_due_token_env = Some("TIMER".into());
    let error = one.check_instances().unwrap_err().to_string();
    assert!(error.contains("runDueTokenEnv"), "{error}");
    Ok(())
}

fn worker(settings: Value) -> Result<WorkerSettings> {
    let mut all = json!({"server": {"publicUrl": "https://docs.example.org"}});
    ph_connect::merge(&mut all, &settings);
    Config::for_worker(&all.to_string(), |_| None)
}

#[test]
fn a_worker_tells_which_settings_have_no_effect() -> Result<()> {
    // Some have the default, or turn something off.
    let settings = worker(json!({
        "node": {"dataDir": "/var/lib/powerhouse", "workers": 4, "appName": "Team",
            "memory": false, "hypercore": null, "packages": []},
        "server": {"host": "127.0.0.1", "port": 80, "drainSeconds": 5, "modelGraphs": false},
        "extensionLimits": {"callSeconds": 5, "idleSeconds": 9},
        "mcp": false,
    }))?;
    let names = settings.warnings.iter();
    let names: Vec<_> = names.filter_map(|w| w.split(' ').next()).collect();
    let expected = [
        "extensionLimits.idleSeconds",
        "node.dataDir",
        "node.workers",
        "server.drainSeconds",
        "server.port",
    ];
    assert_eq!(names, expected);
    assert_eq!(settings.config.node.app_name, "Team");
    assert_eq!(settings.config.extension_limits.call_seconds, Some(5));
    assert!(!settings.config.server.model_graphs);
    Ok(())
}

#[test]
fn a_worker_names_the_databases_of_its_packages() -> Result<()> {
    assert!(worker(json!({}))?.config.database_bindings().is_empty());
    let settings = worker(json!({
        "extensionDatabase": "SHARED",
        "extensionDatabases": {"@team/one": "ONE", "@team/two": "SHARED"},
    }))?;
    assert_eq!(settings.warnings, Vec::<String>::new());
    let names: Vec<_> = settings.config.database_bindings().into_iter().collect();
    assert_eq!(names, ["ONE", "SHARED"]);
    Ok(())
}

/// `ph-rs` writes the digest and the Worker reads it, from another text.
#[test]
fn a_worker_takes_a_site_and_knows_which_settings_it_has() -> Result<()> {
    let digest = |connect: &str| -> Result<String> {
        let text = format!(
            r#"{{"server":{{"publicUrl":"https://docs.example.org","connect":{connect}}}}}"#
        );
        let settings = Config::for_worker(&text, |_| None)?;
        assert_eq!(settings.warnings, Vec::<String>::new());
        settings.config.server.site().context("no site")?.digest()
    };
    let first = digest(r#"{"bundle":"a.zip","settings":{"connect":{"a":1,"b":2}}}"#)?;
    let same = digest(r#"{"settings":{"connect":{"b":2,"a":1}},"bundle":"a.zip"}"#)?;
    let other = digest(r#"{"bundle":"a.zip","settings":{"connect":{"a":1,"b":3}}}"#)?;
    assert_eq!(first, same);
    assert_ne!(first, other);
    Ok(())
}

/// The memory of a process counts where the server has processes.
#[test]
fn a_companion_gives_the_limits_of_processes_a_meaning() -> Result<()> {
    let limits = json!({
        "extensionLimits": {"workerMemoryMb": 300},
        "workflowLimits": {"workerMemoryMb": 400},
    });
    let without = worker(limits.clone())?;
    assert!(!without.config.extensions.companion.on());
    let [first, second] = &without.warnings[..] else {
        panic!("{:?}", without.warnings);
    };
    assert!(first.starts_with("extensionLimits.workerMemoryMb has no effect"));
    assert!(first.contains("extensions.companion") && second.contains("extensions.companion"));

    let mut settings = limits;
    settings["extensions"] = json!({"companion": true});
    let with = worker(settings)?;
    assert!(with.config.extensions.companion.on());
    assert_eq!(with.warnings, Vec::<String>::new());
    assert_eq!(with.config.extension_limits.worker_memory_mb, Some(300));

    let plugins = json!([{"module": "@team/plugin"}]);
    let refused = |settings: Value| match worker(settings) {
        Ok(_) => panic!("these settings do not work in a Worker"),
        Err(error) => format!("{error:#}"),
    };
    let error = refused(json!({"hostPlugins": plugins}));
    assert!(error.contains("extensions.companion"), "{error}");
    let always = json!({"hostPlugins": plugins, "extensions": {"companion": "always"}});
    let always = worker(always)?.config.extensions;
    assert_eq!(json!(always), json!({"companion": "always"}));
    let error = refused(json!({"extensions": {"companion": "sometimes"}}));
    assert!(error.contains("\"always\""), "{error}");
    Ok(())
}

#[test]
fn a_worker_refuses_what_would_break_a_promise() {
    for (settings, name) in [
        (json!({"node": {"hypercore": "core"}}), "node.hypercore"),
        (json!({"node": {"memory": true}}), "node.memory"),
        (json!({"node": {"postgresEnv": "URL"}}), "node.postgresEnv"),
        (
            json!({"node": {"packages": ["powerhouse.json"]}}),
            "node.packages",
        ),
        (
            json!({"authorization": {"ownerClaim": true}}),
            "authorization.ownerClaim",
        ),
        (
            json!({"authorization": {"offlineCredentials": true}}),
            "authorization.offlineCredentials",
        ),
        (
            json!({"server": {"metricsAddress": "127.0.0.1:9464"}}),
            "server.metricsAddress",
        ),
    ] {
        let error = worker(settings).err().map(|e| e.to_string());
        let error = error.unwrap_or_default();
        assert!(error.contains(&format!("- {name}: ")), "{name}: {error}");
    }
}

#[test]
fn a_worker_is_a_closed_server_with_one_address() -> Result<()> {
    let config = worker(json!({}))?.config;
    assert_eq!(
        config.authorization.policy,
        AuthorizationPolicy::DocumentPermissions
    );
    assert_eq!(config.server.limits.max_body_bytes, 4 << 20);
    assert_eq!(config.server.limits.max_push_bytes, Some(50 << 20));
    let limits = config.node.limits;
    assert_eq!(limits.max_actions, Some(2048));
    assert_eq!(limits.max_job_bytes, Some(4 << 20));
    assert_eq!(limits.max_state_bytes, Some(4 << 20));
    let own = json!({"node": {"limits": {"maxStateBytes": 8 << 20, "maxActions": 100}}});
    let own = worker(own)?.config.node.limits;
    assert_eq!(own.max_state_bytes, Some(8 << 20));
    assert_eq!(own.max_actions, Some(100));
    assert_eq!(config.server.allowed_hosts, ["docs.example.org"]);
    let more = json!({"server": {"publicUrl": "docs.example.org", "allowedHosts": ["*"]}});
    let more = worker(more)?.config.server;
    assert_eq!(more.public_url.as_deref(), Some("https://docs.example.org"));
    assert_eq!(more.allowed_hosts, ["*"]);

    let error = Config::for_worker("{}", |_| None).err();
    assert!(error.is_some_and(|e| e.to_string().contains("server.publicUrl is not set")));
    Ok(())
}

#[test]
fn text_bindings_of_a_worker_win_over_its_settings() -> Result<()> {
    let bindings = |address: &'static str, admins: &'static str| {
        move |name: &str| match name {
            "PH_SWITCHBOARD_PUBLIC_URL" => Some(address.to_owned()),
            "ADMINS" => Some(admins.to_owned()),
            _ => None,
        }
    };
    let settings = json!({
        "server": {"publicUrl": "https://old.example.org"},
        "authorization": {"admins": ["0x0000000000000000000000000000000000000001"]},
    })
    .to_string();
    let upper = "0x00000000000000000000000000000000000012AB";
    let own = Config::for_worker(&settings, bindings("docs.example.org", upper))?.config;
    assert_eq!(
        own.server.public_url.as_deref(),
        Some("https://docs.example.org")
    );
    assert_eq!(own.server.allowed_hosts, ["docs.example.org"]);
    assert_eq!(own.authorization.admins, [upper.to_lowercase()]);
    let old = Config::for_worker(&settings, bindings("", " "))?.config;
    assert_eq!(
        old.server.public_url.as_deref(),
        Some("https://old.example.org")
    );
    assert_eq!(old.authorization.admins.len(), 1);

    // An empty text is a question of a template without an answer.
    let missing = |settings: Value| {
        let error = Config::for_worker(&settings.to_string(), bindings("", "")).err();
        error
            .and_then(|e| e.downcast::<Missing>().ok())
            .map(|m| m.0)
    };
    assert_eq!(
        missing(json!({})),
        Some(vec!["PH_SWITCHBOARD_PUBLIC_URL", "ADMINS"])
    );
    let open = json!({"authorization": {"policy": "OPEN"}});
    assert_eq!(missing(open), Some(vec!["PH_SWITCHBOARD_PUBLIC_URL"]));
    Ok(())
}

#[test]
fn a_worker_reads_the_address_of_its_reports_from_bindings() -> Result<()> {
    let settings = json!({
        "server": {"publicUrl": "https://docs.example.org"},
        "telemetry": {"endpoint": "https://collector.example.org", "intervalMs": 5000},
    });
    let read = |name: &str| match name {
        "SENTRY_DSN" => Some(" https://key@errors.example.org/1\n".to_owned()),
        "SENTRY_ENV" => Some(String::new()),
        "OTEL_SERVICE_NAME" => Some("team".into()),
        _ => None,
    };
    let config = Config::for_worker(&settings.to_string(), read)?.config;
    let telemetry = config.telemetry.context("telemetry")?;
    assert_eq!(telemetry.endpoint, "https://collector.example.org");
    assert_eq!(
        (telemetry.interval_ms, &*telemetry.service_name),
        (5000, "team")
    );
    let reports = config.error_reports.context("reports")?;
    assert_eq!(reports.dsn, "https://key@errors.example.org/1");
    assert_eq!(reports.environment, None);
    Ok(())
}

#[test]
fn somebody_must_be_able_to_be_an_administrator_of_a_worker() -> Result<()> {
    let renown = json!({"renown": {"source": "rest", "url": "https://renown.example.org"}});
    for (settings, lacks) in [
        (json!({}), true),
        (json!({"authorization": {"admins": [ADMIN]}}), false),
        // Who creates a document is its administrator.
        (json!({"node": renown}), false),
        (
            json!({"node": renown, "authorization": {"policy": "ADMIN_ONLY"}}),
            true,
        ),
        (json!({"authorization": {"policy": "OPEN"}}), false),
    ] {
        let lack = worker(settings.clone())?.config.lacks_administrator();
        assert_eq!(lack, lacks, "{settings}");
    }
    Ok(())
}

#[test]
fn a_worker_needs_the_secrets_that_its_services_name() -> Result<()> {
    const KEY: &str = "PH_WORKFLOWS_SECRETS_MASTER_KEY";
    let admin = "0x1111111111111111111111111111111111111111";
    for (settings, needed) in [
        (json!({}), vec![]),
        // The documents stay stored, because nobody administers the server.
        (json!({"workflowDocuments": true}), vec![]),
        (
            json!({"workflowDocuments": true, "authorization": {"admins": [admin]}}),
            vec![KEY],
        ),
        (
            json!({"workflowDocuments": true, "workflowRuntime": false, "authorization": {"admins": [admin]}}),
            vec![],
        ),
        (json!({"ai": {}}), vec![KEY]),
        (json!({"ai": {"demoKeyEnv": "DEMO"}}), vec!["DEMO", KEY]),
        (json!({"privacy": {}}), vec!["PH_PRIVACY_DEPLOYMENT_SECRET"]),
    ] {
        let config = worker(settings.clone())?.config;
        assert_eq!(config.needed_variables(), needed, "{settings}");
    }
    Ok(())
}

#[test]
fn an_oauth_client_of_a_worker_is_a_secret() -> Result<()> {
    let settings = json!({"workflowOauth": {"connections": [], "apps": [
        {"id": "mail", "clients": {"web": "MAIL_CLIENT"}}]}});
    let config = worker(settings)?.config;
    assert_eq!(config.needed_variables(), ["MAIL_CLIENT"]);
    Ok(())
}

#[test]
fn a_platform_needs_uploads_around_the_server() -> Result<()> {
    let bucket = [
        ("PH_PLATFORM", "vercel"),
        ("PH_ATTACHMENT_STORAGE", "s3"),
        ("PH_ATTACHMENT_S3_BUCKET", "docs"),
        ("PH_ATTACHMENT_S3_ENDPOINT", "https://s3.example.test"),
        ("PH_ATTACHMENT_S3_ACCESS_KEY_ID", "id"),
        ("PH_ATTACHMENT_S3_SECRET_ACCESS_KEY", "key"),
        ("PH_ATTACHMENT_S3_REGION", "eu-west-1"),
        ("PH_CONNECTION_SECONDS", "770"),
    ];
    let (config, _) = environment(&bucket)?;
    assert_eq!(config.server.limits.connection_seconds, Some(770));
    let limits = config.server.limits.on_platform();
    assert_eq!(limits.max_body_bytes, 4_400_000);
    let notice = config.platform_notice().unwrap();
    assert!(notice.contains("PH_SYNC_URL"), "{notice}");
    let error = environment(&bucket[..1]).err().unwrap().to_string();
    assert!(error.contains("PH_ATTACHMENT_STORAGE=s3"), "{error}");
    let mut config = Config::default();
    config.attachments.enabled = false;
    config.server.limits.platform = Some(ph_api::Platform::Vercel);
    // A lower limit of the operator stays.
    config.server.limits.max_body_bytes = 1000;
    config
        .server
        .limits
        .route_body_bytes
        .insert("/graphql/r".into(), 9_000_000);
    config.validate()?;
    let limits = config.server.limits.on_platform();
    assert_eq!(limits.max_body_bytes, 1000);
    assert_eq!(limits.body("/graphql/r"), 4_400_000);

    let (config, _) = environment(&[("PH_SYNC_URL", "sync.example.org/team/")])?;
    let address = config.server.sync_url.as_deref();
    assert_eq!(address, Some("https://sync.example.org/team"));
    assert_eq!(config.platform_notice(), None);
    for (name, value) in [
        ("PH_PLATFORM", "cloud"),
        ("PH_SYNC_URL", "https://user@sync.example.org"),
        ("PH_SYNC_URL", "https://sync.example.org/graphql/r"),
    ] {
        let error = format!("{:#}", environment(&[(name, value)]).err().unwrap());
        assert!(error.contains(name), "{error}");
    }
    Ok(())
}
