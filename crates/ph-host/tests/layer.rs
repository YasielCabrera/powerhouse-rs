//! `config.switchboard` has the settings of a TypeScript server. Rust uses
//! the ones that it has, and stops for the ones that it cannot leave out.
use ph_host::{Export, Server, Sources};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const SWITCHBOARD: &str = "@powerhousedao/ph-cli/runners/switchboard";

fn export(root: Value, members: Value) -> Export {
    let export = json!({"format": "ph-host-export", "version": 1, "name": "team",
        "project": {"name": "team", "root": "/project"}, "host": root, "members": members});
    Export::read(&serde_json::to_vec(&export).unwrap()).unwrap()
}
fn host(patch: Value) -> Value {
    let mut host = json!({"name": "team", "runner": {"module": SWITCHBOARD}});
    for (section, value) in patch.as_object().unwrap() {
        for (key, value) in value.as_object().unwrap() {
            host[section][key] = value.clone();
        }
    }
    host
}
fn deploy(patch: Value) -> Result<(Server, Vec<String>), String> {
    let deployment = export(host(patch), json!({}))
        .deploy(Sources {
            project_root: "/project".into(),
            user_data: "/data".into(),
            ..Default::default()
        })
        .map_err(|error| format!("{error:#}"))?;
    Ok((deployment.switchboard.unwrap(), deployment.notices))
}
fn layer(layer: Value) -> Result<(Server, Vec<String>), String> {
    deploy(json!({"config": {"switchboard": layer}}))
}

#[test]
fn a_setting_means_what_its_variable_means() {
    let (server, notices) = layer(json!({
        "server": {"basePath": "/team", "publicUrl": "https://team.example"},
        "storage": {"inMemory": true, "keyframes": {"default": {"interval": 5, "keep": null}}},
        "auth": {
            "enabled": true, "resolveIdentity": true, "admins": ["0xaa", "0xbb"],
            "requireAuthenticatedCaller": true,
            "requireAuthenticatedCallerExemptPaths": ["/health"],
            "defaultProtection": false,
            "documentPermissions": {"enabled": true},
            "credentialCacheTtlMs": 5,
            "access": {"mode": "licensed", "gateUrl": "https://gate.example", "appId": "app", "graceMs": 7},
            "renown": {"source": "remote", "url": "https://renown.example"}
        },
        "inspection": {"enabled": true, "admin": false, "callsPerMinute": 3},
        "workers": {"executor": {"count": "auto", "acquireTimeoutMs": 9}, "hostPoolSize": 4,
            "projection": {"enabled": true}},
        "features": {"mcp": true, "workflows": true, "documentModelSubgraphs": false,
            "privacy": {"enabled": true, "deadlineMs": 1000}},
        "attachments": {"storage": {"kind": "filesystem"}, "downloadTargetMaxTtlSeconds": 60}
    }))
    .unwrap();
    let expected = BTreeMap::from([
        ("ACCESS", "licensed"),
        ("ACCESS_GATE_GRACE_MS", "7"),
        ("ADMINS", "0xaa,0xbb"),
        ("ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS", "60"),
        ("AUTH_ENABLED", "true"),
        ("BASE_PATH", "/team"),
        ("CREDENTIAL_VERIFICATION_CACHE_TTL_MS", "5"),
        ("DEFAULT_PROTECTION", "false"),
        ("DOCUMENT_MODEL_SUBGRAPHS_ENABLED", "false"),
        ("DOCUMENT_PERMISSIONS_ENABLED", "true"),
        ("INSPECTION_ADMIN_ENABLED", "false"),
        ("INSPECTION_ENABLED", "true"),
        ("PH_INSPECTION_CALLS_PER_MINUTE", "3"),
        (
            "PH_KEYFRAMES",
            r#"{"default":{"interval":5,"keep":null},"types":{}}"#,
        ),
        ("PUBLIC_URL", "https://team.example"),
        ("REACTOR_DB_ACQUIRE_TIMEOUT_MS", "9"),
        ("REACTOR_DB_POOL_SIZE_HOST", "4"),
        ("REACTOR_PROJECTION_WORKER", "true"),
        ("REACTOR_WORKERS", "auto"),
        ("RENOWN_URL", "https://renown.example"),
        ("REQUIRE_AUTHENTICATED_CALLER", "true"),
        ("REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS", "/health"),
        ("RESOLVE_CALLER_IDENTITY", "true"),
        ("VETRA_APP_ID", "app"),
        ("VETRA_GATE_URL", "https://gate.example"),
    ]);
    let found: BTreeMap<_, _> = server
        .environment
        .iter()
        .map(|(k, v)| (*k, v.as_str()))
        .collect();
    assert_eq!(found, expected);
    assert!(server.node.memory && server.mcp && server.workflows);
    assert_eq!(server.privacy, Some(json!({"deadlineMs": 1000})));
    // Only that MCP can write, and that this host has no attachments.
    assert_eq!(notices.len(), 2, "{notices:?}");
}

#[test]
fn the_environment_wins_key_by_key_and_by_every_name() {
    let (server, _) = layer(json!({
        "server": {"publicUrl": "https://file.example"},
        "auth": {"enabled": true, "admins": ["0xaa"]}
    }))
    .unwrap();
    let read = |name: &str, set: (&str, &str)| {
        server.variable(name, &|key| (key == set.0).then(|| set.1.to_owned()))
    };
    let none = ("", "");
    assert_eq!(read("ADMINS", none).as_deref(), Some("0xaa"));
    assert_eq!(read("ADMINS", ("ADMINS", "0xbb")).as_deref(), Some("0xbb"));
    assert_eq!(
        read("AUTH_ENABLED", ("ADMINS", "0xbb")).as_deref(),
        Some("true")
    );
    assert_eq!(read("DEFAULT_PROTECTION", none), None);
    for (name, other) in [
        ("PUBLIC_URL", "RENDER_EXTERNAL_URL"),
        ("ADMINS", "PH_SWITCHBOARD_ADMINS"),
        ("AUTH_ENABLED", "PH_SWITCHBOARD_AUTH_POLICY"),
    ] {
        assert!(read(name, none).is_some());
        assert_eq!(read(name, (other, "x")), None, "{name}");
    }
}

#[test]
fn a_setting_that_must_not_be_dropped_stops_with_its_replacement() {
    let secret = "hunter2";
    for (settings, key, instead) in [
        (
            json!({"storage": {"userDataDir": secret}}),
            "storage.userDataDir",
            "--user-data",
        ),
        (json!({"configFile": secret}), "configFile", "--project"),
        (
            json!({"auth": {"skipCredentialVerification": true}}),
            "auth.skipCredentialVerification",
            "Remove this setting",
        ),
        (
            json!({"auth": {"access": {"gateToken": secret}}}),
            "auth.access.gateToken",
            "VETRA_GATE_TOKEN",
        ),
        (
            json!({"auth": {"renown": {"source": "self"}}}),
            "auth.renown.source",
            "node.renownDirectory",
        ),
        (
            json!({"features": {"privacy": {"deploymentSecret": secret}}}),
            "features.privacy.deploymentSecret",
            "PH_PRIVACY_DEPLOYMENT_SECRET",
        ),
        (
            json!({"attachments": {"urlSigningSecret": secret}}),
            "attachments.urlSigningSecret",
            "PH_ATTACHMENT_URL_SIGNING_SECRET",
        ),
        (
            json!({"attachments": {"storage": {"kind": "s3", "s3": {"secretAccessKey": secret}}}}),
            "attachments.storage.s3",
            "PH_ATTACHMENT_STORAGE=s3",
        ),
        (
            json!({"identity": {"keypairPath": secret}}),
            "identity.keypairPath",
            "PH_RENOWN_PRIVATE_KEY",
        ),
    ] {
        let error = layer(settings).unwrap_err();
        let expected =
            format!("the host team: a Rust host does not support config.switchboard.{key}");
        assert!(
            error.starts_with(&expected) && error.contains(instead),
            "{error}"
        );
        assert!(!error.contains(secret), "{error}");
    }
    for settings in [
        json!({"auth": {"admin": []}}),
        json!({"logLevel": "info"}),
        json!({"server": {"port": 1}}),
        json!({"auth": {"access": {"mode": "members"}}}),
    ] {
        layer(settings).unwrap_err();
    }
    let error = layer(json!({"auth": {"admins": ["0xaa,0xbb"]}})).unwrap_err();
    assert!(error.contains("auth.admins"), "{error}");
}

#[test]
fn a_setting_without_a_counterpart_is_reported() {
    for (settings, key) in [
        (
            json!({"server": {"strictPort": false}}),
            "server.strictPort",
        ),
        (
            json!({"server": {"gatewayAdapter": "mercurius"}}),
            "server.gatewayAdapter",
        ),
        (
            json!({"storage": {"pglite": {"fsync": false}}}),
            "storage.pglite",
        ),
        (json!({"auth": {"wsRecheckMs": 5}}), "auth.wsRecheckMs"),
        (
            json!({"workers": {"executor": {"poolSize": 5}}}),
            "workers.executor.poolSize",
        ),
        (
            json!({"packages": {"registryUrl": "https://x.example"}}),
            "packages.registryUrl",
        ),
        (
            json!({"features": {"privacy": {"deadlineMs": 5}}}),
            "features.privacy",
        ),
    ] {
        let (_, notices) = layer(settings).unwrap();
        let expected = format!("the host team: config.switchboard.{key} has no effect here. ");
        assert!(
            notices.iter().any(|n| n.starts_with(&expected)),
            "{key}: {notices:?}"
        );
    }
    // The plugin list is the switch of a plugin.
    let (server, notices) = deploy(json!({"runner": {"plugins": []},
        "config": {"switchboard": {"features": {"mcp": true, "privacy": {"enabled": true}}}}}))
    .unwrap();
    assert!(!server.mcp && server.privacy.is_none());
    assert_eq!(notices.len(), 2, "{notices:?}");
}

#[test]
fn storage_that_rust_cannot_serve_names_the_way_out() {
    for (reactor, expected) in [
        (
            json!({"backends": {"main": {"kind": "worker"}}}),
            "REACTOR_WORKERS",
        ),
        (
            json!({"backends": {"main": {"kind": "remote", "remote": {"url": "https://x.example/d/a"}}}}),
            "reactor.drives with remote.url",
        ),
        (
            json!({"backends": {"a": {"kind": "in-process"}, "b": {"kind": "in-process"}}}),
            "run another server",
        ),
        (
            json!({"backends": {"main": {"kind": "in-process", "readModel": {"url": "hunter2"}}}}),
            "remove this setting",
        ),
        (
            json!({"backends": {"main": {"kind": "in-process",
                "storage": {"kind": "postgres", "url": "postgres://hunter2"}}}}),
            "PH_REACTOR_DATABASE_URL",
        ),
        (
            json!({"backends": {"main": {"kind": "in-process", "storage": {"kind": "idb"}}}}),
            "path, postgres or memory",
        ),
    ] {
        let error = deploy(json!({"reactor": reactor})).err().unwrap();
        assert!(
            error.contains(expected) && error.contains("the host team: reactor.backends"),
            "{error}"
        );
        assert!(!error.contains("hunter2"), "{error}");
    }
    // Neither choice may silently move or lose the documents.
    let stored = json!({"backends": {"main": {"kind": "in-process",
        "storage": {"kind": "path", "dataDir": "data"}}}});
    let error = deploy(json!({"reactor": stored,
        "config": {"switchboard": {"storage": {"inMemory": true}}}}))
    .err()
    .unwrap();
    assert!(error.contains("disagree"), "{error}");
    let error = deploy(json!({"reactor": {"workflows": true},
        "config": {"switchboard": {"features": {"workflows": true}}}}))
    .err()
    .unwrap();
    assert!(error.contains("Set it in one place"), "{error}");
}

#[test]
fn several_servers_in_one_host_name_the_command_to_use() {
    let compound = |name: &str, children: Value| {
        json!({"name": name, "children": children,
            "runner": {"module": "@powerhousedao/host-core/runners/compound"}})
    };
    let fail = |root: Value, members: Value| {
        let result = export(root, members).deploy(Sources::default());
        result.unwrap_err().to_string()
    };
    let two = compound("all", json!({"a": {"host": "one"}, "b": {"host": "two"}}));
    let members = json!({"one": host(json!({})), "two": host(json!({}))});
    let error = fail(two, members);
    assert!(
        error.contains("the member b") && error.contains("ph-rs run"),
        "{error}"
    );
    let members = json!({
        "inner": compound("inner", json!({"a": {"host": "one"}})),
        "one": host(json!({})),
    });
    let error = fail(compound("outer", json!({"x": {"host": "inner"}})), members);
    assert!(error.contains("List its members directly"), "{error}");
}

#[test]
fn a_network_address_is_the_choice_of_the_host() {
    for (patch, expected) in [
        (json!({}), "127.0.0.1"),
        (json!({"runner": {"host": "0.0.0.0"}}), "0.0.0.0"),
        (
            json!({"config": {"switchboard": {"server": {"host": "0.0.0.0"}}}}),
            "0.0.0.0",
        ),
        (
            json!({"runner": {"host": "localhost"},
                "config": {"switchboard": {"server": {"host": "0.0.0.0"}}}}),
            "127.0.0.1",
        ),
    ] {
        assert_eq!(deploy(patch).unwrap().0.host.to_string(), expected);
    }
}

#[test]
fn variables_come_from_the_file_or_the_shell_and_stay_out_of_messages() {
    let shell = |name: &str| match name {
        "TEAM" => Some("hunter2".to_owned()),
        "SHORT" => Some("81".to_owned()),
        _ => None,
    };
    let deploy = |appearance: Value, listed: &[(&str, &str)]| {
        let host = json!({"name": "web", "runner": {"module": "@powerhousedao/ph-cli/runners/connect"},
            "reactor": {"backends": {"main": {"kind": "worker"}}},
            "config": {"branding": {"appName": appearance}}});
        let sources = Sources {
            env: listed
                .iter()
                .map(|(k, v)| ((*k).into(), (*v).into()))
                .collect(),
            shell: Some(shell),
            ..Default::default()
        };
        let hidden = sources.hidden.clone();
        (export(host, json!({})).deploy(sources), hidden)
    };
    let name = |deployment: &ph_host::Deployment| {
        deployment.connect.as_ref().unwrap()["connect"]["branding"]["appName"].clone()
    };
    let (found, hidden) = deploy(json!({"$env": "TEAM"}), &[]);
    let found = found.unwrap();
    assert_eq!(name(&found), "hunter2");
    assert!(
        found
            .notices
            .iter()
            .any(|n| n.contains("can read") && n.ends_with("TEAM."))
    );
    let shown = hidden.json(&json!(found));
    assert_eq!(
        shown["connect"]["connect"]["branding"]["appName"],
        "${TEAM}"
    );
    assert!(!shown.to_string().contains("hunter2"));
    assert_eq!(hidden.text("at hunter2/x"), "at ${TEAM}/x");
    let error = hidden.error(anyhow::anyhow!("bad hunter2").context("start"));
    assert_eq!(format!("{error:#}"), "start: bad ${TEAM}");

    let (found, _) = deploy(json!({"$env": "TEAM"}), &[("TEAM", "listed")]);
    assert_eq!(name(&found.unwrap()), "listed");

    let (found, hidden) = deploy(json!({"$concat": ["at ", {"$env": "SHORT"}]}), &[]);
    let found = found.unwrap();
    assert_eq!(name(&found), "at 81");
    assert!(!hidden.json(&json!(found)).to_string().contains("at 81"));

    let (found, _) = deploy(json!({"$env": "ABSENT"}), &[]);
    let error = format!("{:#}", found.unwrap_err());
    assert!(
        error.contains("missing declared host variable ABSENT") && error.contains("--variables"),
        "{error}"
    );
}

#[test]
fn a_private_server_keeps_its_owner_and_its_credentials() {
    let (server, notices) = layer(json!({
        "auth": {"enabled": true, "ownerClaim": true, "offlineCredentials": false}
    }))
    .unwrap();
    assert_eq!(server.owner_claim, Some(true));
    assert_eq!(server.offline_credentials, Some(false));
    assert!(notices.is_empty(), "{notices:?}");
    let (server, _) = layer(json!({"auth": {"enabled": true}})).unwrap();
    assert!(server.owner_claim.is_none() && server.offline_credentials.is_none());
}
