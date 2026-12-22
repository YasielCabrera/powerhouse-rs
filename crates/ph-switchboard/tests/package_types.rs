//! A package schema names scalars and the state types of installed models.
use anyhow::{Result, ensure};
use ph_packages::{Artifact, Binding, ExtensionEntry, ModelPin, PackageManifest};
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Builder, Config, Switchboard};
use serde_json::{Value, json};
use std::path::PathBuf;

fn write(
    name: &str,
    path: &str,
    fill: impl FnOnce(&mut PackageManifest) -> Result<()>,
) -> Result<(tempfile::TempDir, PathBuf)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let files = tempfile::tempdir_in(root.join("target"))?;
    let target = files.path().join("package.ts");
    std::fs::copy(root.join(path), target)?;
    let mut package = PackageManifest::new(name);
    package
        .artifacts
        .push(Artifact::capture(files.path(), "package.ts")?);
    fill(&mut package)?;
    let manifest = files.path().join("powerhouse.json");
    std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
    Ok((files, manifest))
}
fn goals() -> Result<(tempfile::TempDir, PathBuf)> {
    write(
        "goals",
        "crates/ph-switchboard/tests/fixtures/types.ts",
        |package| {
            package.extensions.push(ExtensionEntry {
                kind: "subgraph".into(),
                export: "Goals".into(),
                path: "package.ts".into(),
                options: json!({}),
            });
            Ok(())
        },
    )
}
fn sprint() -> Result<(tempfile::TempDir, PathBuf)> {
    write("sprint", "interop/sprint.ts", |package| {
        package.models.push(Binding::Node {
            path: "package.ts".into(),
            export: "Sprint".into(),
            args: vec![],
            provides: vec![ModelPin::new(&ph_examples::sprint()?)?],
        });
        Ok(())
    })
}
fn config() -> Config {
    let mut config = Config::default();
    config.node.memory = true;
    config.node.examples = false;
    config.server.port = 0;
    config
}
/// A token of somebody who may change packages.
fn operator(config: &mut Config) -> Result<String> {
    let address = "0x0000000000000000000000000000000000001234";
    let key = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        network_id: "eip155".into(),
        chain_id: 1,
        expires_at: None,
    };
    config.authorization.policy = ph_identity::AuthorizationPolicy::AdminOnly;
    config.authorization.admins.push(address.into());
    config.node.credentials()?.grant(&claims, None)?;
    Ok(key.bearer(address, "eip155", 1, now(), 180, None)?)
}
async fn ask(server: &Switchboard, route: &str, query: &str) -> Result<Value> {
    send(server, route, query, None).await
}
async fn send(
    server: &Switchboard,
    route: &str,
    query: &str,
    token: Option<&str>,
) -> Result<Value> {
    let mut request = reqwest::Client::new()
        .post(format!("{}/graphql{route}", server.url()))
        .json(&json!({ "query": query }));
    if let Some(token) = token {
        request = request.header("authorization", token);
    }
    Ok(request.send().await?.json().await?)
}
#[tokio::test]
async fn a_package_serves_shared_scalars_and_a_state_type() -> Result<()> {
    let (_goals, goals) = goals()?;
    let (_sprint, sprint) = sprint()?;
    let mut config = config();
    config.node.packages = vec![goals, sprint];
    let server = Builder::new(config).start().await?;
    let client = &server.app.runtime.client;
    let doc = client.create_named(ph_examples::SPRINT, "Team").await?;
    let goal = ph_sdk::Action::new("SET_GOAL", json!({"goal":"Ship"}));
    client.apply(&doc.key(), goal).await?;
    let query = format!(
        r#"{{goalClock goalEcho(value:{{a:[1]}}) goalState(id:"{}"){{__typename goal tasks{{id}}}}}}"#,
        doc.header.id
    );
    for route in ["", "/goals"] {
        assert_eq!(
            ask(&server, route, &query).await?,
            json!({"data":{"goalClock":"2026-01-02T03:04:05.000Z","goalEcho":{"a":[1]},
                "goalState":{"__typename":"Sprint_SprintState","goal":"Ship","tasks":[]}}}),
            "{route}"
        );
    }
    server.stop().await
}

#[tokio::test]
async fn a_model_stays_while_a_package_uses_its_types() -> Result<()> {
    let (files, goals) = goals()?;
    let (_sprint, sprint) = sprint()?;
    let mut config = config();
    config.node.memory = false;
    config.node.data_dir = files.path().join("data");
    config.node.catalog = vec![
        ph_runtime::Approved::local(&goals),
        ph_runtime::Approved::local(&sprint),
    ];
    let token = operator(&mut config)?;
    let server = Builder::new(config).start().await?;
    let install = |name: &str| {
        format!(r#"mutation{{Packages{{installPackage(name:"{name}"){{documentModelsLoaded}}}}}}"#)
    };
    let remove = |name: &str| format!(r#"mutation{{Packages{{uninstallPackage(name:"{name}")}}}}"#);
    let missing = "subgraph goals uses the type Sprint_SprintState";

    let early = send(&server, "", &install("goals"), Some(&token)).await?;
    ensure!(early["errors"].to_string().contains(missing), "{early}");
    for name in ["sprint", "goals"] {
        let done = send(&server, "", &install(name), Some(&token)).await?;
        ensure!(done["errors"].is_null(), "{done}");
    }
    let types = r#"{goalClock __type(name:"Sprint_SprintState"){name}}"#;
    let served = json!({"data":{"goalClock":"2026-01-02T03:04:05.000Z","__type":{"name":"Sprint_SprintState"}}});
    assert_eq!(send(&server, "/goals", types, Some(&token)).await?, served);

    let held = send(&server, "", &remove("sprint"), Some(&token)).await?;
    ensure!(held["errors"].to_string().contains(missing), "{held}");
    assert_eq!(send(&server, "/goals", types, Some(&token)).await?, served);
    for name in ["goals", "sprint"] {
        let done = send(&server, "", &remove(name), Some(&token)).await?;
        ensure!(done["errors"].is_null(), "{done}");
    }
    server.stop().await
}
