use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_sdk::{Action, Propagation, system_models};
use ph_switchboard::{Builder, Config, runtime::Runtime};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
#[allow(dead_code)]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
fn package(db: Value, processor: bool) -> Result<(tempfile::TempDir, Config)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let tmp = tempfile::tempdir_in(root.join("target"))?;
    let path = "relational.ts";
    std::fs::copy(root.join("interop").join(path), tmp.path().join(path))?;
    let mut pkg = PackageManifest::new("@sample/goals");
    pkg.artifacts.push(Artifact::capture(tmp.path(), path)?);
    for (kind, export) in [("subgraph", "Goals"), ("processor", "processorFactory")] {
        if !processor && kind == "processor" {
            continue;
        }
        pkg.extensions.push(ExtensionEntry {
            kind: kind.into(),
            export: export.into(),
            path: path.into(),
            options: db.clone(),
        });
    }
    let manifest = tmp.path().join("powerhouse.json");
    std::fs::write(&manifest, serde_json::to_vec(&pkg)?)?;
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.memory = true;
    cfg.node.packages = vec![manifest];
    cfg.server.port = 0;
    Ok((tmp, cfg))
}
#[tokio::test]
async fn standalone_package_can_create_a_namespaced_table_at_setup() -> Result<()> {
    let (_tmp, cfg) = package(json!({"database":"memory"}), false)?;
    let mut builder = Builder::new(cfg);
    builder.javascript.inherit_stderr = true;
    builder.javascript.timeout = Duration::from_secs(30);
    let app = builder.prepare().await?;
    ensure!(app.api.routes().iter().any(|r| r.ends_with("goals")));
    app.close().await
}
/// The projected goals, read as the operator. An anonymous caller of the
/// subgraph cannot see protected documents.
fn goals(pg: &support::Cluster) -> Result<BTreeMap<String, String>> {
    let query = |sql: &str| -> Result<String> {
        let out = support::command("psql")
            .args(["--no-psqlrc", "-AtF", "\t", "-c", sql, &pg.url()])
            .output()?;
        let error = String::from_utf8_lossy(&out.stderr);
        ensure!(out.status.success(), "psql: {error}");
        Ok(String::from_utf8(out.stdout)?)
    };
    let found =
        query("SELECT table_schema FROM information_schema.tables WHERE table_name='goals'")?;
    let schema = found.trim();
    if schema.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows = query(&format!(r#"SELECT id,goal FROM "{schema}".goals"#))?;
    let split = |line: &str| line.split_once('\t').map(|(a, b)| (a.into(), b.into()));
    Ok(rows.lines().filter_map(split).collect())
}
async fn projected(pg: &support::Cluster, id: &str, goal: Option<&str>) -> Result<()> {
    let wait = async {
        while goals(pg)?.get(id).map(String::as_str) != goal {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    };
    let limit = tokio::time::timeout(Duration::from_secs(12), wait).await;
    limit.with_context(|| format!("expected {goal:?} for {id}"))?
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn processor_and_subgraph_use_a_shared_operator_database() -> Result<()> {
    let pg = support::Cluster::start();
    for policy in [
        AuthorizationPolicy::Open,
        AuthorizationPolicy::AdminOnly,
        AuthorizationPolicy::DocumentPermissions,
    ] {
        check_policy(&pg, policy)
            .await
            .with_context(|| format!("{policy:?}"))?;
    }
    Ok(())
}
async fn check_policy(pg: &support::Cluster, policy: AuthorizationPolicy) -> Result<()> {
    let (tmp, mut cfg) = package(json!({}), true)?;
    cfg.node.memory = false;
    cfg.node.data_dir = tmp.path().join("data");
    cfg.authorization.policy = policy;
    cfg.authorization.protected_by_default = true;
    if policy != AuthorizationPolicy::Open {
        cfg.authorization.admins = vec!["0x000000000000000000000000000000000000aaaa".into()];
    }
    let start = || {
        let mut builder = Builder::new(cfg.clone());
        builder.javascript.inherit_stderr = true;
        builder
            .javascript
            .environment
            .insert("PH_EXTENSION_DATABASE_URL".into(), pg.url().into());
        builder.start()
    };
    let sb = start().await?;
    let client = &sb.app.runtime.client;
    let drive = client.create_named(system_models::DRIVE, "Studio").await?;
    let doc = client
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Board", None)
        .await?;
    let id = &doc.header.id;
    for goal in ["First", "Revised"] {
        client
            .apply(&doc.key(), Action::new("SET_GOAL", json!({"goal":goal})))
            .await?;
        projected(pg, id, Some(goal)).await?;
        let query = format!(r#"{{projectedGoal(id:"{id}")}}"#);
        let result = reqwest::Client::new()
            .post(format!("{}/graphql/goals", sb.url()))
            .json(&json!({"query":query}))
            .send()
            .await?
            .json::<Value>()
            .await?;
        if policy == AuthorizationPolicy::Open {
            ensure!(result["data"]["projectedGoal"] == goal, "{result}");
        } else {
            // The processor reads everything. A caller of the subgraph does not.
            ensure!(result["errors"].is_array(), "{result}");
            ensure!(!result.to_string().contains(goal), "{result}");
        }
    }
    sb.stop().await?;

    // Purge while no processor runs. The next start owes the delivery.
    let runtime = Runtime::open(cfg.node.clone()).await?;
    runtime
        .client
        .delete(&doc.key(), Propagation::Orphan)
        .await?;
    runtime.reactor().purge(id).await?;
    runtime.close().await?;
    projected(pg, id, Some("Revised")).await?;
    let sb = start().await?;
    projected(pg, id, None).await?;
    sb.stop().await
}
