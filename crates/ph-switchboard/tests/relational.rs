use anyhow::{Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_sdk::{Action, system_models};
use ph_switchboard::{Builder, Config};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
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
#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn processor_and_subgraph_use_a_shared_operator_database() -> Result<()> {
    let pg = support::Cluster::start();
    let (_tmp, cfg) = package(json!({}), true)?;
    let mut builder = Builder::new(cfg);
    builder.javascript.inherit_stderr = true;
    builder
        .javascript
        .environment
        .insert("PH_EXTENSION_DATABASE_URL".into(), pg.url().into());
    let sb = builder.start().await?;
    let client = &sb.app.runtime.client;
    let drive = client.create_named(system_models::DRIVE, "Studio").await?;
    let doc = client
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Board", None)
        .await?;
    for goal in ["First", "Revised"] {
        client
            .apply(&doc.key(), Action::new("SET_GOAL", json!({"goal":goal})))
            .await?;
        let query = format!(r#"{{projectedGoal(id:"{}")}}"#, doc.header.id);
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                let result = reqwest::Client::new()
                    .post(format!("{}/graphql/goals", sb.url()))
                    .json(&json!({"query":query}))
                    .send()
                    .await?
                    .error_for_status()?
                    .json::<Value>()
                    .await?;
                ensure!(result["errors"].is_null(), "{result}");
                if result["data"]["projectedGoal"] == goal {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    }
    sb.stop().await
}
