use anyhow::{Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Builder, Config};
use serde_json::json;
use std::path::PathBuf;
#[tokio::test]
async fn packages_share_analytics_and_chunked_authorized_attachments() -> Result<()> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let tmp = tempfile::tempdir_in(root.join("target"))?;
    let mut package = PackageManifest::new("@sample/studies");
    let name = "resources.ts";
    std::fs::copy(root.join("interop").join(name), tmp.path().join(name))?;
    package.artifacts.push(Artifact::capture(tmp.path(), name)?);
    package.extensions.push(ExtensionEntry {
        kind: "subgraph".into(),
        export: "Resources".into(),
        path: name.into(),
        options: json!({}),
    });
    let file = tmp.path().join("package.json");
    std::fs::write(&file, serde_json::to_vec(&package)?)?;
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.data_dir = tmp.path().join("state");
    cfg.server.port = 0;
    cfg.server.public_url = Some("https://switchboard.test".into());
    cfg.node.packages.push(file);
    cfg.authorization.audience = Some("resources".into());
    let key = AppKey::generate();
    let address = "0x0000000000000000000000000000000000001234";
    cfg.authorization.admins.push(address.into());
    cfg.authorization.policy = ph_identity::AuthorizationPolicy::DocumentPermissions;
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        network_id: "eip155".into(),
        chain_id: 1,
        expires_at: None,
    };
    let token = key.bearer(address, "eip155", 1, now(), 180, Some("resources"))?;
    cfg.node.credentials()?.grant(&claims, None)?;
    let mut builder = Builder::new(cfg);
    builder.javascript.output = ph_extensions::Output::Print;
    let app = builder.prepare().await?;
    let actor = app.api.host.authenticate(Some(&token))?;
    for q in ["mutation{noteMetric}", "mutation{attachReport}"] {
        let response = app.api.execute("resources", Default::default(), q).await?;
        ensure!(!response.errors.is_empty(), "must reject anonymous writes");
        if q.contains("attachReport") {
            assert_eq!(response.errors[0].message, "Authentication required");
        }
    }
    let request = |q: &'static str| app.api.execute("resources", actor.clone(), q);
    let result = request("mutation{noteMetric}").await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.data.into_json()?["noteMetric"], 1);
    let result = request("{showMetric}").await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(
        result.data.into_json()?["showMetric"],
        "studio/release 2026-03-01 17 Field team"
    );
    let result = app
        .api
        .execute(
            "analytics",
            actor.clone(),
            "{analytics{dimensions{name values{label}}}}",
        )
        .await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert!(result.data.into_json()?.to_string().contains("Field team"));
    let cache = app.attachments.as_ref().unwrap();
    let upload = request("mutation{attachReport}").await?;
    ensure!(upload.errors.is_empty(), "{:?}", upload.errors);
    let hash =
        ph_attachments::parse_ref(upload.data.into_json()?["attachReport"].as_str().unwrap())?;
    assert_eq!(cache.stat(&hash).await?.size_bytes, 1200003);
    let many = request("mutation{attachMany}").await?;
    ensure!(many.errors.is_empty(), "{:?}", many.errors);
    assert_eq!(many.data.into_json()?["attachMany"], 9);
    let abort = request("mutation{abortReport}").await?;
    ensure!(abort.errors.is_empty(), "{:?}", abort.errors);
    let hash = abort.data.into_json()?["abortReport"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(cache.get(&hash).await.is_err());
    app.close().await
}
