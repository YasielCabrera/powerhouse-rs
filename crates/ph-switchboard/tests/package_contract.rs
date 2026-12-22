//! The host names the members that it does not give to package code.
use anyhow::{Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_switchboard::{Builder, Config};
use serde_json::{Value, json};
use std::path::PathBuf;

#[tokio::test]
async fn an_unsupported_member_is_named() -> Result<()> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let files = tempfile::tempdir_in(root.join("target"))?;
    std::fs::copy(
        root.join("crates/ph-switchboard/tests/fixtures/contract.ts"),
        files.path().join("contract.ts"),
    )?;
    let mut package = PackageManifest::new("contract");
    package
        .artifacts
        .push(Artifact::capture(files.path(), "contract.ts")?);
    for (kind, export) in [("subgraph", "Contract"), ("plugin", "plugin")] {
        package.extensions.push(ExtensionEntry {
            kind: kind.into(),
            export: export.into(),
            path: "contract.ts".into(),
            options: json!({}),
        });
    }
    let manifest = files.path().join("powerhouse.json");
    std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
    let mut config = Config::default();
    config.node.memory = true;
    config.node.packages = vec![manifest];
    config.server.port = 0;
    let mut builder = Builder::new(config);
    builder.javascript.output = ph_extensions::Output::Print;
    let server = builder.start().await?;

    let ask = async |field: &str, path: &str| -> Result<String> {
        let query = format!(r#"{{{field}(path:"{path}")}}"#);
        let answer: Value = reqwest::Client::new()
            .post(format!("{}/graphql", server.url()))
            .json(&json!({ "query": query }))
            .send()
            .await?
            .json()
            .await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        Ok(answer["data"][field].as_str().unwrap_or_default().into())
    };
    for (field, path, name) in [
        (
            "graph",
            "args.graphqlManager.registerSubgraph",
            "graphqlManager",
        ),
        ("graph", "args.syncManager.list", "syncManager"),
        ("graph", "args.syncServingGate.serves", "syncServingGate"),
        ("graph", "args.inspection.queue", "inspection"),
        (
            "graph",
            "args.credentials.invalidateCredential",
            "credentials",
        ),
        (
            "graph",
            "args.authorizationService.other",
            "authorizationService",
        ),
        ("graph", "ctx.db", "ctx.db"),
        ("graph", "ctx.driveId", "ctx.driveId"),
        ("plugin", "ctx.renown", "ctx.renown"),
        ("plugin", "ctx.workflows", "ctx.workflows"),
        (
            "plugin",
            "ctx.graphqlManager.updateRouter",
            "graphqlManager.updateRouter",
        ),
        (
            "plugin",
            "ctx.api.authService.verifyBearer",
            "ctx.api.authService",
        ),
        (
            "plugin",
            "ctx.api.readiness.markReady",
            "ctx.api.readiness.markReady",
        ),
        ("plugin", "ctx.api.httpServer", "ctx.api.httpServer"),
        ("plugin", "ctx.api.attachments", "ctx.api.attachments"),
        ("plugin", "ctx.config.auth", "ctx.config.auth"),
        ("plugin", "ctx.options.dbPath", "ctx.options.dbPath"),
        (
            "plugin",
            "ctx.reactorClientModule.eventBus",
            "ctx.reactorClientModule.eventBus",
        ),
    ] {
        let answer = ask(field, path).await?;
        ensure!(
            answer.starts_with(&format!("error: {name}")) && answer.contains("is not supported"),
            "{path}: {answer}"
        );
    }
    // Copying an unsupported service does not use it.
    for (field, path, kind) in [
        ("graph", "args.graphqlManager", "object"),
        ("graph", "args.readClient.get", "function"),
        ("graph", "ctx.clients.read.get", "function"),
        ("plugin", "ctx.read.get", "function"),
        ("plugin", "ctx.logger.verbose", "function"),
        ("plugin", "ctx.options.port", "number"),
        ("plugin", "ctx.options.configFile", "string"),
        ("plugin", "ctx.api.authService", "object"),
        ("plugin", "ctx.api.authorizationService.canRead", "function"),
        (
            "plugin",
            "ctx.api.graphqlManager.registerSubgraph",
            "function",
        ),
        ("plugin", "ctx.api.readableDocuments.filterFor", "function"),
        ("plugin", "ctx.api.readiness.isReady", "function"),
        ("plugin", "ctx.api.relationalDb", "object"),
        ("plugin", "ctx.api.requireAuthenticatedCaller", "boolean"),
    ] {
        assert_eq!(ask(field, path).await?, kind, "{path}");
    }
    server.stop().await
}
