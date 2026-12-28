//! What a host tells to the others.
use anyhow::{Context, Result};
use ph_host::{Export, Server, Sources};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const SWITCHBOARD: &str = "@powerhousedao/ph-cli/runners/switchboard";

/// A Switchboard with a drive of its own, one of the workflows plugin and one
/// on another server.
fn server() -> Result<Server> {
    let host = json!({
        "name": "api",
        "runner": {"module": SWITCHBOARD, "plugins": [
            "@powerhousedao/switchboard/plugins/workflows", "notes-plugin",
        ]},
        "reactor": {"drives": [
            {"slug": "team", "projectHash": true},
            {"slug": "far", "remote": {"url": "https://example.org/d/far"}},
        ]},
    });
    deploy(host, Sources::default())?
        .switchboard
        .context("no server")
}
fn deploy(host: Value, sources: Sources) -> Result<ph_host::Deployment> {
    let export = json!({
        "format": "ph-host-export", "version": 1, "name": host["name"], "members": {},
        "project": {"name": "team", "root": "/project"}, "host": host,
    });
    Export::read(export.to_string().as_bytes())?.deploy(sources)
}
fn drives(outputs: &Value) -> Vec<&String> {
    outputs["drives"].as_object().unwrap().keys().collect()
}

#[test]
fn the_outputs_before_and_after_the_start_name_the_same_drives() -> Result<()> {
    let server = server()?;
    let before = server.outputs()?;
    assert_eq!(drives(&before), ["team", "workflows"]);

    let mut node = server.node.clone();
    let ids = |node: &ph_runtime::Config| -> Result<BTreeMap<_, _>> {
        let drives = node.resolve_drives()?.into_iter();
        let local = drives.filter(|drive| drive.remote.is_none());
        Ok(local.map(|d| (d.slug.clone(), d.slug)).collect())
    };
    let origin = "http://localhost:1";
    let after = server.live_outputs(origin, &node, &ids(&node)?)?;
    assert_eq!(drives(&after), drives(&before));

    // The server adds the drives that the package of a plugin declares.
    node.drives.push(serde_json::from_value(
        json!({"slug": "notes", "projectHash": true}),
    )?);
    let after = server.live_outputs(origin, &node, &ids(&node)?)?;
    assert_eq!(drives(&after), ["notes", "team", "workflows"]);
    let notes = &after["drives"]["notes"];
    let served = notes["id"].as_str().context("no id")?;
    assert!(served.starts_with("notes-"), "{served}");
    assert_eq!(notes["url"], format!("{origin}/d/{served}"));
    Ok(())
}
