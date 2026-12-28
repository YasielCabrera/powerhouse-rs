//! What a host tells to the others, and how these read it.
use anyhow::{Context, Result};
use ph_host::{Export, Server, Sources};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const SWITCHBOARD: &str = "@powerhousedao/ph-cli/runners/switchboard";

fn output(host: &str, path: Value) -> Value {
    json!({"$output": {"host": host, "path": path}})
}
/// The outputs of a Switchboard without the MCP plugin.
fn switchboard(port: u16) -> Value {
    let origin = format!("http://localhost:{port}");
    json!({
        "origin": origin,
        "endpoints": {"graphql": format!("{origin}/graphql")},
        "drives": {"team": {"id": "t1", "url": format!("{origin}/d/t1")}},
    })
}
fn resolve(input: Value) -> Result<Value, String> {
    let outputs = [(("api".into(), "api".into()), switchboard(1))];
    let sources = Sources {
        outputs: outputs.into(),
        ..Default::default()
    };
    let resolved = sources.resolve(&input);
    resolved.map_err(|error| format!("{error:#}"))
}

#[test]
fn an_absent_optional_output_leaves_its_property_out() {
    let mcp = output("api", json!(["endpoints", "mcp"]));
    let over = json!({"$map": {"over": mcp, "to": {"$item": []}}});
    let resolved = resolve(json!({"mcp": mcp, "all": over, "name": "web"}));
    assert_eq!(resolved, Ok(json!({"name": "web"})));

    let map = json!({"$map": {"over": output("api", json!(["drives"])), "to": mcp}});
    for (input, part) in [
        (json!({"a": [mcp]}), "cannot be an item of a list"),
        (json!({"a": {"$concat": ["x", mcp]}}), "absent $concat"),
        (json!({"a": map}), "cannot be the whole $map template"),
    ] {
        let error = resolve(input).unwrap_err();
        assert!(error.contains(part), "{error}");
    }
}

#[test]
fn a_misspelled_output_is_an_error_that_lists_the_right_ones() {
    for (path, parts) in [
        (
            json!(["endpoints", "mpc"]),
            ["\"api\"", "endpoints.mpc", ": graphql"],
        ),
        (
            json!(["endpoints", "mcp", "url"]),
            ["\"api\"", "endpoints.mcp", ": graphql"],
        ),
        (
            json!(["drives", "tema", "url"]),
            ["\"api\"", "drives.tema", ": team"],
        ),
    ] {
        let error = resolve(json!({"a": output("api", path)})).unwrap_err();
        for part in parts {
            assert!(error.contains(part), "{part}: {error}");
        }
    }
    let error = resolve(output("other", json!([]))).unwrap_err();
    assert!(error.contains("--outputs"), "{error}");
}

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
