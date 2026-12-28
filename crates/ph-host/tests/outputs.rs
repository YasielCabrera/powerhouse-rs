//! What a host tells to the others, and how these read it.
use anyhow::{Context, Result};
use ph_host::{
    Export, Server, Sources,
    runs::{Absent, NoOutputs, Producers},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

const SWITCHBOARD: &str = "@powerhousedao/ph-cli/runners/switchboard";
const CONNECT: &str = "@powerhousedao/ph-cli/runners/connect";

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

/// Write a record of this process, which runs.
fn record(folder: &Path, name: &str, project: &str, started: &str, rest: Value) -> Result<()> {
    let mut record = json!({"version": 2, "host": name, "projectName": project,
        "kind": "reactor", "verb": "run", "pid": std::process::id(), "startedAt": started});
    let fields = record.as_object_mut().context("record")?;
    fields.extend(rest.as_object().context("rest")?.clone());
    let folder = folder.join(".ph/run");
    std::fs::create_dir_all(&folder)?;
    let path = folder.join(format!("{name}.json"));
    Ok(std::fs::write(path, record.to_string())?)
}
fn compound(key: &str, port: u16) -> Value {
    json!({"kind": "compound", "members": {key: {"host": "api", "runnerModule": SWITCHBOARD,
        "kind": "reactor", "verb": "run", "outputs": switchboard(port)}}})
}

#[test]
fn a_host_reads_the_outputs_of_the_only_running_producer() -> Result<()> {
    let now = ph_wire::timestamp();
    let long_ago = "2000-01-01T00:00:00.000Z";
    let dir = tempfile::tempdir()?;
    let folder = |name: &str| dir.path().join(name);
    let (own, one, two) = (folder("own"), folder("one"), folder("two"));
    // The own folder and a repeated one do not count twice.
    let others = [&own, &one, &one, &two].map(Clone::clone);
    let producers = Producers::new(&own, "team", others)?;
    let ask = |member| -> Result<Value, NoOutputs> {
        let found = producers.find("api", "team-api", member);
        found.map(Value::from).map_err(|e| e.downcast().unwrap())
    };
    let single = |port| json!({"outputs": switchboard(port)});
    let absent = |result: Result<Value, NoOutputs>| {
        let error = result.unwrap_err();
        let text = error.to_string();
        assert!(text.contains("Start it first: ph-rs run api."), "{text}");
        match error {
            NoOutputs::NotRunning { reason, .. } => reason,
            error => panic!("{error}"),
        }
    };
    let several = |result: Result<Value, NoOutputs>, labels: [&str; 2]| {
        let text = result.unwrap_err().to_string();
        for part in labels.into_iter().chain(["ph-rs run api"]) {
            assert!(text.contains(part), "{part}: {text}");
        }
    };

    assert!(matches!(absent(ask(None)), Absent::NoRecord));
    record(&own, "team-api", "team", long_ago, single(1))?;
    assert!(matches!(absent(ask(None)), Absent::Ended));
    record(&own, "team-api", "other", &now, single(1))?;
    assert!(matches!(absent(ask(None)), Absent::Foreign(project) if project == "other"));

    record(&one, "team-api", "team", &now, single(2))?;
    assert_eq!(ask(None).unwrap(), switchboard(2));
    record(&two, "all", "team", &now, compound("main", 3))?;
    several(ask(None), ["\"team-api\" (process", "\"main\" of \"all\""]);
    // A token with a member reads only compound hosts.
    assert_eq!(ask(Some("main")).unwrap(), switchboard(3));
    absent(ask(Some("second")));
    record(&own, "more", "team", &now, compound("main", 4))?;
    several(ask(Some("main")), ["of \"more\"", "of \"all\""]);

    // The host on its own in the own folder comes first.
    record(&own, "team-api", "team", &now, single(5))?;
    assert_eq!(ask(None).unwrap(), switchboard(5));
    Ok(())
}

#[test]
fn a_site_reads_a_running_server_once_and_only_on_its_own() -> Result<()> {
    let config = json!({"renown": {"switchboardUrl": output("api", json!(["endpoints", "graphql"]))},
        "drives": {"defaultDrives": [{"url": output("api", json!(["drives", "team", "url"]))}]}});
    let web = json!({"name": "web", "runner": {"module": CONNECT}, "config": config});
    let asked = std::rc::Rc::new(std::cell::Cell::new(0));
    let sources = || {
        let asked = asked.clone();
        Sources {
            running: Some(Box::new(move |host, member| {
                assert_eq!((host, member), ("api", None));
                asked.set(asked.get() + 1);
                Ok(switchboard(7))
            })),
            ..Default::default()
        }
    };
    let site = deploy(web.clone(), sources())?.connect.context("no site")?;
    let drive = &site["connect"]["drives"]["defaultDrives"][0]["url"];
    assert_eq!(drive, "http://localhost:7/d/t1");
    assert_eq!(asked.get(), 1);

    let compound = json!({
        "format": "ph-host-export", "version": 1, "name": "all",
        "project": {"name": "team", "root": "/project"},
        "host": {"name": "all", "runner": {"module": "@powerhousedao/host-core/runners/compound"},
            "children": {"web": {"host": "web"}}},
        "members": {"web": web},
    });
    let compound = Export::read(compound.to_string().as_bytes())?;
    let error = format!("{:#}", compound.deploy(sources()).unwrap_err());
    assert!(error.contains("\"api\" are not known here"), "{error}");
    assert_eq!(asked.get(), 1);
    Ok(())
}
