//! A host file states what its author wants. Each setting works, is reported
//! or stops the import.
use ph_host::{Deployment, Export, Sources, Verb};
use serde_json::{Value, json};

const SWITCHBOARD: &str = "@powerhousedao/ph-cli/runners/switchboard";
const CONNECT: &str = "@powerhousedao/ph-cli/runners/connect";
const COMPOUND: &str = "@powerhousedao/host-core/runners/compound";
const DESKTOP: &str = "@powerhousedao/desktop/runner";

fn sources() -> Sources {
    Sources {
        project_root: "/project".into(),
        user_data: "/data".into(),
        ..Default::default()
    }
}
fn deploy(host: Value, members: Value) -> Result<Deployment, String> {
    start(host, members, Verb::Run)
}
fn start(host: Value, members: Value, verb: Verb) -> Result<Deployment, String> {
    let export = json!({"format": "ph-host-export", "version": 1, "name": "team",
        "project": {"name": "team", "root": "/project"}, "host": host, "members": members});
    Export::read(&serde_json::to_vec(&export).unwrap())
        .and_then(|export| export.deploy(Sources { verb, ..sources() }))
        .map_err(|error| format!("{error:#}"))
}
/// A host with one runner. `settings` adds to it by JSON pointer.
fn host(module: &str, settings: &[(&str, Value)]) -> Value {
    let mut host = json!({"name": "team", "runner": {"module": module}, "reactor": {}});
    if module == CONNECT {
        host["reactor"]["backends"]["main"]["kind"] = "worker".into();
    }
    for (pointer, value) in settings {
        let mut at = &mut host;
        for key in pointer.split('.') {
            at = &mut at[key];
        }
        *at = value.clone();
    }
    host
}
fn single(module: &str, settings: &[(&str, Value)]) -> Result<Deployment, String> {
    deploy(host(module, settings), json!({}))
}
fn compound(module: &str, config: Value) -> Result<Deployment, String> {
    let root = json!({"name": "desktop", "runner": {"module": module}, "config": config,
        "children": {"api": {"host": "switchboard"}, "web": {"host": "connect"}}});
    let members = json!({"switchboard": host(SWITCHBOARD, &[]), "connect": host(CONNECT, &[])});
    deploy(root, members)
}

#[test]
fn an_unknown_setting_stops_the_import_with_its_name() {
    let remote = json!({"kind": "remote", "remote": {"url": "https://example.org/d/team"}});
    for (module, key, value) in [
        (SWITCHBOARD, "runner.prot", json!(7491)),
        (SWITCHBOARD, "reactor.drivez", json!([])),
        (SWITCHBOARD, "reactor.renown.uri", json!("x")),
        (
            SWITCHBOARD,
            "reactor.protocol.featureFlags.undo",
            json!(true),
        ),
        (SWITCHBOARD, "profile.title", json!("x")),
        (SWITCHBOARD, "config.connect", json!({})),
        (CONNECT, "reactor.zzz", json!(1)),
        (CONNECT, "runner.routs", json!("x")),
        (CONNECT, "config.brandng", json!({})),
        (
            CONNECT,
            "config.drives.sections.remote.allowAdds",
            json!(true),
        ),
        (CONNECT, "config.branding.loader.source", json!("a.svg")),
        (CONNECT, "config.pwa.manifest.shortName", json!("x")),
    ] {
        let error = single(module, &[(key, value)]).unwrap_err();
        let expected = format!("the host team: unknown setting {key}, expected ");
        assert!(error.starts_with(&expected), "{key}: {error}");
    }
    let mut backend = remote.clone();
    backend["remote"]["retry"] = json!(1);
    let error = single(CONNECT, &[("reactor.backends.sb", backend)]).unwrap_err();
    assert!(
        error.contains("reactor.backends.sb.remote.retry"),
        "{error}"
    );

    // A wrapper in a compound host has the same keys as its member.
    let root = json!({"name": "desktop", "runner": {"module": COMPOUND},
        "children": {"api": {"host": "switchboard", "runner": {"prot": 1}}}});
    let error = deploy(root, json!({"switchboard": host(SWITCHBOARD, &[])})).unwrap_err();
    let expected = "the member api (team): unknown setting runner.prot";
    assert!(error.starts_with(expected), "{error}");

    let error = compound(DESKTOP, json!({"order": []})).unwrap_err();
    assert!(error.contains("the host desktop: unknown setting config.order"));
}

#[test]
fn an_assistant_host_is_refused_with_what_works() {
    let module = "@powerhousedao/clint/mastra-runner";
    let member = json!({"agent": host(module, &[])});
    let root = json!({"name": "all", "runner": {"module": COMPOUND},
        "children": {"helper": {"host": "agent"}}});
    let alone = single(module, &[]).unwrap_err();
    let shell = single("@powerhousedao/clint/clint-runner", &[]).unwrap_err();
    // That host has no Reactor of its own. A child of it has one.
    assert!(shell.contains("its mastra-runner child"), "{shell}");
    for error in [alone, shell, deploy(root, member).unwrap_err()] {
        for part in ["TypeScript CLI (ph run)", "remote.url", "docs/interop.md"] {
            assert!(error.contains(part), "{error}");
        }
    }
    let error = single("@team/other", &[]).unwrap_err();
    assert!(error.contains("no Rust host adapter for @team/other"));
}

#[test]
fn a_wrong_value_is_named_but_never_repeated() {
    for (module, key, value, expected) in [
        (
            SWITCHBOARD,
            "runner.port",
            json!("hunter2"),
            "from 0 to 65535",
        ),
        (
            SWITCHBOARD,
            "runner.port",
            json!(123_456),
            "from 0 to 65535",
        ),
        (
            SWITCHBOARD,
            "runner.host",
            json!("hunter2"),
            "an IP address",
        ),
        (SWITCHBOARD, "runner.strictPort", Value::Null, "a boolean"),
        (
            SWITCHBOARD,
            "reactor.backends.main.kind",
            json!("hunter2"),
            "`worker`",
        ),
        (SWITCHBOARD, "reactor.renown", json!("hunter2"), "an object"),
        (SWITCHBOARD, "reactor.drives", json!("hunter2"), "a list"),
        (CONNECT, "config.app.logLevel", json!("hunter2"), "`debug`"),
        (CONNECT, "config.home.background", json!(5), "text"),
    ] {
        let error = single(module, &[(key, value.clone())]).unwrap_err();
        let named = format!("the host team: {key} must be ");
        assert!(
            error.starts_with(&named) && error.contains(expected),
            "{key}: {error}"
        );
        assert!(
            !error.contains("hunter2") && !error.contains("123456"),
            "{error}"
        );
    }
    let error = single(SWITCHBOARD, &[("runner.plugins", json!([{"module": 7}]))]).unwrap_err();
    assert!(error.contains("runner.plugins must be a string"), "{error}");
}

#[test]
fn placement_and_start_order_name_existing_parts() {
    let main = ("reactor.backends.main", json!({"kind": "in-process"}));
    for key in ["primary", "newDrives", "drives.team"] {
        let key = format!("reactor.placement.{key}");
        let error = single(SWITCHBOARD, &[main.clone(), (&key, json!("nope"))]).unwrap_err();
        assert!(
            error.contains(&format!("{key} names a backend that is not in")),
            "{error}"
        );
    }
    single(
        SWITCHBOARD,
        &[main, ("reactor.placement.primary", json!("main"))],
    )
    .unwrap();
    let primary = [("reactor.placement.primary", json!("main"))];
    let error = single(CONNECT, &primary).unwrap_err();
    assert!(error.contains("reactor.placement.newDrives"), "{error}");

    for (order, expected) in [
        (
            json!(["nope"]),
            "config.startOrder.0 names no member. Members: api, web",
        ),
        (
            json!(["api", "api"]),
            "config.startOrder.1 names the member api again",
        ),
    ] {
        for module in [COMPOUND, DESKTOP] {
            let error = compound(module, json!({"startOrder": order})).unwrap_err();
            assert_eq!(error, format!("the host desktop: {expected}"));
        }
    }
    compound(DESKTOP, json!({"startOrder": ["api", "web"]})).unwrap();
}

#[test]
fn a_host_turns_on_the_workflow_screens_as_in_typescript() {
    let plugin = "@powerhousedao/connect/plugins/workflows";
    let generic = "@powerhousedao/connect/plugins/generic";
    let on = ("reactor.workflows", json!(true));
    let site = |settings: &[(&str, Value)]| {
        let deployment = single(CONNECT, settings).unwrap();
        assert_eq!(deployment.notices, Vec::<String>::new());
        deployment.connect.unwrap()["connect"].clone()
    };
    let enabled = |settings: &[(&str, Value)]| site(settings)["app"]["workflowsEnabled"].clone();
    assert_eq!(enabled(&[]), Value::Null);
    assert_eq!(enabled(std::slice::from_ref(&on)), json!(true));
    // The config of the host wins over its reactor block.
    for own in [true, false] {
        let own = json!(own);
        let settings = [
            ("reactor.workflows", json!(own == false)),
            ("config.app.workflowsEnabled", own.clone()),
        ];
        assert_eq!(enabled(&settings), own);
    }
    // A list of plugins decides alone.
    assert_eq!(
        enabled(&[on, ("runner.plugins", json!([generic]))]),
        json!(false)
    );
    let link = "https://example.org/d/workflows";
    let entry = json!([{"module": plugin, "config": {"drive": link, "name": "Flows"}}]);
    let connect = site(&[("runner.plugins", entry)]);
    assert_eq!(connect["app"]["workflowsEnabled"], json!(true));
    let drives = &connect["drives"]["defaultDrives"];
    assert_eq!(
        *drives,
        json!([{"url": link, "name": "Flows", "icon": null}])
    );
    let declared = json!([{"slug": "flows", "name": "Own name", "remote": {"url": link}}]);
    let entry = json!([{"module": plugin, "config": {"drive": link, "name": "Flows"}}]);
    let connect = site(&[("runner.plugins", entry), ("reactor.drives", declared)]);
    assert_eq!(
        connect["drives"]["defaultDrives"],
        json!([{"url": link, "name": "Own name", "icon": null}])
    );
    let wrong = json!([{"module": plugin, "config": {"drive": "workflows"}}]);
    let error = single(CONNECT, &[("runner.plugins", wrong)]).unwrap_err();
    assert!(error.contains("must be the address of a drive"), "{error}");
}

#[test]
fn connect_refuses_remote_backends_that_do_not_fit() {
    let remote = |url: &str| json!({"kind": "remote", "remote": {"url": url}});
    let none = json!({});
    let (a, b) = (
        remote("https://a.example/d/one"),
        remote("https://b.example/d/two"),
    );
    let two = json!({"a": a, "b": b});
    let error = single(CONNECT, &[("reactor.backends", two.clone())]).unwrap_err();
    assert!(error.contains("Set reactor.placement.newDrives"), "{error}");
    let new = ("reactor.placement.newDrives", json!("a"));
    let place = |drives: Value| ("reactor.placement.drives", drives);
    let all = ("reactor.backends", two);
    let drives = (
        "config.drives.defaultDrives",
        json!([{"url": "https://a.example/d/one"}]),
    );
    single(
        CONNECT,
        &[
            all.clone(),
            new.clone(),
            place(json!({"one": "a"})),
            drives.clone(),
        ],
    )
    .unwrap();
    let wrong = [all, new.clone(), place(json!({"one": "b"})), drives];
    let error = single(CONNECT, &wrong).unwrap_err();
    assert!(error.contains("but the drive is on a"), "{error}");
    let twins = json!({"a": a, "b": remote("https://a.example/d/two")});
    let error = single(CONNECT, &[("reactor.backends", twins), new]).unwrap_err();
    assert!(error.contains("same Switchboard"), "{error}");
    let local = json!({"kind": "worker", "remote": {"realtime": false}});
    let error = single(CONNECT, &[("reactor.backends.main", local)]).unwrap_err();
    assert!(
        error.contains("remote.realtime applies only to a remote"),
        "{error}"
    );
    let empty = json!({"kind": "remote", "remote": none});
    let error = single(CONNECT, &[("reactor.backends.main", empty)]).unwrap_err();
    assert!(
        error.contains("reactor.backends.main.remote.url is missing"),
        "{error}"
    );
    let drive = json!([{"slug": "x", "remote": {"url": "https://a.example/graphql"}}]);
    let error = single(CONNECT, &[("reactor.drives", drive)]).unwrap_err();
    assert!(error.contains("reactor.drives.0.remote.url"), "{error}");
}

#[test]
fn a_valid_setting_without_an_effect_is_reported() {
    for (module, key, value) in [
        (SWITCHBOARD, "runner.strictPort", json!(false)),
        (SWITCHBOARD, "runner.dev", json!(true)),
        (SWITCHBOARD, "runner.outDir", json!("dist")),
        (SWITCHBOARD, "runner.defaultVerb", json!("dev")),
        (SWITCHBOARD, "reactor.router", json!({"probeTimeoutMs": 5})),
        (SWITCHBOARD, "reactor.namespace", json!("team")),
        (CONNECT, "reactor.router", json!({"probeTimeoutMs": 5})),
        (CONNECT, "runner.openBrowser", json!(true)),
        (CONNECT, "runner.host", json!("0.0.0.0")),
        (CONNECT, "runner.routes", json!("routes")),
        (
            CONNECT,
            "runner.proxy",
            json!({"target": "http://localhost:4001"}),
        ),
        (CONNECT, "runner.devPlugins", json!(["./plugin.js"])),
        (CONNECT, "runner.cspRegistrySync", json!(true)),
        (CONNECT, "config.packages.externalEnabled", json!(true)),
        (
            SWITCHBOARD,
            "config.switchboard.attachments.downloadTargetMaxTtlSeconds",
            json!(60),
        ),
    ] {
        let deployment = single(module, &[(key, value)]).unwrap();
        let expected = format!("the host team: {key} has no effect here. ");
        assert!(
            deployment.notices.iter().any(|n| n.starts_with(&expected)),
            "{key}: {:?}",
            deployment.notices
        );
    }
    let local = json!({"main": {"kind": "worker", "storage": {"kind": "idb", "dataDir": "x", "url": "y"},
        "readModel": {"url": "z"},
        "packages": {"specs": ["a"], "dynamic": true, "cdnUrl": "https://a.example"}}});
    let notices = single(CONNECT, &[("reactor.backends", local)])
        .unwrap()
        .notices;
    let notices = notices.join("\n");
    for key in [
        "storage.dataDir",
        "storage.url",
        "readModel",
        "packages.specs",
        "packages.dynamic",
        "packages.cdnUrl",
    ] {
        let key = format!("reactor.backends.main.{key} has no effect");
        assert!(notices.contains(&key), "{key}: {notices}");
    }
    let backends = json!({"main": {"kind": "in-process"}});
    let placed = [
        ("reactor.backends", backends),
        ("reactor.placement.drives.team", json!("main")),
    ];
    let notices = single(SWITCHBOARD, &placed).unwrap().notices;
    assert!(notices[0].contains("reactor.placement has no effect"));

    // What the server does anyway needs no notice.
    let quiet = [
        ("runner.strictPort", json!(true)),
        ("runner.dev", json!(false)),
        ("runner.defaultVerb", json!("serve")),
    ];
    for module in [SWITCHBOARD, CONNECT] {
        let quiet = &quiet[..if module == CONNECT { 1 } else { 3 }];
        assert!(single(module, quiet).unwrap().notices.is_empty());
    }
    let wiring = json!({"runtimeRecord": false, "cspRegistrySync": true});
    let notices = compound(DESKTOP, wiring).unwrap().notices.join("\n");
    assert!(notices.contains("config.runtimeRecord") && notices.contains("config.cspRegistrySync"));
}

#[test]
fn connect_keeps_the_settings_that_it_has() {
    let settings = [
        (
            "config.branding",
            json!({"appName": "Team", "loader": {"src": "a.svg", "size": null}}),
        ),
        (
            "config.home.background",
            json!({"color": {"light": "#fff"}, "layers": [
            {"src": "a.png", "width": "40%", "position": {"top": 4}}]}),
        ),
        ("config.reactor.featureFlags.documentDecisions", json!(true)),
        (
            "config.pwa",
            json!({"manifest": {"short_name": "Team"},
            "navigateFallbackDenylist": ["/a", {"source": "^/b"}]}),
        ),
        ("reactor.namespace", json!("team-space")),
    ];
    let connect = single(CONNECT, &settings).unwrap().connect.unwrap()["connect"].clone();
    for (key, value) in &settings[..2] {
        let pointer = key.replace("config", "").replace('.', "/");
        assert_eq!(connect.pointer(&pointer), Some(value), "{key}");
    }
    assert_eq!(connect["instance"]["namespace"], "team-space");
    assert_eq!(
        connect["reactor"]["featureFlags"]["documentDecisions"],
        true
    );
}

#[test]
fn connect_shares_the_reactor_block_of_typescript() {
    let connect = |settings: &[(&str, Value)]| {
        let connect = single(CONNECT, settings).unwrap().connect.unwrap();
        connect["connect"].clone()
    };
    let shared = json!({"url": "https://one.example", "chainId": 5});
    let config = connect(&[
        ("reactor.renown", shared),
        ("config.renown.url", json!("https://two.example")),
        (
            "config.drives.preserveStrategy",
            json!("preserve-by-url-and-detach"),
        ),
    ]);
    let renown = json!({"url": "https://two.example", "chainId": 5});
    assert_eq!(config["renown"], renown);
    let strategy = &config["drives"]["preserveStrategy"];
    assert_eq!(strategy, "preserve-by-url-and-detach");
    let config = connect(&[]);
    assert_eq!(config["drives"]["preserveStrategy"], "preserve-all");

    // The address of a drive with a project hash has more than its slug.
    let link = |slug: &str| format!("https://a.example/d/{slug}");
    let config = connect(&[
        (
            "reactor.backends",
            json!({"browser": {"kind": "worker"},
                "main": {"kind": "remote", "remote": {"url": link("x")}}}),
        ),
        (
            "reactor.placement.drives",
            json!({"vetra": "main", "team": "main"}),
        ),
        (
            "config.drives.defaultDrives",
            json!([{"url": link("vetra-0123abcd")}, {"url": link("team-board")}]),
        ),
    ]);
    let drives = &config["drives"]["defaultDrives"];
    assert_eq!(drives[0]["sync"], false);
    assert!(drives[1]["sync"].is_null());
    let collections = json!({"team": {"backend": "main", "sync": false}});
    assert_eq!(config["instance"]["collections"], collections);
}

#[test]
fn the_outputs_of_a_server_have_its_base_path() {
    let export = json!({
        "format": "ph-host-export", "version": 1, "name": "both",
        "project": {"name": "team", "root": "/project"},
        "host": {"name": "both", "runner": {"module": COMPOUND},
            "children": {"api": {"host": "api"}, "web": {"host": "web"}}},
        "members": {
            "api": {"name": "api", "runner": {"module": SWITCHBOARD},
                "config": {"switchboard": {"server": {"basePath": "/team/"}}}},
            "web": {"name": "web", "runner": {"module": CONNECT}, "config": {
                "drives": {"defaultDrives": [
                    {"url": {"$output": {"host": "api", "path": ["drives", "powerhouse", "url"]}}}]},
                "renown": {"switchboardUrl":
                    {"$output": {"host": "api", "path": ["endpoints", "graphql"]}}}}},
        },
    });
    let export = Export::read(export.to_string().as_bytes()).unwrap();
    let connect = export.deploy(Default::default()).unwrap().connect.unwrap();
    let connect = &connect["connect"];
    let url = &connect["drives"]["defaultDrives"][0]["url"];
    assert_eq!(url, "${origin}/team/d/powerhouse");
    let url = &connect["renown"]["switchboardUrl"];
    assert_eq!(url, "${origin}/team/graphql");
}

/// The plugins of a server that need the approval of an operator.
fn plugins(deployment: &Deployment) -> Vec<&str> {
    let server = deployment.switchboard.as_ref().unwrap();
    let plugins = server.host_plugins.as_ref().unwrap().iter();
    plugins.map(|plugin| plugin.module.as_str()).collect()
}

#[test]
fn a_plugin_for_another_verb_stays_off() {
    let entries = json!([
        "always",
        {"module": "runs", "verbs": ["run"]},
        {"module": "serves", "verbs": ["serve"]},
        {"module": "studio", "verbs": ["dev"]},
        {"module": "@powerhousedao/switchboard/plugins/analytics", "verbs": ["dev"]},
        {"module": "@powerhousedao/switchboard/plugins/attachments", "verbs": ["serve"]},
    ]);
    let with = |default: Value, verb| {
        let settings = [
            ("runner.plugins", entries.clone()),
            ("runner.defaultVerb", default),
        ];
        start(host(SWITCHBOARD, &settings), json!({}), verb).unwrap()
    };
    let services = |deployment: &Deployment| {
        let server = deployment.switchboard.as_ref().unwrap();
        (server.analytics, server.attachments)
    };
    let run = with(json!("run"), Verb::Run);
    assert_eq!(plugins(&run), ["always", "runs"]);
    assert_eq!(services(&run), (false, false));
    let serve = with(json!("run"), Verb::Serve);
    assert_eq!(plugins(&serve), ["always", "serves"]);
    assert_eq!(services(&serve), (false, true));
    // As in TypeScript, `run` stands for the default verb of the host.
    assert_eq!(
        plugins(&with(json!("serve"), Verb::Run)),
        ["always", "serves"]
    );
    // Rust has no `dev`, so it starts as `run` and says so.
    let dev = with(json!("dev"), Verb::Run);
    assert_eq!(plugins(&dev), ["always", "runs"]);
    let notice = |d: &Deployment| d.notices.iter().any(|n| n.contains("runner.defaultVerb"));
    assert!(notice(&dev) && !notice(&with(json!("dev"), Verb::Serve)));
}

#[test]
fn a_member_starts_with_its_own_default_verb() {
    let entry = |verb: &str| json!([{"module": "serves", "verbs": ["serve"]}, {"module": "runs", "verbs": [verb]}]);
    let member = [
        ("runner.plugins", entry("run")),
        ("runner.defaultVerb", json!("serve")),
    ];
    let members = json!({"switchboard": host(SWITCHBOARD, &member)});
    // `ph init` writes this verb into hosts/vetra.
    let root = |default: &str| {
        json!({"name": "vetra", "runner": {"module": COMPOUND, "defaultVerb": default},
            "children": {"api": {"host": "switchboard"}}})
    };
    let vetra = deploy(root("dev"), members.clone()).unwrap();
    assert_eq!(plugins(&vetra), ["serves"]);
    let notices = vetra.notices.join("\n");
    assert!(
        notices.contains("the host vetra: runner.defaultVerb has no effect here"),
        "{notices}"
    );
    let quiet = deploy(root("serve"), members).unwrap();
    assert!(!quiet.notices.join("\n").contains("defaultVerb"));
}

#[test]
fn a_verb_that_rust_lacks_names_what_to_use() {
    for verb in [Verb::Run, Verb::Serve, Verb::Build] {
        assert_eq!(verb.name().parse::<Verb>().unwrap(), verb);
    }
    for (verb, instead) in [
        ("dev", "ph-rs dev"),
        ("preview", "`serve`"),
        ("migrate", "ph-rs import-server"),
        ("reset", "data folder"),
        ("lint", "`run`, `serve` or `build`"),
    ] {
        let error = verb.parse::<Verb>().unwrap_err().to_string();
        assert!(
            error.contains(&format!("`{verb}`")) && error.contains(instead),
            "{error}"
        );
    }
}
