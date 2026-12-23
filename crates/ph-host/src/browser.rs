use super::*;
use ph_runtime::drives::ResolveDrive;
use settings::{ConnectConfig, ConnectRunner, Kind, Reactor, StorageKind};

fn origin(link: &str) -> Option<&str> {
    link.rsplit_once("/d/").map(|(base, _)| base)
}

/// The plugin that puts the workflow screens into Connect.
pub const WORKFLOWS: &str = "@powerhousedao/connect/plugins/workflows";

/// Open the drive that an entry of this plugin names, as TypeScript does. The
/// name of the entry shows until the browser has the drive.
pub fn open_workflows(
    entry: &serde_json::Map<String, Value>,
    drives: &mut Vec<Value>,
) -> Result<()> {
    if let Some(key) = entry.keys().find(|key| *key != "drive" && *key != "name") {
        bail!("{WORKFLOWS}: unknown setting {key}");
    }
    let name = entry.get("name").unwrap_or(&Value::Null);
    ensure!(
        name.is_null() || name.as_str().is_some_and(|name| !name.is_empty()),
        "{WORKFLOWS}: name must be a text"
    );
    let Some(drive) = entry.get("drive") else {
        return Ok(());
    };
    ensure!(
        drive.as_str().and_then(origin).is_some(),
        "{WORKFLOWS}: drive must be the address of a drive, such as https://example.org/d/workflows"
    );
    if drives.iter().all(|other| other["url"] != *drive) {
        drives.push(json!({"url":drive,"name":name,"icon":null}));
    }
    Ok(())
}

type Connect = Member<ConnectRunner, ConnectConfig>;

/// The replay settings of the browser. Its reactor block wins over the same
/// settings in the Connect configuration.
pub(crate) fn protocol(host: &Connect) -> Result<Protocol> {
    if host.reactor.protocol.is_some() {
        return host.reactor.protocol();
    }
    Reactor {
        protocol: host.config.reactor.clone(),
        ..Default::default()
    }
    .protocol()
}

/// A drive with a project hash is served as `<slug>-<8 hex digits>`.
fn serves(declared: &str, served: &str) -> bool {
    let hash = served
        .strip_prefix(declared)
        .map(|rest| rest.strip_prefix('-'));
    served == declared
        || hash.flatten().is_some_and(|hash| {
            hash.len() == 8 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

/// Settings that this host leaves out of the site.
fn unused(host: &Connect, compound: bool, mode: &str, notices: &mut Vec<String>) {
    let runner = &host.runner;
    let packages = host.config.packages.as_ref();
    let port = runner.port.is_some() && compound;
    let address = runner
        .host
        .as_deref()
        .is_some_and(|name| name != "localhost" && name != "127.0.0.1");
    // One origin serves a compound host, so its Connect needs no proxy.
    let proxy = runner
        .proxy
        .as_ref()
        .is_some_and(|proxy| !compound || proxy.target.as_deref() != Some("${origin}"));
    let site = "The site has only the packages that its build includes.";
    let shared = "The server of this host also serves its Connect. Use --port, or the port of the Switchboard member.";
    for (name, backend) in host.reactor.backends.iter().flatten() {
        if !matches!(backend.kind, Some(Kind::Worker | Kind::InProcess)) {
            continue;
        }
        let storage = backend.storage.as_ref();
        let found = backend.packages.as_ref();
        let browser = "The browser keeps the documents of this backend in its own store.";
        for (key, set, why) in [
            (
                "storage.dataDir",
                storage.is_some_and(|s| s.data_dir.is_some()),
                browser,
            ),
            (
                "storage.url",
                storage.is_some_and(|s| s.url.is_some()),
                browser,
            ),
            ("readModel", backend.read_model.is_some(), browser),
            (
                "packages.specs",
                found.is_some_and(|p| p.specs.is_some()),
                site,
            ),
            (
                "packages.dynamic",
                found.is_some_and(|p| p.dynamic == Some(true)),
                site,
            ),
            (
                "packages.cdnUrl",
                found.is_some_and(|p| p.cdn_url.is_some()),
                site,
            ),
        ] {
            if set {
                notices.push(host.unused(&format!("reactor.backends.{name}.{key}"), why));
            }
        }
    }
    for (key, set, why) in [
        (
            "reactor.router",
            host.reactor.router.is_some() && mode == "worker",
            "This Connect has no remote backend.",
        ),
        ("runner.port", port, shared),
        (
            "runner.host",
            address,
            if compound {
                shared
            } else {
                "ph-rs run serves a site alone on 127.0.0.1. Use ph-switchboard with server.connect for a public address."
            },
        ),
        (
            "runner.defaultVerb",
            host.verb.ignores(runner.default_verb.as_deref()),
            VERB,
        ),
        (
            "runner.openBrowser",
            runner.open_browser == Some(true),
            "Open the address that ph-rs run prints, or use ph-rs dev for a window.",
        ),
        (
            "runner.strictPort",
            runner.strict_port == Some(false),
            "A Rust server never moves to another port. Choose a free one with --port.",
        ),
        (
            "runner.outDir",
            runner.out_dir.is_some(),
            "Use --connect to serve a site that you built.",
        ),
        (
            "runner.cspRegistrySync",
            runner.csp_registry_sync == Some(true),
            REGISTRY,
        ),
        (
            "runner.routes",
            runner.routes.as_ref().is_some_and(|v| v.0 != false),
            "Serve HTTP routes from a package with a subgraph or a processor.",
        ),
        (
            "runner.proxy",
            proxy,
            "Serve Connect and the Switchboard as members of one compound host, which has one origin.",
        ),
        (
            "runner.devPlugins",
            runner.dev_plugins.as_ref().is_some_and(|v| !v.is_empty()),
            "They extend the development server of TypeScript.",
        ),
        (
            "config.packages.externalEnabled",
            packages.is_some_and(|p| p.external_enabled == Some(true)),
            site,
        ),
        (
            "config.packages.liveReload",
            packages.is_some_and(|p| p.live_reload == Some(true)),
            site,
        ),
    ] {
        if set {
            notices.push(host.unused(key, why));
        }
    }
}

/// `source` is the JSON behind `host`. The site keeps its values as they are.
pub(crate) fn project(
    host: &Connect,
    source: &Host,
    project: &str,
    sources: &Sources,
    compound: bool,
    notices: &mut Vec<String>,
) -> Result<Value> {
    let mut connect = source.config.clone();
    let reactor = &source.reactor;
    let r = &host.reactor;
    let mut protocol = protocol(host)?;
    protocol.feature_flags = Some(protocol.resolve()?.into());
    connect["reactor"] = json!(protocol);
    if let Some(shared) = reactor["renown"].as_object() {
        let mut renown = shared.clone();
        renown.extend(connect["renown"].as_object().cloned().unwrap_or_default());
        connect["renown"] = json!(renown);
    }
    let instance = host.config.instance.as_ref();
    let namespace = r
        .namespace
        .clone()
        .or_else(|| instance?.namespace.clone().flatten())
        .unwrap_or_else(|| {
            project
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || "-_.".contains(c) {
                        c
                    } else {
                        '-'
                    }
                })
                .collect()
        });
    ensure!(
        !namespace.is_empty()
            && namespace.len() <= 128
            && namespace
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)),
        "invalid Connect namespace"
    );
    connect["instance"]["namespace"] = json!(namespace);
    let placement = r.placement.clone().unwrap_or_default();
    ensure!(
        placement.primary.is_none(),
        "{}: Connect does not use reactor.placement.primary. To choose where new drives go, use reactor.placement.newDrives",
        host.label
    );
    let placed = placement.drives.unwrap_or_default();
    let backends = r.backends.clone().unwrap_or_default();
    let mut remotes = vec![];
    let mut local = false;
    for (name, backend) in &backends {
        match backend.kind {
            Some(Kind::Worker | Kind::InProcess) => {
                ensure!(!local, "one local browser store per namespace");
                if backend.kind == Some(Kind::InProcess) {
                    notices.push(
                        "This Connect build uses a Rust worker for the local browser backend."
                            .into(),
                    );
                }
                if let Some(kind) = backend.storage.as_ref().and_then(|s| s.kind) {
                    connect["instance"]["storage"] = match kind {
                        StorageKind::Idb => json!("idb"),
                        StorageKind::Memory => json!("memory"),
                        _ => bail!("Connect needs idb or memory storage"),
                    };
                }
                local = true;
            }
            Some(Kind::Remote) => {
                let remote = backend.remote.as_ref();
                let url = remote
                    .and_then(|remote| remote.url.as_deref())
                    .context("missing backend URL")?;
                ensure!(
                    origin(url).is_some(),
                    "remote backend must name a drive link"
                );
                let twin = remotes
                    .iter()
                    .find(|other: &&Value| other["url"].as_str().and_then(origin) == origin(url));
                if let Some(other) = twin {
                    bail!(
                        "{}: the backends {} and {name} open drives of the same Switchboard. Keep one, and list the other drive in reactor.drives",
                        host.label,
                        other["name"].as_str().unwrap_or_default()
                    );
                }
                let mut served = json!({"name":name,"url":url});
                let given = &reactor["backends"][name]["remote"];
                for key in ["requestTimeoutMs", "breaker", "realtime"] {
                    if let Some(value) = given.get(key) {
                        served[key] = value.clone();
                    }
                }
                remotes.push(served);
            }
            None => bail!("unsupported Connect backend"),
        }
    }
    let mode = if remotes.is_empty() {
        "worker"
    } else if local {
        "router"
    } else {
        "remote"
    };
    ensure!(
        local || remotes.len() < 2 || placement.new_drives.is_some(),
        "{}: this Connect keeps no documents in the browser and has {} remote backends. Set reactor.placement.newDrives to the one for new drives",
        host.label,
        remotes.len()
    );
    unused(host, compound, mode, notices);
    connect["instance"]["reactorWorker"] = json!(mode != "remote");
    connect["instance"]["reactorClient"] = json!(mode);
    connect["instance"]["multiReactor"] = json!(mode == "router");
    let mut router = reactor["router"].clone();
    if let Some(create) = &placement.new_drives
        && remotes.iter().any(|backend| backend["name"] == *create)
    {
        router["newDrives"] = json!(create);
    }
    if !router.is_null() {
        connect["instance"]["router"] = router;
    }
    if !remotes.is_empty() {
        connect["instance"]["remoteBackends"] = json!(remotes);
    }
    let mut defaults = connect["drives"]["defaultDrives"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut known = BTreeSet::new();
    let mut local_drives = json!({});
    for (index, declaration) in r.drives().into_iter().enumerate() {
        if let Some(remote) = declaration.remote {
            ensure!(
                origin(&remote.url).is_some(),
                "{}: reactor.drives.{index}.remote.url must be the address of a drive, such as https://example.org/d/team",
                host.label
            );
            if defaults.iter().all(|d| d["url"] != remote.url) {
                defaults.push(
                    json!({"url":remote.url,"name":declaration.name,"icon":declaration.icon}),
                );
            }
        } else {
            let d = declaration.resolve(Path::new(&sources.project_root))?;
            ensure!(
                mode != "remote",
                "a storeless client cannot keep local drives"
            );
            let id = d.id.as_deref().unwrap_or(&d.slug);
            let mut entry = json!({"id":id,"name":d.name,"local":true,"icon":d.icon});
            if let Some(editor) = &d.preferred_editor {
                entry["app"] = json!(editor);
            }
            if defaults.iter().all(|e| e["id"] != id) {
                defaults.push(entry);
                local_drives[id] = json!(d);
            }
        }
    }
    let plugins = host.plugins(host.runner.plugins.as_ref())?;
    let workflows = plugins.iter().find(|entry| entry.module == WORKFLOWS);
    // A declared drive keeps its place, name and icon.
    if let Some(entry) = workflows {
        open_workflows(&entry.config, &mut defaults).context(host.label.clone())?;
    }
    // The plugins of a host decide alone, then its config and its reactor block.
    let own = connect["app"]["workflowsEnabled"].as_bool();
    let listed = host.runner.plugins.is_some().then_some(workflows.is_some());
    if let Some(on) = listed.or(own).or(r.workflows) {
        connect["app"]["workflowsEnabled"] = json!(on);
    }
    for drive in &mut defaults {
        let Some(url) = drive["url"].as_str() else {
            continue;
        };
        let Some((base, slug)) = url.rsplit_once("/d/") else {
            continue;
        };
        if let Some(remote) = remotes
            .iter()
            .find(|b| b["url"].as_str().and_then(origin) == Some(base))
        {
            let backend = &remote["name"];
            let slug = slug.to_owned();
            let place = placed.iter().find(|(declared, _)| serves(declared, &slug));
            known.extend(place.map(|(declared, _)| declared.clone()));
            let place = place.map(|(_, name)| name);
            if let Some(name) = place
                && backend != name
                && remotes.iter().any(|other| other["name"] == *name)
            {
                bail!(
                    "{}: reactor.placement.drives.{slug} names the backend {name}, but the drive is on {}",
                    host.label,
                    backend.as_str().unwrap_or_default()
                );
            }
            drive["backend"] = backend.clone();
            if mode == "remote" || place.is_some_and(|name| backend == name) {
                drive["sync"] = json!(false);
            }
        }
    }
    for (slug, name) in &placed {
        if !known.contains(slug) && remotes.iter().any(|b| b["name"] == *name) {
            connect["instance"]["collections"][slug] = json!({"backend":name,"sync":false});
        }
    }
    connect["drives"]["defaultDrives"] = json!(defaults);
    let strategy = &mut connect["drives"]["preserveStrategy"];
    if strategy.is_null() {
        *strategy = json!("preserve-all");
    }
    // The generated archive is self-contained. Any package additions go
    // through operator approval before they are included in this build.
    connect["packages"]["externalEnabled"] = json!(false);
    connect["packages"]["liveReload"] = json!(false);
    for entry in &plugins {
        let module = entry.module.as_str();
        let cfg = &entry.config;
        match module {
            "@powerhousedao/connect/plugins/generic" => {
                for name in ["allowAddDrive", "icons", "sections"] {
                    if let Some(value) = cfg.get(name) {
                        connect["drives"][name] = value.clone();
                    }
                }
                if let Some(value) = cfg.get("homeBackground") {
                    connect["home"]["background"] = value.clone();
                }
            }
            WORKFLOWS => {}
            _ => notices.push(format!(
                "Include {module} through a browser package to activate its UI."
            )),
        }
    }
    Ok(
        json!({"packages":[],"packageRegistryUrl":null,"connect":connect,"rustLocalDrives":local_drives}),
    )
}
