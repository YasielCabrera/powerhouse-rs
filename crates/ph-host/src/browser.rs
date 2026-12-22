use super::*;
use ph_runtime::drives::ResolveDrive;

fn origin(link: &str) -> Option<&str> {
    link.rsplit_once("/d/").map(|(base, _)| base)
}

pub(crate) fn project(
    host: &Host,
    project: &str,
    sources: &Sources,
    notices: &mut Vec<String>,
) -> Result<Value> {
    let mut connect = host.config.clone();
    ensure!(
        connect.is_null() || connect.is_object(),
        "invalid Connect settings"
    );
    let r = &host.reactor;
    let mut protocol = host.protocol()?;
    protocol.feature_flags = Some(protocol.resolve()?.into());
    connect["reactor"] = json!(protocol);
    let namespace = r["namespace"]
        .as_str()
        .or_else(|| connect["instance"]["namespace"].as_str())
        .map(str::to_owned)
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
    let mut backends = r["backends"]
        .as_object()
        .map(|values| values.iter().collect::<Vec<_>>())
        .unwrap_or_default();
    if let Some(primary) = r["placement"]["primary"].as_str() {
        ensure!(
            backends.iter().any(|(k, _)| k.as_str() == primary),
            "unknown primary backend"
        );
        backends.sort_by_key(|(name, _)| name.as_str() != primary);
    }
    let mut remotes = vec![];
    let mut local = false;
    let mut names = BTreeSet::new();
    for (name, backend) in backends {
        names.insert(name.as_str());
        match backend["kind"].as_str() {
            Some("worker" | "in-process") => {
                ensure!(!local, "one local browser store per namespace");
                if backend["kind"] == "in-process" {
                    notices.push(
                        "This Connect build uses a Rust worker for the local browser backend."
                            .into(),
                    );
                }
                if let Some(storage) = backend["storage"]["kind"].as_str() {
                    ensure!(
                        matches!(storage, "idb" | "memory"),
                        "Connect needs idb or memory storage"
                    );
                    connect["instance"]["storage"] = json!(storage);
                }
                local = true;
            }
            Some("remote") => {
                let url = backend["remote"]["url"]
                    .as_str()
                    .context("missing backend URL")?;
                ensure!(
                    origin(url).is_some(),
                    "remote backend must name a drive link"
                );
                let mut served = json!({"name":name,"url":url});
                for key in ["requestTimeoutMs", "breaker", "realtime"] {
                    if let Some(value) = backend["remote"].get(key) {
                        served[key] = value.clone();
                    }
                }
                remotes.push(served);
            }
            _ => bail!("unsupported Connect backend"),
        }
    }
    let mode = if remotes.is_empty() {
        "worker"
    } else if local {
        "router"
    } else {
        "remote"
    };
    connect["instance"]["reactorWorker"] = json!(mode != "remote");
    connect["instance"]["reactorClient"] = json!(mode);
    connect["instance"]["multiReactor"] = json!(mode == "router");
    let mut router = r["router"].clone();
    if let Some(create) = r["placement"]["newDrives"].as_str() {
        ensure!(names.contains(create), "unknown backend for new drives");
        if remotes.iter().any(|backend| backend["name"] == create) {
            router["newDrives"] = json!(create);
        }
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
    for declaration in host.drives()? {
        if let Some(remote) = declaration.remote {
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
            known.insert(slug.clone());
            drive["backend"] = backend.clone();
            if mode == "remote" || r["placement"]["drives"][&slug] == *backend {
                drive["sync"] = json!(false);
            }
        }
    }
    for (slug, name) in r["placement"]["drives"].as_object().into_iter().flatten() {
        ensure!(
            names.contains(name.as_str().context("invalid backend")?),
            "unknown backend for {slug}"
        );
        if !known.contains(slug) && remotes.iter().any(|b| b["name"] == *name) {
            connect["instance"]["collections"][slug] = json!({"backend":name,"sync":false});
        }
    }
    connect["drives"]["defaultDrives"] = json!(defaults);
    connect["drives"]["preserveStrategy"] = json!("preserve-all");
    // The generated archive is self-contained. Any package additions go
    // through operator approval before they are included in this build.
    connect["packages"]["externalEnabled"] = json!(false);
    connect["packages"]["liveReload"] = json!(false);
    for entry in host.plugins()? {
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
            _ => notices.push(format!(
                "Include {module} through a browser package to activate its UI."
            )),
        }
    }
    Ok(
        json!({"packages":[],"packageRegistryUrl":null,"connect":connect,"rustLocalDrives":local_drives}),
    )
}
