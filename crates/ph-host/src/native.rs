use super::*;
use ph_runtime::{Renown, RenownSource};
use settings::{Kind, Reactor, StorageKind, SwitchboardConfig, SwitchboardRunner};
use std::net::{IpAddr, Ipv4Addr};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Server {
    pub node: Config,
    // Key run-record outputs by the caller's declared slug even if the
    // actual drive link includes a hash of the project path.
    #[serde(skip)]
    declared: BTreeMap<String, String>,
    /// Environment variables that the host file replaces when only a `.env`
    /// file sets them. A variable of the shell still wins.
    #[serde(skip)]
    pub own_variables: Vec<&'static str>,
    pub port: u16,
    pub host: IpAddr,
    pub mcp: bool,
    pub attachments: bool,
    pub workflows: bool,
    pub ai: Option<Value>,
    pub analytics: bool,
    pub host_plugins: Option<Vec<plugins::Selection>>,
}
impl Server {
    pub(crate) fn project(
        host: &Member<SwitchboardRunner, SwitchboardConfig>,
        sources: &Sources,
        notices: &mut Vec<String>,
    ) -> Result<Self> {
        let mut node = Config::at(Path::new(&sources.user_data).join("switchboard"));
        node.project_root = Some((&sources.project_root).into());
        node.examples = false;
        node.document_drive = true;
        node.app_name = host.profile.name.as_ref().unwrap_or(&host.name).to_owned();
        node.protocol = host.reactor.protocol()?;
        node.drives = host.reactor.drives();
        // Only declarations on the host replace the default. A plugin's
        // drive is added alongside it, just as in the Switchboard runner.
        if node.drives.is_empty() {
            let mut drive = DriveDeclaration::new("powerhouse");
            drive.name = Some("Powerhouse".into());
            node.drives.push(drive);
        }
        let reactor = &host.reactor;
        if let Some(renown) = &reactor.renown {
            if let Some(url) = &renown.url {
                node.renown = Some(Renown {
                    source: RenownSource::Rest,
                    url: url.clone(),
                    cache_ttl_ms: 60_000,
                });
            }
            if let Some(chain) = renown.chain_id {
                node.chain_id = chain.try_into()?;
            }
            if let Some(network) = &renown.network_id {
                node.network_id = network.clone();
            }
        }
        if let Some(backends) = &reactor.backends {
            ensure!(
                backends.len() <= 1,
                "a native Switchboard uses one writer backend per process"
            );
            for (name, backend) in backends {
                ensure!(
                    backend.kind == Some(Kind::InProcess),
                    "Switchboard requires an in-process backend"
                );
                if let Some(storage) = &backend.storage {
                    match storage.kind {
                        Some(StorageKind::Memory) => {
                            node.memory = true;
                            if storage.data_dir.is_some() {
                                notices.push(host.unused(
                                    &format!("reactor.backends.{name}.storage.dataDir"),
                                    "The storage is in memory.",
                                ));
                            }
                        }
                        Some(StorageKind::Path) => {
                            if let Some(path) = &storage.data_dir {
                                node.data_dir = Path::new(&sources.project_root).join(path);
                            }
                        }
                        Some(StorageKind::Postgres) => {
                            node.postgres_env = Some("PH_REACTOR_DATABASE_URL".into());
                            notices.push("Set PH_REACTOR_DATABASE_URL before starting the server. No inline database credentials were exported.".into());
                        }
                        _ => bail!("unsupported native storage"),
                    }
                }
                ensure!(
                    backend.read_model.as_ref().is_none_or(|m| m.url.is_none()),
                    "separate read-model databases require a custom projection"
                );
                if let Some(packages) = &backend.packages
                    && (packages.dynamic == Some(true) || packages.specs.is_some())
                {
                    notices.push("Supply executable packages with approved local manifests. The host import does not fetch or activate packages.".into());
                }
                if backend
                    .packages
                    .as_ref()
                    .is_some_and(|packages| packages.cdn_url.is_some())
                {
                    notices.push(host.unused(
                        &format!("reactor.backends.{name}.packages.cdnUrl"),
                        REGISTRY,
                    ));
                }
            }
        }
        let runner = &host.runner;
        for (key, set, why) in [
            (
                "reactor.router",
                reactor.router.is_some(),
                "It routes a Connect with remote backends.",
            ),
            (
                "reactor.namespace",
                reactor.namespace.is_some(),
                "It names the browser storage of Connect. A server has its data folder.",
            ),
            (
                "reactor.placement",
                reactor
                    .placement
                    .as_ref()
                    .is_some_and(|p| p.drives.is_some() || p.new_drives.is_some()),
                "A server keeps every drive in its one backend.",
            ),
            (
                "runner.strictPort",
                runner.strict_port == Some(false),
                "A Rust server never moves to another port. Choose a free one with --port.",
            ),
            (
                "runner.dev",
                runner.dev == Some(true),
                "Use ph-rs dev --watch to reload a package that you edit.",
            ),
            (
                "runner.outDir",
                runner.out_dir.is_some(),
                "A Rust server has no build output.",
            ),
            (
                "runner.defaultVerb",
                runner
                    .default_verb
                    .as_deref()
                    .is_some_and(|v| v != "run" && v != "serve"),
                VERB,
            ),
        ] {
            if set {
                notices.push(host.unused(key, why));
            }
        }
        let port = runner.port.unwrap_or(4001);
        let address = match runner.host.as_deref() {
            None | Some("localhost") => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Some(ip) => ip.parse().ok().with_context(|| {
                format!(
                    "{}: runner.host must be an IP address or localhost",
                    host.label
                )
            })?,
        };
        // This projection includes only recognized settings. A foreign access
        // policy must never accidentally become an open public service.
        ensure!(
            address.is_loopback(),
            "imported hosts require a loopback listener. Configure public access in Switchboard explicitly"
        );
        ensure!(
            host.config
                .switchboard
                .as_ref()
                .is_none_or(|layer| layer.is_empty()),
            "custom Switchboard config requires an explicit native mapping"
        );
        let mut mcp = false;
        let mut attachments = false;
        let mut workflows = reactor.workflows == Some(true);
        let mut analytics = false;
        let mut ai = None;
        let mut external = vec![];
        for selection in host.plugins(runner.plugins.as_ref())? {
            let module = selection.module.as_str();
            let config = json!(selection.config);
            let only = |fields: &[&str]| -> Result<()> {
                for key in selection.config.keys() {
                    ensure!(
                        fields.contains(&key.as_str()),
                        "unknown option {key} for {module}"
                    );
                }
                Ok(())
            };
            match module {
                "@powerhousedao/switchboard/plugins/attachments" => {
                    only(&[])?;
                    attachments = true;
                }
                "@powerhousedao/switchboard/plugins/mcp" => {
                    only(&[])?;
                    mcp = true;
                }
                "@powerhousedao/switchboard/plugins/privacy" => {
                    only(&[])?;
                    notices.push("Privacy requires PH_PRIVACY_ENABLED, an authenticated administrator and a deployment secret in the server environment.".into());
                }
                "@powerhousedao/switchboard/plugins/ai" => {
                    only(&[
                        "defaultModel",
                        "maxOutputTokens",
                        "upstreamUrl",
                        "appTitle",
                        "appUrl",
                        "allowWithoutAuth",
                    ])?;
                    ensure!(
                        config["defaultModel"]
                            .as_str()
                            .is_some_and(|s| !s.trim().is_empty()),
                        "missing AI defaultModel"
                    );
                    ai = Some(config);
                }
                "@powerhousedao/switchboard/plugins/workflows" => {
                    only(&["drive"])?;
                    workflows = reactor.workflows != Some(false);
                    let settings = &config["drive"];
                    if settings == false {
                        continue;
                    }
                    if config.get("drive").is_some() {
                        let drive = settings
                            .as_object()
                            .context("expected an object or false for the workflow drive")?;
                        for (k, v) in drive {
                            ensure!(
                                match k.as_str() {
                                    "slug" | "id" | "name" =>
                                        v.as_str().is_some_and(|s| !s.is_empty()),
                                    "icon" => v.is_string(),
                                    "projectHash" => v.is_boolean() || v == "id",
                                    _ => false,
                                },
                                "invalid workflow drive option {k}"
                            );
                        }
                    }
                    let slug = settings["slug"].as_str().unwrap_or("workflows");
                    if !node.drives.iter().any(|d| d.slug == slug) {
                        let mut decl = json!({"slug":slug,"name":"Workflows","preferredEditor":"workflow-studio"});
                        if settings.get("id").is_none() {
                            decl["projectHash"] = json!("id");
                        }
                        if let Some(props) = settings.as_object() {
                            decl.as_object_mut().unwrap().extend(props.clone());
                        }
                        if settings.get("id").is_some() {
                            decl.as_object_mut().unwrap().remove("projectHash");
                        }
                        node.drives.push(serde_json::from_value(decl)?);
                    }
                }
                "@powerhousedao/switchboard/plugins/analytics" => {
                    only(&[])?;
                    analytics = true;
                }
                _ => {
                    notices.push(format!(
                        "The server requires an approved plugin manifest for {module}."
                    ));
                    external.push(selection);
                }
            }
        }
        if mcp {
            notices.push("The MCP tools can write, because this server listens on loopback. Set mcp.allowWrites to false for tools that only read.".into());
        }
        let resolved = node.resolve_drives()?;
        let declared: BTreeMap<_, _> = node
            .drives
            .iter()
            .zip(&resolved)
            .map(|(d, resolved)| (d.slug.clone(), resolved.slug.clone()))
            .collect();
        ensure!(declared.len() == resolved.len(), "duplicate declared slug");
        node.drives = resolved;
        node.validate()?;
        Ok(Self {
            node,
            declared,
            own_variables: own_variables(reactor),
            port,
            host: address,
            mcp,
            attachments,
            workflows,
            ai,
            analytics,
            host_plugins: runner.plugins.as_ref().map(|_| external),
        })
    }

    fn path(slug: &str) -> String {
        let mut path = url::Url::parse("http://localhost/d/").unwrap();
        path.path_segments_mut().unwrap().pop_if_empty().push(slug);
        path.path().to_owned()
    }

    /// Build-time templates keep their origin symbolic. Only the live
    /// server knows the final ID of a drive minted from signed genesis.
    pub fn outputs(&self) -> Value {
        let mut drives = json!({});
        let mut endpoints = json!({"graphql":"${origin}/graphql"});
        if self.mcp {
            endpoints["mcp"] = json!("${origin}/mcp");
        }
        for (alias, slug) in &self.declared {
            let Some(d) = self.node.drives.iter().find(|d| &d.slug == slug) else {
                continue;
            };
            let url = d
                .remote
                .as_ref()
                .map(|r| r.url.clone())
                .unwrap_or_else(|| format!("${{origin}}{}", Self::path(slug)));
            drives[alias] = json!({"name":d.name,"slug":slug,"url":url});
        }
        json!({"drives":drives,"port":self.port,"url":"${origin}","origin":"${origin}","endpoints":endpoints,"graphqlUrl":"${origin}/graphql"})
    }

    /// Output compatible with the Switchboard runner's strict schema.
    pub fn live_outputs(&self, origin: &str, ids: &BTreeMap<String, String>) -> Result<Value> {
        let mut endpoints = json!({"graphql":format!("{origin}/graphql")});
        if self.mcp {
            endpoints["mcp"] = json!(format!("{origin}/mcp"));
        }
        let mut drives = json!({});
        for (alias, slug) in &self.declared {
            if self
                .node
                .drives
                .iter()
                .any(|d| &d.slug == slug && d.remote.is_some())
            {
                continue;
            }
            let id = ids
                .get(slug)
                .with_context(|| format!("declared drive {alias} is not available"))?;
            drives[alias] = json!({"id":id,"url":format!("{}{}",origin,Self::path(slug))});
        }
        Ok(json!({"origin":origin,"endpoints":endpoints,"drives":drives}))
    }
}

fn own_variables(reactor: &Reactor) -> Vec<&'static str> {
    let backend = reactor.backends.iter().flat_map(|all| all.values()).next();
    let storage = backend.and_then(|backend| backend.storage.as_ref()?.kind);
    let local = matches!(storage, Some(StorageKind::Path | StorageKind::Memory));
    let database = ["PH_REACTOR_DATABASE_URL", "PH_SWITCHBOARD_DATABASE_URL"];
    let protocol = reactor.protocol.clone().unwrap_or_default();
    let flags = protocol.feature_flags.unwrap_or_default();
    [
        (
            flags.document_decisions.is_some(),
            "REACTOR_DOCUMENT_DECISIONS",
        ),
        (flags.auth_enforcement.is_some(), "REACTOR_AUTH_ENFORCEMENT"),
        (flags.auth_groups.is_some(), "REACTOR_AUTH_GROUPS"),
        (flags.auth_conditions.is_some(), "REACTOR_AUTH_CONDITIONS"),
        (flags.undo_v3.is_some(), "REACTOR_UNDO_V3"),
        (
            protocol.create_signature_policy.is_some(),
            "CREATE_SIGNATURE_POLICY",
        ),
        (
            protocol.unsupported_stored_documents.is_some(),
            "REACTOR_UNSUPPORTED_STORED_DOCUMENTS",
        ),
        (reactor.workflows.is_some(), "PH_WORKFLOWS_ENABLED"),
    ]
    .into_iter()
    .filter(|(set, _)| *set)
    .map(|(_, name)| name)
    .chain(database.into_iter().filter(|_| local))
    .collect()
}
