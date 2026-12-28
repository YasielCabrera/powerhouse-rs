use super::*;
use ph_runtime::{Renown, RenownSource};
use settings::{Kind, Reactor, StorageKind, SwitchboardConfig, SwitchboardRunner};
use std::net::{IpAddr, Ipv4Addr};

const MCP: &str = "@powerhousedao/switchboard/plugins/mcp";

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
    /// The settings of `config.switchboard`, by the variables that set the
    /// same things. Read them with [`Server::variable`].
    pub environment: layer::Variables,
    /// The first verified account becomes the administrator.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_claim: Option<bool>,
    /// Keep credentials for the time when Renown does not answer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offline_credentials: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub privacy: Option<Value>,
    pub port: u16,
    pub host: IpAddr,
    pub mcp: bool,
    pub attachments: bool,
    pub workflows: bool,
    pub ai: Option<Value>,
    pub analytics: bool,
    pub host_plugins: Option<Vec<plugins::Selection>>,
    /// The packages from npm or a registry that the host names, with or
    /// without a version. The operator approves each one.
    #[serde(skip)]
    pub packages: Vec<String>,
    /// The host leaves out the models of its own project.
    #[serde(skip)]
    pub disable_local: bool,
}
/// What only the running server knows.
pub struct Live<'a> {
    pub origin: &'a str,
    /// The base path of all routes.
    pub prefix: &'a str,
    /// The settings, with the drives of the plugins.
    pub node: &'a Config,
    /// The ids of the drives, by the slug of their link.
    pub ids: &'a BTreeMap<String, String>,
    /// The environment can turn this off.
    pub mcp: bool,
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
                node.renown = Some(Renown::new(RenownSource::Rest, url));
            }
            if let Some(chain) = renown.chain_id {
                node.chain_id = chain.try_into()?;
            }
            if let Some(network) = &renown.network_id {
                node.network_id = network.clone();
            }
        }
        // The host names a place for its documents.
        let mut stored = false;
        let mut packages = vec![];
        if let Some(backends) = &reactor.backends {
            ensure!(
                backends.len() <= 1,
                "{}: reactor.backends has {} backends, and a Rust server has one. Keep one, and run another server for the documents of the other",
                host.label,
                backends.len()
            );
            for (name, backend) in backends {
                let at = format!("{}: reactor.backends.{name}", host.label);
                match backend.kind {
                    Some(Kind::Worker) => bail!(
                        "{at}.kind must be in-process. A Rust server runs its workers in one process. Set their number with REACTOR_WORKERS or config.switchboard.workers.executor.count"
                    ),
                    Some(Kind::Remote) => bail!(
                        "{at}.kind must be in-process. To follow another server, declare its drive in reactor.drives with remote.url"
                    ),
                    _ => {}
                }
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
                            stored = true;
                            if let Some(path) = &storage.data_dir {
                                node.data_dir = Path::new(&sources.project_root).join(path);
                            }
                        }
                        Some(StorageKind::Postgres) => {
                            ensure!(
                                storage.url.is_none(),
                                "{at}.storage.url can hold a password, so a Rust server does not read it. Remove it and set PH_REACTOR_DATABASE_URL in the environment"
                            );
                            stored = true;
                            node.postgres_env = Some("PH_REACTOR_DATABASE_URL".into());
                            notices.push("Set PH_REACTOR_DATABASE_URL before starting the server. No inline database credentials were exported.".into());
                        }
                        _ => bail!(
                            "{at}.storage.kind must be path, postgres or memory. Only a browser has idb"
                        ),
                    }
                }
                ensure!(
                    backend.read_model.as_ref().is_none_or(|m| m.url.is_none()),
                    "{at}.readModel.url names a second database. A Rust server keeps the read model in the store of the backend, so remove this setting"
                );
                if let Some(found) = &backend.packages {
                    packages.extend(found.specs.iter().flatten().cloned());
                    for (key, unused) in [
                        ("dynamic", found.dynamic == Some(true)),
                        ("cdnUrl", found.cdn_url.is_some()),
                    ] {
                        if unused {
                            let key = format!("reactor.backends.{name}.packages.{key}");
                            notices.push(host.unused(&key, REGISTRY));
                        }
                    }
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
                STRICT,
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
                host.verb.ignores(runner.default_verb.as_deref()),
                VERB,
            ),
        ] {
            if set {
                notices.push(host.unused(key, why));
            }
        }
        let port = runner.port.unwrap_or(4001);
        let layer = host.config.switchboard.clone().unwrap_or_default();
        let binds = layer.server.as_ref().and_then(|s| s.host.as_ref());
        let (key, binds) = match (&runner.host, binds) {
            (Some(host), _) => ("runner.host", Some(host)),
            (None, host) => ("config.switchboard.server.host", host),
        };
        // TypeScript listens on every interface by default. Here the author
        // of the host asks for a network address.
        let address = match binds.map(String::as_str) {
            None | Some("localhost") => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Some(ip) => ip.parse().ok().with_context(|| {
                format!("{}: {key} must be an IP address or localhost", host.label)
            })?,
        };
        let environment = host.variables(notices)?;
        if let Some(memory) = layer.storage.as_ref().and_then(|s| s.in_memory) {
            ensure!(
                if memory { !stored } else { !node.memory },
                "{}: config.switchboard.storage.inMemory and the storage in reactor.backends disagree. Keep one of them",
                host.label
            );
            node.memory |= memory;
        }
        let auth = layer.auth.unwrap_or_default();
        let listed = layer.packages.unwrap_or_default();
        for list in [listed.list, listed.registry_packages] {
            packages.extend(list.into_iter().flatten());
        }
        let features = layer.features.unwrap_or_default();
        ensure!(
            features.workflows.is_none() || reactor.workflows.is_none(),
            "{}: config.switchboard.features.workflows is also set by reactor.workflows. Set it in one place",
            host.label
        );
        let choice = reactor.workflows.or(features.workflows);
        // With a plugin list, the presence of a plugin is the switch.
        if features.mcp == Some(true)
            && runner.plugins.is_some()
            && !host
                .plugins(runner.plugins.as_ref())?
                .iter()
                .any(|entry| entry.module == MCP)
        {
            notices.push(host.unused(
                "config.switchboard.features.mcp",
                "Add @powerhousedao/switchboard/plugins/mcp to runner.plugins.",
            ));
        }
        let mut mcp = features.mcp == Some(true) && runner.plugins.is_none();
        let mut attachments = false;
        let mut workflows = choice == Some(true);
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
                MCP => {
                    only(&[])?;
                    mcp = features.mcp != Some(false);
                }
                "@powerhousedao/switchboard/plugins/privacy" => {
                    only(&[])?;
                    notices.push("Privacy requires PH_PRIVACY_ENABLED or config.switchboard.features.privacy.enabled, an authenticated administrator and PH_PRIVACY_DEPLOYMENT_SECRET in the server environment.".into());
                }
                "@powerhousedao/switchboard/plugins/ai" => {
                    only(&[
                        "defaultModel",
                        "maxOutputTokens",
                        "providerSeconds",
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
                    workflows = choice != Some(false);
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
        if !attachments && environment.contains_key("ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS") {
            notices.push(host.unused(
                "config.switchboard.attachments.downloadTargetMaxTtlSeconds",
                "Add @powerhousedao/switchboard/plugins/attachments to runner.plugins.",
            ));
        }
        if mcp && address.is_loopback() {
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
            environment,
            owner_claim: auth.owner_claim,
            offline_credentials: auth.offline_credentials,
            privacy: host.privacy(notices),
            port,
            host: address,
            mcp,
            attachments,
            workflows,
            ai,
            analytics,
            host_plugins: runner.plugins.as_ref().map(|_| external),
            packages,
            disable_local: listed.disable_local == Some(true),
        })
    }

    /// One variable of the server. The environment wins over the host file,
    /// as in TypeScript, also when it uses another name for the same setting.
    pub fn variable(
        &self,
        name: &str,
        environment: &dyn Fn(&str) -> Option<String>,
    ) -> Option<String> {
        let others: &[&str] = match name {
            "PUBLIC_URL" => &[
                "PH_SWITCHBOARD_PUBLIC_URL",
                "RENDER_EXTERNAL_URL",
                "HEROKU_APP_DEFAULT_DOMAIN_NAME",
            ],
            "ADMINS" => &["PH_SWITCHBOARD_ADMINS"],
            "AUTH_ENABLED" | "DOCUMENT_PERMISSIONS_ENABLED" => &["PH_SWITCHBOARD_AUTH_POLICY"],
            "RENOWN_URL" | "SWITCHBOARD_URL" => &["PH_RENOWN_URL", "PH_RENOWN_SWITCHBOARD_URL"],
            "CREDENTIAL_VERIFICATION_CACHE_TTL_MS" => &["PH_RENOWN_CACHE_TTL_MS"],
            _ => &[],
        };
        environment(name).or_else(|| {
            let replaced = others.iter().any(|name| environment(name).is_some());
            let value = self.environment.get(name).filter(|_| !replaced);
            value.cloned()
        })
    }

    fn path(slug: &str) -> String {
        let mut path = url::Url::parse("http://localhost/d/").unwrap();
        path.path_segments_mut().unwrap().pop_if_empty().push(slug);
        path.path().to_owned()
    }

    /// Build-time templates keep their origin symbolic. Only the live
    /// server knows the final ID of a drive minted from signed genesis, so
    /// it replaces `${drive:SLUG}` in the public configuration of its site.
    pub fn outputs(&self) -> Result<Value> {
        let mut drives = json!({});
        let prefix = self.environment.get("BASE_PATH");
        let prefix = prefix.map_or("", |path| path.trim_end_matches('/'));
        let base = format!("${{origin}}{prefix}");
        let graphql = format!("{base}/graphql");
        let mut endpoints = json!({"graphql": graphql});
        if self.mcp {
            endpoints["mcp"] = json!(format!("{base}/mcp"));
        }
        for (alias, drive) in self.served(&self.node)? {
            let slug = drive.slug;
            drives[alias] = json!({"id":format!("${{drive:{slug}}}"),"name":drive.name,"slug":slug,"url":format!("{base}{}", Self::path(&slug))});
        }
        Ok(
            json!({"drives":drives,"port":self.port,"url":"${origin}","origin":"${origin}","endpoints":endpoints,"graphqlUrl":graphql}),
        )
    }

    /// The drives of a server with these settings, by the slug of their
    /// declaration. As in TypeScript, a drive on another server is not an
    /// output, and of two drives with one declared slug the later one counts.
    fn served(&self, node: &Config) -> Result<BTreeMap<String, DriveDeclaration>> {
        let mut served = BTreeMap::new();
        for (declared, drive) in node.drives.iter().zip(node.resolve_drives()?) {
            if drive.remote.is_some() {
                continue;
            }
            // The drives of this host are resolved already.
            let own = self.declared.iter().find(|(_, slug)| **slug == drive.slug);
            let alias = own.map_or(&declared.slug, |(alias, _)| alias);
            served.insert(alias.clone(), drive);
        }
        Ok(served)
    }

    /// Output compatible with the Switchboard runner's strict schema.
    pub fn live_outputs(&self, live: &Live<'_>) -> Result<Value> {
        let base = format!("{}{}", live.origin, live.prefix);
        let mut endpoints = json!({"graphql":format!("{base}/graphql")});
        if live.mcp {
            endpoints["mcp"] = json!(format!("{base}/mcp"));
        }
        let mut drives = json!({});
        for (alias, DriveDeclaration { slug, id, .. }) in self.served(live.node)? {
            // A full store has no room for a new drive, and somebody can delete
            // one. The server runs without it, so name what it would have.
            let id = live.ids.get(&slug).or(id.as_ref()).unwrap_or(&slug);
            drives[alias] = json!({"id":id,"url":format!("{base}{}",Self::path(&slug))});
        }
        Ok(json!({"origin":live.origin,"endpoints":endpoints,"drives":drives}))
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
