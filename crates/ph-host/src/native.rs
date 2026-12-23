use super::*;
use ph_runtime::{Renown, RenownSource};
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
        host: &Host,
        sources: &Sources,
        notices: &mut Vec<String>,
    ) -> Result<Self> {
        let mut node = Config::at(Path::new(&sources.user_data).join("switchboard"));
        node.project_root = Some((&sources.project_root).into());
        node.examples = false;
        node.document_drive = true;
        node.app_name = host.profile["name"]
            .as_str()
            .unwrap_or(&host.name)
            .to_owned();
        node.protocol = host.protocol()?;
        node.drives = host.drives()?;
        // Only declarations on the host replace the default. A plugin's
        // drive is added alongside it, just as in the Switchboard runner.
        if node.drives.is_empty() {
            let mut drive = DriveDeclaration::new("powerhouse");
            drive.name = Some("Powerhouse".into());
            node.drives.push(drive);
        }
        let reactor = &host.reactor;
        let renown = &reactor["renown"];
        if let Some(url) = renown["url"].as_str() {
            node.renown = Some(Renown {
                source: RenownSource::Rest,
                url: url.into(),
                cache_ttl_ms: 60_000,
            });
        }
        if let Some(chain) = renown["chainId"].as_u64() {
            node.chain_id = chain.try_into()?;
        }
        if let Some(network) = renown["networkId"].as_str() {
            node.network_id = network.into();
        }
        if let Some(backends) = reactor["backends"].as_object() {
            ensure!(
                backends.len() <= 1,
                "a native Switchboard uses one writer backend per process"
            );
            for backend in backends.values() {
                ensure!(
                    backend["kind"] == "in-process",
                    "Switchboard requires an in-process backend"
                );
                let storage = &backend["storage"];
                match storage["kind"].as_str() {
                    None if storage.is_null() => {}
                    Some("memory") => node.memory = true,
                    Some("path") => {
                        if let Some(path) = storage["dataDir"].as_str() {
                            node.data_dir = Path::new(&sources.project_root).join(path);
                        }
                    }
                    Some("postgres") => {
                        node.postgres_env = Some("PH_REACTOR_DATABASE_URL".into());
                        notices.push("Set PH_REACTOR_DATABASE_URL before starting the server. No inline database credentials were exported.".into());
                    }
                    _ => bail!("unsupported native storage"),
                }
                ensure!(
                    backend["readModel"]["url"].is_null(),
                    "separate read-model databases require a custom projection"
                );
                if backend["packages"]["dynamic"] == true || !backend["packages"]["specs"].is_null()
                {
                    notices.push("Supply executable packages with approved local manifests. The host import does not fetch or activate packages.".into());
                }
            }
        }
        let port = host
            .runner
            .get("port")
            .map(|v| serde_json::from_value::<u16>(v.clone()))
            .transpose()?
            .unwrap_or(4001);
        let address = match host.runner["host"].as_str() {
            None | Some("localhost") => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Some(ip) => ip.parse()?,
        };
        // This projection includes only recognized settings. A foreign access
        // policy must never accidentally become an open public service.
        ensure!(
            address.is_loopback(),
            "imported hosts require a loopback listener. Configure public access in Switchboard explicitly"
        );
        ensure!(
            host.config.is_null() || host.config.as_object().is_some_and(|o| o.is_empty()),
            "custom Switchboard config requires an explicit native mapping"
        );
        let mut mcp = false;
        let mut attachments = false;
        let mut workflows = reactor["workflows"] == true;
        let mut analytics = false;
        let mut ai = None;
        let mut external = vec![];
        for selection in host.plugins()? {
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
                    workflows = reactor["workflows"] != false;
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
            own_variables: own_variables(host),
            port,
            host: address,
            mcp,
            attachments,
            workflows,
            ai,
            analytics,
            host_plugins: host.runner.get("plugins").map(|_| external),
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

fn own_variables(host: &Host) -> Vec<&'static str> {
    let reactor = &host.reactor;
    let storage = reactor["backends"]
        .as_object()
        .and_then(|all| Some(&all.values().next()?["storage"]["kind"]));
    let local = storage.is_some_and(|kind| kind == "path" || kind == "memory");
    let database = ["PH_REACTOR_DATABASE_URL", "PH_SWITCHBOARD_DATABASE_URL"];
    [
        (
            "/protocol/featureFlags/documentDecisions",
            "REACTOR_DOCUMENT_DECISIONS",
        ),
        (
            "/protocol/featureFlags/authEnforcement",
            "REACTOR_AUTH_ENFORCEMENT",
        ),
        ("/protocol/featureFlags/authGroups", "REACTOR_AUTH_GROUPS"),
        (
            "/protocol/featureFlags/authConditions",
            "REACTOR_AUTH_CONDITIONS",
        ),
        ("/protocol/featureFlags/undoV3", "REACTOR_UNDO_V3"),
        ("/protocol/createSignaturePolicy", "CREATE_SIGNATURE_POLICY"),
        (
            "/protocol/unsupportedStoredDocuments",
            "REACTOR_UNSUPPORTED_STORED_DOCUMENTS",
        ),
        ("/workflows", "PH_WORKFLOWS_ENABLED"),
    ]
    .into_iter()
    .filter(|(pointer, _)| reactor.pointer(pointer).is_some_and(|v| !v.is_null()))
    .map(|(_, name)| name)
    .chain(database.into_iter().filter(|_| local))
    .collect()
}
