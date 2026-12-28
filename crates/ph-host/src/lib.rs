//! Portable deployment inputs for a Rust server, an embedded desktop node
//! and a co-hosted Connect site. Consumption of ph-host-export is data-only.
//! Only a separate, explicit TS export step executes a project's host.js.
mod browser;
mod layer;
mod native;
pub mod plugins;
pub mod runs;
mod settings;
pub mod tokens;
mod verb;
pub mod window;
use anyhow::{Context, Result, bail, ensure};
pub use browser::{WORKFLOWS, open_workflows};
pub use native::{Live, Server};
use ph_runtime::{Config, DriveDeclaration, Protocol};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use settings::{Member, parse};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
pub use tokens::{Hidden, Running, Sources};
pub use verb::Verb;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Export {
    pub format: String,
    pub version: u32,
    pub project: Project,
    pub name: String,
    pub host: Host,
    pub members: BTreeMap<String, Host>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    pub name: String,
    pub root: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Host {
    pub name: String,
    pub runner: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub profile: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub reactor: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub config: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<BTreeMap<String, Child>>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Child {
    pub host: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub runner: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub reactor: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub config: Value,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Deployment {
    pub project: String,
    pub name: String,
    pub desktop: Option<Config>,
    pub switchboard: Option<Server>,
    pub connect: Option<Value>,
    pub notices: Vec<String>,
}

impl Host {
    fn module(&self) -> Result<&str> {
        self.runner["module"]
            .as_str()
            .filter(|s| !s.is_empty())
            .with_context(|| format!("missing runner for {}", self.name))
    }

    pub fn with_child(&self, wrapper: &Child) -> Result<Self> {
        let mut child = self.clone();
        if !wrapper.runner.is_null() {
            child
                .runner
                .as_object_mut()
                .context("expected runner")?
                .extend(
                    wrapper
                        .runner
                        .as_object()
                        .context("invalid child runner")?
                        .clone(),
                );
        }
        if !wrapper.reactor.is_null() {
            child.reactor = wrapper.reactor.clone();
        }
        if !wrapper.config.is_null() {
            child.config = wrapper.config.clone();
        }
        Ok(child)
    }

    fn default_verb(&self) -> Option<&str> {
        self.runner["defaultVerb"].as_str()
    }

    /// TypeScript can serve HTTPS itself, from a setting of the runner or of
    /// the server.
    fn https(&self) -> bool {
        let server = |config: &Value| config["server"]["https"].clone();
        [
            self.runner["https"].clone(),
            server(&self.config),
            server(&self.config["switchboard"]),
        ]
        .iter()
        .any(|value| !value.is_null() && *value != false)
    }
}

impl Export {
    pub fn read(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() <= 8 * 1024 * 1024, "host export exceeds 8 MiB");
        let export: Self = serde_json::from_slice(bytes)?;
        export.validate()?;
        Ok(export)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.format == "ph-host-export" && self.version == 1,
            "unsupported host export"
        );
        ph_wire::validate_name(&self.project.name)?;
        ph_wire::validate_name(&self.name)?;
        ensure!(!self.project.root.is_empty(), "missing declared root");
        let mut reached = BTreeSet::new();
        let mut active = BTreeSet::new();
        self.visit(&self.host, &mut active, &mut reached)?;
        ensure!(
            self.members.len() == reached.len(),
            "unreachable host member"
        );
        Ok(())
    }
    fn visit<'a>(
        &'a self,
        host: &'a Host,
        active: &mut BTreeSet<&'a str>,
        reached: &mut BTreeSet<&'a str>,
    ) -> Result<()> {
        ph_wire::validate_name(&host.name)?;
        host.module()?;
        if let Some(children) = &host.children {
            ensure!(active.len() < 32, "host nesting limit");
            for child in children.values() {
                let name = child.host.as_str();
                ensure!(active.insert(name), "circular host composition at {name}");
                if reached.insert(name) {
                    self.visit(
                        self.members
                            .get(name)
                            .with_context(|| format!("missing host member {name}"))?,
                        active,
                        reached,
                    )?;
                }
                active.remove(name);
            }
        }
        Ok(())
    }

    pub fn members(&self) -> Result<Vec<(String, String, Host)>> {
        self.validate()?;
        let Some(children) = &self.host.children else {
            return Ok(vec![(
                self.name.clone(),
                self.name.clone(),
                self.host.clone(),
            )]);
        };
        children
            .iter()
            .map(|(key, wrapper)| {
                let child = self.members[&wrapper.host].with_child(wrapper)?;
                Ok((key.clone(), wrapper.host.clone(), child))
            })
            .collect()
    }

    /// The verb of this host and the verb of its members. As in TypeScript,
    /// `run` stands for the default verb at each level.
    pub(crate) fn verbs(&self, verb: Verb) -> (Verb, impl Fn(&Host) -> Verb + use<>) {
        let verb = verb.start(self.host.default_verb());
        (verb, move |member| verb.start(member.default_verb()))
    }

    /// Resolve the Switchboard before its consumers. URLs use the browser
    /// origin so the same archive works on a random port or behind a proxy.
    pub fn deploy(&self, mut sources: Sources) -> Result<Deployment> {
        let mut notices = vec![];
        let mut server = None;
        let mut browser = None;
        let mut desktop = None;
        let mut client = None;
        let compound = self.host.children.is_some();
        let (_, verb) = self.verbs(sources.verb);
        if compound {
            // As in TypeScript, a member reads only the other members.
            sources.running = None;
            self.wiring(&sources, &mut notices)?;
        }
        for (key, folder, host) in self.members()? {
            let label = if compound {
                format!("the member {key} ({})", host.name)
            } else {
                format!("the host {}", host.name)
            };
            ensure!(
                !host.https(),
                "{label} serves HTTPS itself. A Rust server needs a proxy for this. Remove the https setting, and see \"Serve HTTPS\" in docs/deployment.md of powerhouse-rs"
            );
            match host.module()? {
                SWITCHBOARD => {
                    ensure!(
                        server.is_none(),
                        "{label}: a deployment has one Switchboard, and this host has several. Export and run each one as its own host with ph-rs run"
                    );
                    let verb = verb(&host);
                    let member = Member::read(label, verb, &sources.host(&host)?)?;
                    let settings = Server::project(&member, &sources, &mut notices)?;
                    sources.members.insert((folder, key), settings.outputs()?);
                    server = Some(settings);
                }
                CONNECT => {
                    ensure!(
                        client.is_none(),
                        "{label}: a deployment has one Connect, and this host has several. Export and run each one as its own host with ph-rs run"
                    );
                    client = Some((label, host));
                }
                COMPOUND | DESKTOP => bail!(
                    "{label} is a compound host of its own. List its members directly in this host, or run it alone with ph-rs run"
                ),
                name => bail!("{label}: {}", unknown(name)),
            }
        }
        if let Some((label, host)) = client {
            let resolved = sources.host(&host)?;
            let member = Member::read(label, verb(&host), &resolved)?;
            if let Some(settings) = &server {
                ensure!(
                    settings.node.protocol.resolve()? == browser::protocol(&member)?.resolve()?,
                    "host replay settings disagree"
                );
            }
            browser = Some(browser::project(
                &member,
                &resolved,
                &self.project.name,
                &sources,
                compound,
                &mut notices,
            )?);
        }
        if let Some(site) = &browser {
            let shown = sources.hidden.json(site).to_string();
            let names = sources.hidden.names().into_iter();
            let names: Vec<_> = names
                .filter(|name| shown.contains(&format!("${{{name}}}")))
                .collect();
            if !names.is_empty() {
                notices.push(format!(
                    "Everybody who opens Connect can read the values of these variables: {}.",
                    names.join(", ")
                ));
            }
        }
        if let Some(s) = &server {
            let mut node = s.node.clone();
            if let Some(name) = self.host.profile["name"].as_str() {
                node.app_name = name.into();
            }
            // The server and the embedded application must not contend for
            // a single writer lease. Default to independent local copies.
            node.data_dir = Path::new(&sources.user_data).join("desktop");
            node.postgres_env = None;
            node.hypercore = None;
            if self.host.module()? == DESKTOP {
                notices.push("The desktop profile runs as an embedded Rust node with its own storage. Use a remote drive declaration to follow a running server.".into());
            }
            desktop = Some(node);
        }
        Ok(Deployment {
            project: self.project.name.clone(),
            name: self.name.clone(),
            desktop,
            switchboard: server,
            connect: browser,
            notices: notices.iter().map(|n| sources.hidden.text(n)).collect(),
        })
    }

    /// Check the settings of a compound host itself.
    fn wiring(&self, sources: &Sources, notices: &mut Vec<String>) -> Result<()> {
        let host = sources.host(&Host {
            children: None,
            ..self.host.clone()
        })?;
        let label = format!("the host {}", host.name);
        let children = self.host.children.as_ref().context("missing members")?;
        ensure!(
            host.reactor.is_null(),
            "{label}: a host with children has no reactor of its own. Move it to a member"
        );
        parse::<settings::Profile>(&label, "profile", &host.profile)?;
        let wiring: settings::Wiring = parse(&label, "config", &host.config)?;
        wiring.validate(&label, children)?;
        let mut unused = |key: &str, why: &str| {
            notices.push(format!("{label}: {key} has no effect here. {why}"));
        };
        if wiring.runtime_record == Some(false) {
            unused(
                "config.runtimeRecord",
                "ph-rs run always writes a run record, because ph-rs ps and ph-rs stop need it.",
            );
        }
        if wiring.csp_registry_sync == Some(true) {
            unused("config.cspRegistrySync", REGISTRY);
        }
        match host.module()? {
            // The schema of the generic runner accepts other keys.
            COMPOUND => {}
            DESKTOP => {
                let runner: settings::DesktopRunner = parse(&label, "runner", &host.runner)?;
                let shell = runner.shell.as_ref();
                let tauri = "ph-rs run HOST build --tauri uses the published shell.";
                let rust =
                    "ph-rs run HOST build packages the Rust server instead of a TypeScript one.";
                for (key, set, why) in [
                    (
                        "shell.project",
                        shell.is_some_and(|shell| shell.project.is_some()),
                        tauri,
                    ),
                    ("vendorStack", runner.vendor_stack.is_some(), rust),
                    ("phCliVersion", runner.ph_cli_version.is_some(), rust),
                    ("phCliSpec", runner.ph_cli_spec.is_some(), rust),
                    ("bundleBackend", runner.bundle_backend.is_some(), rust),
                ] {
                    if set {
                        unused(&format!("runner.{key}"), why);
                    }
                }
            }
            name => bail!("{label}: {}", unknown(name)),
        }
        if sources.verb.ignores(host.default_verb()) {
            unused("runner.defaultVerb", VERB);
        }
        Ok(())
    }
}

/// Why Rust does not run a host with this module.
fn unknown(module: &str) -> String {
    if module.starts_with("@powerhousedao/clint/") {
        let place = match module.ends_with("/clint-runner") {
            true => {
                "do not make the Rust server one of its children. Give its mastra-runner child the address"
            }
            false => "give it the address",
        };
        return format!(
            "Rust does not start the assistant host {module}. Start it with the TypeScript CLI (ph run), and {place} of a drive on the Rust server in reactor.backends.NAME.remote.url, such as http://127.0.0.1:4001/d/DRIVE. See docs/interop.md"
        );
    }
    format!("no Rust host adapter for {module}")
}

const SWITCHBOARD: &str = "@powerhousedao/ph-cli/runners/switchboard";
const CONNECT: &str = "@powerhousedao/ph-cli/runners/connect";
const COMPOUND: &str = "@powerhousedao/host-core/runners/compound";
const DESKTOP: &str = "@powerhousedao/desktop/runner";
/// Why settings of the TypeScript package registry do nothing.
const REGISTRY: &str = "A Rust host never loads packages from a registry while it runs.";
const STRICT: &str = "A Rust server never moves to another port. Choose a free one with --port.";
const VERB: &str = "ph-rs run starts the host with the verb run, so the plugins for other verbs stay off. ph-rs dev opens it in a window.";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_https_host_points_to_the_guide() -> Result<()> {
        let deploy = |runner: Value, config: Value| {
            let mut host = json!({"name": "team",
                "runner": {"module": "@powerhousedao/ph-cli/runners/switchboard"},
                "reactor": {"backends": {}}, "config": config});
            let settings = host["runner"].as_object_mut().context("runner")?;
            settings.extend(runner.as_object().context("runner")?.clone());
            let export = json!({"format": "ph-host-export", "version": 1, "name": "team",
                "project": {"name": "team", "root": "/project"}, "host": host, "members": {}});
            let export = Export::read(&serde_json::to_vec(&export)?)?;
            let result = export.deploy(Sources::default());
            anyhow::Ok(result.map_err(|error| format!("{error:#}")).err())
        };
        let certificate = json!({"keyPath": "key.pem", "certPath": "cert.pem"});
        for (runner, config) in [
            (json!({"https": true}), Value::Null),
            (json!({}), json!({"server": {"https": certificate}})),
            (
                json!({}),
                json!({"switchboard": {"server": {"https": certificate}}}),
            ),
        ] {
            let error = deploy(runner, config)?.context("the host is accepted")?;
            ensure!(error.contains("docs/deployment.md"), "{error}");
        }
        let error = deploy(json!({"https": false}), Value::Null)?;
        ensure!(error.is_none_or(|error| !error.contains("HTTPS")));
        Ok(())
    }
}
