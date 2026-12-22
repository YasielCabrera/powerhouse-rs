//! Portable deployment inputs for a Rust server, an embedded desktop node
//! and a co-hosted Connect site. Consumption of ph-host-export is data-only.
//! Only a separate, explicit TS export step executes a project's host.js.
mod browser;
mod native;
pub mod plugins;
pub mod runs;
pub mod tokens;
pub mod window;
use anyhow::{Context, Result, bail, ensure};
pub use native::Server;
use ph_runtime::{Config, DriveDeclaration, Protocol};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
pub use tokens::Sources;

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

    fn protocol(&self) -> Result<Protocol> {
        let mut protocol: Protocol = self
            .reactor
            .get("protocol")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?
            .unwrap_or_default();
        // A TS host with no explicit flags uses the TS fleet defaults.
        protocol.feature_flags.get_or_insert_default();
        protocol.resolve()?;
        Ok(protocol)
    }
    fn drives(&self) -> Result<Vec<DriveDeclaration>> {
        Ok(self
            .reactor
            .get("drives")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?
            .unwrap_or_default())
    }
    fn plugins(&self) -> Result<Vec<plugins::Selection>> {
        let Some(v) = self.runner.get("plugins") else {
            return Ok(vec![]);
        };
        plugins::active(v, "run")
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

    /// Resolve the Switchboard before its consumers. URLs use the browser
    /// origin so the same archive works on a random port or behind a proxy.
    pub fn deploy(&self, mut sources: Sources) -> Result<Deployment> {
        let mut notices = vec![];
        let mut server = None;
        let mut browser = None;
        let mut desktop = None;
        let mut client = None;
        for (key, folder, host) in self.members()? {
            ensure!(
                !host.https(),
                "the host {} serves HTTPS itself. A Rust server needs a proxy for this. Remove the https setting, and see \"Serve HTTPS\" in docs/deployment.md of powerhouse-rs",
                host.name
            );
            match host.module()? {
                "@powerhousedao/ph-cli/runners/switchboard" => {
                    ensure!(
                        server.is_none(),
                        "select a single Switchboard per deployment"
                    );
                    let resolved: Host = serde_json::from_value(sources.resolve(&json!(host))?)?;
                    let settings = Server::project(&resolved, &sources, &mut notices)?;
                    sources.outputs.insert((folder, key), settings.outputs());
                    server = Some(settings);
                }
                "@powerhousedao/ph-cli/runners/connect" => {
                    ensure!(client.is_none(), "select a single Connect per deployment");
                    client = Some(host);
                }
                name => bail!("no Rust host adapter for {name}"),
            }
        }
        if let Some(host) = client {
            let resolved: Host = serde_json::from_value(sources.resolve(&json!(host))?)?;
            if let Some(settings) = &server {
                ensure!(
                    settings.node.protocol.resolve()? == resolved.protocol()?.resolve()?,
                    "host replay settings disagree"
                );
            }
            browser = Some(browser::project(
                &resolved,
                &self.project.name,
                &sources,
                &mut notices,
            )?);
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
            if self.host.module()? == "@powerhousedao/desktop/runner" {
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
            notices,
        })
    }
}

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
