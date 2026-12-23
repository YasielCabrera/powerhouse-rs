//! The service of an app from `ph-rs run HOST build --tauri`, without its process.
use crate::{Gate, Service, environment};
use anyhow::{Context, Result, ensure};
use ph_packages::archive::{Application, file_digest};
use ph_switchboard::{Config, runtime};
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
};

pub struct Stack {
    app: Application,
    /// The verified files of the installation.
    pub resources: PathBuf,
    pub port: u16,
    gated: bool,
}
impl Stack {
    pub fn open(app: Application, resources: PathBuf) -> Result<Self> {
        app.validate()?;
        for (name, digest) in &app.resources {
            let path = resources.join(name);
            ensure!(
                fs::symlink_metadata(&path)?.is_file() && file_digest(&path)? == *digest,
                "installed asset changed: {name}"
            );
        }
        ensure!(
            app.resources.contains_key("shell.json") && app.resources.contains_key("connect.zip"),
            "missing desktop stack assets"
        );
        let settings: Value = serde_json::from_slice(&fs::read(resources.join("shell.json"))?)?;
        let port = settings["connectPort"].as_u64();
        let port = u16::try_from(port.context("missing desktop port")?)?;
        ensure!(port > 0, "desktop needs a stable origin");
        let gated = settings["signIn"].as_bool();
        Ok(Self {
            app,
            resources,
            port,
            gated: gated.context("missing desktop identity policy")?,
        })
    }
    /// The settings of the local services. An app without them has no
    /// database that could hold documents.
    pub fn services(&self) -> Option<PathBuf> {
        let name = "services.json";
        let present = self.app.resources.contains_key(name);
        present.then(|| self.resources.join(name))
    }
    fn install(&self, root: &Path, node_binary: PathBuf) -> Result<runtime::Config> {
        let mut node = runtime::Config::at(root.join(".ph"));
        node.app_name = self.app.product_name.clone();
        node.examples &= !self.app.no_examples;
        node.directory()?;
        let cache = node.data_dir.join("installed");
        for receipt in &self.app.packages {
            let archive = self.resources.join(receipt.filename());
            node.packages.push(receipt.install(&archive, &cache)?);
        }
        ensure!(node_binary.is_file(), "missing packaged node sidecar");
        node.node_binary = Some(node_binary);
        Ok(node)
    }
    /// `root` is the folder of the person, and `read` gives a variable of the
    /// environment that the shell prepared.
    pub async fn start(
        &self,
        root: &Path,
        node_binary: PathBuf,
        read: environment::Read<'_>,
    ) -> Result<Service> {
        ensure!(root.is_absolute(), "expected absolute profile directory");
        let gate = self
            .gated
            .then(|| Gate::from_shell(root, read))
            .transpose()?;
        let node = self.install(root, node_binary)?;
        let services = match self.services() {
            Some(path) => {
                let settings: Config = serde_json::from_slice(&fs::read(path)?)?;
                let mut settings = settings.desktop_distribution()?;
                // Each account has a folder next to the settings of the person.
                let chosen = root.parent().map(|folder| folder.join("settings.json"));
                let chosen = chosen.filter(|_| self.gated);
                for notice in
                    environment::apply(&mut settings, chosen.as_deref(), self.gated, read)?
                {
                    eprintln!("{notice}");
                }
                settings.validate()?;
                Some(settings)
            }
            None => None,
        };
        Service::start(
            self.resources.join("connect.zip"),
            self.app.resources.get("connect.zip").cloned(),
            services,
            &node,
            self.port,
            gate,
        )
        .await
    }
}
