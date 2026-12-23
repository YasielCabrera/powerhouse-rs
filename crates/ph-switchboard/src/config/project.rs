//! `powerhouse.config.json`, the project file that the TypeScript server
//! reads from its working directory. Each key that has a Rust counterpart
//! acts as the matching environment variable, below every other layer.
use super::{AuthorizationPolicy, Config};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
};

pub(crate) const FILE: &str = "powerhouse.config.json";
/// Sections in which an unread key is worth a warning. The others configure
/// Connect, Studio and the code generators.
const SECTIONS: [&str; 5] = ["ai", "auth", "reactor", "switchboard", "workflows"];
const RENOWN: [(&str, &str); 3] = [
    ("RENOWN_SOURCE", "/auth/renown/source"),
    ("RENOWN_URL", "/auth/renown/url"),
    ("SWITCHBOARD_URL", "/auth/renown/switchboardUrl"),
];
const READ: [&str; 8] = [
    "ai.demoKeyFile",
    "auth.admins",
    "auth.enabled",
    "auth.renown",
    "reactor.keyframes",
    "switchboard.port",
    "workflows.documents",
    "workflows.enabled",
];

pub(super) struct Project {
    name: String,
    folder: PathBuf,
    value: Value,
}

impl Project {
    /// TypeScript ignores a file that it cannot parse. Refuse it instead: the
    /// file can hold the access policy, and a typing error must not drop it.
    pub fn read(folder: &Path) -> Result<Option<Self>> {
        let path = folder.join(FILE);
        let name = path.display().to_string();
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            // A link without a target is a mistake, such as a missing mount.
            Err(e) if e.kind() == ErrorKind::NotFound && !path.is_symlink() => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("could not read {name}")),
        };
        // A syntax error only has a position, never the text of the file.
        let value: Value =
            serde_json::from_slice(&bytes).with_context(|| format!("{name} is not valid JSON"))?;
        ensure!(value.is_object(), "{name} must hold a JSON object");
        let project = Self {
            name,
            folder: folder.to_owned(),
            value,
        };
        project.validate()?;
        Ok(Some(project))
    }

    fn get(&self, pointer: &str) -> Option<&Value> {
        self.value.pointer(pointer).filter(|v| !v.is_null())
    }

    fn validate(&self) -> Result<()> {
        let check = |pointer: &str, valid: fn(&Value) -> bool, expected: &str| {
            ensure!(
                self.get(pointer).is_none_or(valid),
                "{}: {} must be {expected}",
                self.name,
                dotted(pointer)
            );
            Ok(())
        };
        check("/auth", Value::is_object, "an object")?;
        for flag in [
            "/auth/enabled",
            "/workflows/enabled",
            "/workflows/documents",
        ] {
            check(flag, Value::is_boolean, "true or false")?;
        }
        let addresses = |v: &Value| {
            v.as_array()
                .is_some_and(|list| list.iter().all(Value::is_string))
        };
        check("/auth/admins", addresses, "a list of addresses")?;
        check("/auth/renown", Value::is_object, "an object")?;
        for (_, pointer) in RENOWN {
            check(pointer, Value::is_string, "text")?;
        }
        check("/ai/demoKeyFile", Value::is_string, "a path")?;
        let port = |v: &Value| v.as_u64().is_some_and(|n| n <= u16::MAX.into());
        check("/switchboard/port", port, "a port number")?;
        if let Some(rules) = self.get("/reactor/keyframes") {
            serde_json::from_value::<ph_runtime::Config>(json!({"keyframes": rules}))
                .map_err(Into::into)
                .and_then(|node| node.keyframes.validate())
                .with_context(|| format!("{}: invalid reactor.keyframes", self.name))?;
        }
        Ok(())
    }

    /// The value this file gives to an environment variable that is not set.
    /// `set` names the settings that the `--config` file decides itself.
    pub fn variable(
        &self,
        name: &str,
        set: &dyn Fn(&str) -> bool,
        environment: &dyn Fn(&str) -> Option<String>,
    ) -> Option<String> {
        let present = |names: &[&str]| names.iter().any(|name| environment(name).is_some());
        let text = |pointer: &str| self.get(pointer)?.as_str().map(str::to_owned);
        let enabled = |pointer: &str| {
            self.get(pointer)
                .is_some_and(|v| v == true)
                .then(|| "true".to_owned())
        };
        match name {
            "AUTH_ENABLED"
                if !set("/authorization/policy") && !present(&["PH_SWITCHBOARD_AUTH_POLICY"]) =>
            {
                enabled("/auth/enabled")
            }
            "ADMINS" if !set("/authorization/admins") => {
                let list = self.get("/auth/admins")?.as_array()?;
                let list: Vec<_> = list.iter().filter_map(Value::as_str).collect();
                Some(list.join(","))
            }
            "PH_WORKFLOWS_ENABLED" if !set("/workflowRuntime") => enabled("/workflows/enabled"),
            "PH_WORKFLOWS_DOCUMENTS" if !set("/workflowDocuments") => {
                enabled("/workflows/documents")
            }
            "PH_KEYFRAMES" if !set("/node/keyframes") => {
                Some(self.get("/reactor/keyframes")?.to_string())
            }
            "PORT" if !set("/server/port") => {
                Some(self.get("/switchboard/port")?.as_u64()?.to_string())
            }
            _ => {
                let (_, pointer) = RENOWN.iter().find(|(variable, _)| *variable == name)?;
                // The three keys merge one by one with their variables, as in
                // TypeScript. An authority in the --config file replaces them.
                let decided = set("/node/renown") || set("/node/renownDirectory");
                (!decided || present(&RENOWN.map(|(variable, _)| variable)))
                    .then(|| text(pointer))
                    .flatten()
            }
        }
    }

    /// Settings that no environment variable carries.
    pub fn apply(&self, config: &mut Config) {
        if let Some(ai) = &mut config.ai
            && ai.demo_key_file.is_none()
            && let Some(file) = self.get("/ai/demoKeyFile").and_then(Value::as_str)
        {
            ai.demo_key_file = Some(self.folder.join(file));
        }
    }

    /// An explicit choice wins over this file, but never in silence.
    pub fn opened(&self, config: &Config) -> Option<String> {
        let open = config.authorization.policy == AuthorizationPolicy::Open;
        (open && self.get("/auth/enabled").is_some_and(|v| v == true)).then(|| {
            format!(
                "every caller can read and write on this server. {} sets auth.enabled, but the --config file or the environment selects the OPEN policy. Remove that policy to use auth.enabled",
                self.name
            )
        })
    }

    /// One message for every key of this file that the server does not use.
    /// `set` tells which keys somebody else reports.
    pub fn unused(&self, config: &Config, set: &dyn Fn(&str) -> bool) -> Option<String> {
        let mut keys = vec![];
        for section in SECTIONS {
            for key in self.value[section]
                .as_object()
                .into_iter()
                .flat_map(|o| o.keys())
            {
                let key = format!("{section}.{key}");
                if !READ.contains(&key.as_str()) || (key == "ai.demoKeyFile" && config.ai.is_none())
                {
                    keys.push(key);
                }
            }
        }
        // `ph-rs install` names a package here and approves it for this server.
        let node = &config.node;
        let catalog = node.catalog.iter().map(|entry| &entry.manifest);
        let approved = node.packages.iter().chain(catalog);
        let approved = approved.filter_map(|path| ph_packages::PackageManifest::read(path).ok());
        let approved: Vec<_> = approved.map(|manifest| manifest.name).collect();
        let named = self.get("/packages").and_then(Value::as_array);
        let mut names = named
            .into_iter()
            .flatten()
            .map(|p| p["packageName"].as_str());
        let served = names.all(|name| approved.iter().any(|own| Some(&**own) == name));
        let keys_of_packages = ["packageRegistryUrl", "packages"];
        for key in keys_of_packages.into_iter().filter(|_| !served) {
            let pointer = format!("/{key}");
            if !set(&pointer) && self.get(&pointer).is_some() {
                keys.push(key.to_owned());
            }
        }
        (!keys.is_empty()).then(|| {
            format!(
                "{} has keys with no effect on this server: {}. Add packages with `ph-rs install NAME` and list OAuth apps in workflowOauth",
                self.name,
                keys.join(", ")
            )
        })
    }
}

fn dotted(pointer: &str) -> String {
    pointer.trim_start_matches('/').replace('/', ".")
}
