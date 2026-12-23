//! The models and packages that a TypeScript host loads from its project. A
//! Rust server runs only what an operator approved, so name each one that has
//! no approved manifest.
use anyhow::{Context, Result};
use ph_packages::PackageManifest;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

/// The files of TypeScript that make a folder a code-first model.
const ENTRIES: [&str; 6] = [
    "index.ts",
    "index.mts",
    "index.tsx",
    "index.js",
    "index.mjs",
    "index.jsx",
];

/// What the operator supplies for a server.
#[derive(Default)]
pub struct Supplied {
    packages: BTreeSet<String>,
    models: BTreeSet<String>,
    /// The source of a package that somebody edits.
    source: Option<PathBuf>,
}
impl Supplied {
    pub fn read(manifests: impl IntoIterator<Item = PathBuf>) -> Result<Self> {
        let mut found = Self::default();
        for path in manifests {
            let manifest = PackageManifest::read(&path)
                .with_context(|| format!("read the package {}", path.display()))?;
            for pin in manifest.models.iter().flat_map(|model| model.provides()) {
                found.models.insert(pin.id.clone());
            }
            found.packages.insert(manifest.name);
        }
        Ok(found)
    }
    /// The packages that `ph-rs package add` approved for the project too.
    pub fn with_project(project: &Path, manifests: &[PathBuf]) -> Result<Self> {
        let mut config = ph_switchboard::Config::default();
        config.approve_project(project)?;
        let catalog = config.node.catalog.into_iter().map(|entry| entry.manifest);
        let approved = config.node.packages.into_iter().chain(catalog);
        Self::read(approved.chain(manifests.iter().cloned()))
    }
    /// The package in this folder is served from its source.
    pub fn edited(&mut self, source: &Path) -> Result<()> {
        let source = dunce::canonicalize(source)?;
        self.packages.extend(name(&source)?);
        self.source = Some(source);
        Ok(())
    }
}

fn read(path: &Path) -> Result<Value> {
    if !path.try_exists()? {
        return Ok(Value::Null);
    }
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("{} is not valid", path.display()))
}
fn name(project: &Path) -> Result<Option<String>> {
    let package = read(&project.join("package.json"))?;
    Ok(package["name"].as_str().map(String::from))
}

/// The folders with a document model, as TypeScript finds them.
fn models(folder: &Path) -> Result<Vec<String>> {
    if !folder.is_dir() {
        return Ok(vec![]);
    }
    let mut found = vec![];
    for entry in fs::read_dir(folder).with_context(|| format!("read {}", folder.display()))? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name == "node_modules" || name.starts_with('.') || !path.is_dir() {
            continue;
        }
        let generated = || -> Result<bool> {
            let mut folders = vec![path.clone()];
            for entry in fs::read_dir(&path)? {
                let entry = entry?;
                let version = entry.file_name();
                let digits = version.to_str().and_then(|name| name.strip_prefix('v'));
                if digits.is_some_and(|v| v.parse::<u32>().is_ok()) {
                    folders.push(entry.path());
                }
            }
            Ok(folders.iter().any(|folder| folder.join("gen").is_dir()))
        };
        if path.join(format!("{name}.json")).is_file()
            || ENTRIES.iter().any(|entry| path.join(entry).is_file())
            || generated()?
        {
            found.push(name.to_owned());
        }
    }
    found.sort();
    Ok(found)
}

/// One message for each local model and each configured package that the
/// server would not have.
pub fn missing(
    server: &ph_host::Server,
    project: &Path,
    supplied: &Supplied,
) -> Result<Vec<String>> {
    let edited = match &supplied.source {
        Some(source) => dunce::canonicalize(project)? == *source,
        None => false,
    };
    // Leave the dot out of the paths in the messages.
    let project = project.strip_prefix(".").unwrap_or(project);
    let config = read(&project.join("powerhouse.config.json"))?;
    let mut messages = vec![];
    if !server.disable_local && !edited {
        local(&config, project, supplied, &mut messages)?;
    }
    // A later source of the same name has no other version in TypeScript.
    let mut packages = BTreeMap::new();
    for entry in config["packages"].as_array().into_iter().flatten() {
        if let Some(name) = entry["packageName"].as_str() {
            packages.insert(name.to_owned(), entry["version"].as_str().map(String::from));
        }
    }
    for spec in &server.packages {
        // The name of a scoped package starts with the same sign.
        let (name, version) = match spec.rfind('@').filter(|at| *at > 0) {
            Some(at) => (&spec[..at], Some(spec[at + 1..].to_owned())),
            None => (spec.as_str(), None),
        };
        if !name.is_empty() {
            packages.entry(name.to_owned()).or_insert(version);
        }
    }
    for (name, version) in packages {
        if supplied.packages.contains(&name) {
            continue;
        }
        let spec = version.map_or(name.clone(), |version| format!("{name}@{version}"));
        messages.push(format!(
            "The package {spec} has no approved manifest, so this server runs without it. In the project folder, run `ph-rs package add {spec} --at-start`. If the package is installed there, you can also run {}",
            import(Path::new(""), &name, &name, "")
        ));
    }
    Ok(messages)
}

fn local(
    config: &Value,
    project: &Path,
    supplied: &Supplied,
    messages: &mut Vec<String>,
) -> Result<()> {
    let folder = config["documentModelsDir"]
        .as_str()
        .unwrap_or("document-models");
    let folder = folder.trim_start_matches("./").trim_end_matches('/');
    let path = project.join(folder);
    let found = models(&path)?;
    if found.is_empty() {
        return Ok(());
    }
    let package = read(&project.join("package.json"))?;
    let named = package["name"].as_str();
    let listed = read(&project.join("powerhouse.manifest.json"))?;
    // One import has all models of a project with an entry point for them.
    let together = !package["exports"]["./document-models"].is_null()
        || (folder == "document-models" && ENTRIES.iter().any(|entry| path.join(entry).is_file()));
    for model in found {
        let same = |id: &str| plain(id.rsplit('/').next().unwrap_or(id)) == plain(&model);
        let stored = read(&path.join(&model).join(format!("{model}.json")))?;
        let listed = listed["documentModels"].as_array().into_iter().flatten();
        let id = stored["id"].as_str().map(String::from).or_else(|| {
            let mut ids = listed.filter_map(|entry| entry["id"].as_str());
            ids.find(|id| same(id)).map(String::from)
        });
        // The type of a code-first model is known only after its code ran.
        let known = match id {
            Some(id) => supplied.models.contains(&id),
            None => {
                named.is_some_and(|name| supplied.packages.contains(name))
                    || supplied.models.iter().any(|id| same(id))
            }
        };
        if known {
            continue;
        }
        let team = named.unwrap_or("project");
        let command = if together {
            let flag = if named.is_none() {
                " --name project"
            } else {
                ""
            };
            let source = match project.to_string_lossy() {
                here if here.is_empty() => ".".into(),
                path => path,
            };
            import(project, &source, team, flag)
        } else {
            let source = path.join(&model).display().to_string();
            let name = format!("{team}-{model}");
            import(project, &source, &name, &format!(" --name {name}"))
        };
        messages.push(format!(
            "The document model {model} in {} has no approved manifest, so this server does not know its documents. Run {command}",
            path.display()
        ));
    }
    Ok(())
}

/// The spelling of a name without the case and the signs between its words.
fn plain(name: &str) -> String {
    let letters = name.chars().filter(|c| c.is_alphanumeric());
    letters.flat_map(char::to_lowercase).collect()
}

/// The command that makes a manifest, and the option that uses it.
fn import(project: &Path, source: &str, name: &str, flags: &str) -> String {
    let folder = name.trim_start_matches('@').replace('/', "-");
    let output = project.join(ph_switchboard::PACKAGES_FOLDER).join(folder);
    let manifest = output.join("powerhouse.json");
    let [source, output, manifest] = [source.into(), output, manifest].map(|path: PathBuf| {
        let path = path.display().to_string();
        match path.contains(' ') {
            true => format!("\"{path}\""),
            false => path,
        }
    });
    format!(
        "`ph-rs package import {source} {output}{flags} --discover` and add `--package {manifest}`"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A host with these settings of `config.switchboard.packages`.
    fn host(packages: Value) -> ph_host::Server {
        let export = json!({
            "format": "ph-host-export", "version": 1, "name": "api", "members": {},
            "project": {"name": "team", "root": "/project"},
            "host": {
                "name": "api",
                "runner": {"module": "@powerhousedao/ph-cli/runners/switchboard"},
                "config": {"switchboard": {"packages": packages}},
            },
        });
        let export = ph_host::Export::read(export.to_string().as_bytes()).unwrap();
        export
            .deploy(Default::default())
            .unwrap()
            .switchboard
            .unwrap()
    }

    #[test]
    fn a_package_supplies_what_it_provides() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let project = folder.path();
        let write = |file: &str, value: Value| -> Result<()> {
            let path = project.join(file);
            fs::create_dir_all(path.parent().context("parent")?)?;
            Ok(fs::write(path, value.to_string())?)
        };
        write("package.json", json!({"name": "@team/app"}))?;
        write("models/Budget/Budget.json", json!({"id": "team/budget"}))?;
        write("models/work-item/index.ts", json!({}))?;
        write("models/old/v1/gen/index.ts", json!({}))?;
        write("models/node_modules/x/index.ts", json!({}))?;
        write(
            "powerhouse.config.json",
            json!({"documentModelsDir": "./models"}),
        )?;
        let server = host(json!({"list": ["@team/board@1.0.0"], "registryPackages": ["plain"]}));
        let names = |supplied: &Supplied, server: &ph_host::Server| -> Result<Vec<String>> {
            let words = missing(server, project, supplied)?.into_iter().map(|text| {
                let rest = text.strip_prefix("The document model ");
                let rest = rest.or_else(|| text.strip_prefix("The package "));
                rest.and_then(|rest| Some(rest.split_once(' ')?.0.to_owned()))
            });
            words.collect::<Option<_>>().context("another message")
        };
        let mut supplied = Supplied::default();
        let all = ["Budget", "old", "work-item", "@team/board@1.0.0", "plain"];
        assert_eq!(names(&supplied, &server)?, all);
        // An old package of the project does not have the known type.
        supplied.packages = ["@team/app", "plain"].map(String::from).into();
        assert_eq!(names(&supplied, &server)?, ["Budget", "@team/board@1.0.0"]);
        supplied.models = ["team/budget".into()].into();
        assert_eq!(names(&supplied, &server)?, ["@team/board@1.0.0"]);
        // The type of a code-first model has the name of its folder.
        supplied.packages.clear();
        supplied.models.insert("team/WorkItem".into());
        assert_eq!(
            names(&supplied, &server)?,
            ["old", "@team/board@1.0.0", "plain"]
        );

        assert!(names(&Supplied::default(), &host(json!({"disableLocal": true})))?.is_empty());
        let mut supplied = Supplied::default();
        supplied.edited(project)?;
        assert!(names(&supplied, &host(json!({})))?.is_empty());
        Ok(())
    }
}
