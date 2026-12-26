//! The document models of a Rust project as a WebAssembly guest: check, print
//! and package them. Also the packages that a project uses.
use crate::{connect, project, shared};
use anyhow::{Context, Result, bail, ensure};
use clap::Subcommand;
use ph_model::Registry;
use ph_packages::{
    archive::rename_folder,
    npm::{Details, Distribution},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

/// The compiled models of a project.
pub struct Guest {
    pub root: PathBuf,
    pub name: String,
    pub version: String,
    /// What Cargo.toml says about the project.
    pub details: Details,
    pub wasm: Vec<u8>,
    pub registry: Registry,
}
impl Guest {
    pub fn compile(folder: &Path) -> Result<Self> {
        let root = root(folder)?.with_context(|| {
            format!(
                "{} is not in a Rust project. Go to the folder of a project, or use --project PATH",
                folder.display()
            )
        })?;
        let models = root.join("models");
        let models = if models.join("Cargo.toml").is_file() {
            &models
        } else {
            &root
        };
        connect::wasm_target(models)?;
        project::lock(models)?;
        let path = connect::model_wasm(models, false)?;
        let wasm = fs::read(path)?;
        let mut registry = Registry::new();
        registry.register_all(ph_model_wasm::load_all(&wasm)?)?;
        let (package, _) = project::package(&root, false)?;
        let text = |key: &str| package[key].as_str().map(str::to_owned);
        // Cargo writes an author as `Name <address>`. The address stays here.
        let author = package["authors"][0].as_str().unwrap_or_default();
        let author = author.split('<').next().unwrap_or_default().trim();
        Ok(Self {
            name: text("name").context("missing package name")?,
            version: text("version").context("missing package version")?,
            details: Details {
                description: text("description"),
                publisher: (!author.is_empty()).then(|| author.to_owned()),
                publisher_url: text("homepage"),
                repository: text("repository"),
            },
            root,
            wasm,
            registry,
        })
    }
    /// The behavior cases of the project, sorted by name.
    pub fn cases(&self) -> Result<Vec<(PathBuf, Vec<u8>)>> {
        suites(&self.root.join("cases"))
    }
}

/// The files of cases in this folder, sorted by name. It need not exist.
pub fn suites(folder: &Path) -> Result<Vec<(PathBuf, Vec<u8>)>> {
    if !folder.is_dir() {
        return Ok(vec![]);
    }
    let files = fs::read_dir(folder)?.collect::<std::io::Result<Vec<_>>>()?;
    let files = files.into_iter().map(|entry| entry.path());
    let mut files: Vec<_> = files
        .filter(|path| path.extension().is_some_and(|end| end == "json"))
        .collect();
    files.sort();
    let read = |path: PathBuf| Ok((path.clone(), fs::read(path)?));
    files.into_iter().map(read).collect()
}

/// The Rust project that contains this folder.
pub fn root(folder: &Path) -> Result<Option<PathBuf>> {
    let folder = dunce::canonicalize(folder)
        .with_context(|| format!("missing project folder {}", folder.display()))?;
    let found = project::enclosing(&folder).map(Path::to_owned);
    let own = || folder.join("Cargo.toml").is_file().then(|| folder.clone());
    Ok(found.or_else(own))
}

/// The ID, version and name of each model.
pub fn summary(registry: &Registry) -> Value {
    let models = registry.iter().map(
        |m| json!({"type":m.id(),"version":m.version(),"name":m.definition()["model"]["name"]}),
    );
    Value::Array(models.collect())
}

#[derive(Subcommand)]
pub enum Model {
    /// Check that the models of this project are ready for a release. It
    /// compiles them, runs the cases in the folder `cases`, builds the package
    /// in a temporary folder, and loads it as a server does.
    Check(Check),
    /// Print the definition of a model, or the models of this project.
    #[command(args = shared::uses(shared::CATALOG))]
    Inspect(Inspect),
}

#[derive(clap::Args)]
pub struct Check {
    /// The folder of the project.
    #[arg(long, default_value = ".")]
    project: PathBuf,
}
impl Check {
    pub async fn run(&self) -> Result<()> {
        crate::check::run(&self.project).await
    }
}

#[derive(clap::Args)]
pub struct Inspect {
    /// The document type, such as team/task or team/task@2. Without a version,
    /// this is the latest one. Without a type, print the models of the project.
    #[arg(value_name = "TYPE[@VERSION]")]
    model: Option<String>,
    /// Print the generated GraphQL schema.
    #[arg(long, requires = "model")]
    sdl: bool,
    /// The folder of the project.
    #[arg(long, default_value = ".")]
    project: PathBuf,
}
impl Inspect {
    pub fn run(&self, config: ph_runtime::Config) -> Result<()> {
        let Some(name) = &self.model else {
            return crate::print(&summary(&Guest::compile(&self.project)?.registry));
        };
        let (id, version) = match name.rsplit_once('@') {
            Some((id, version)) => {
                let version = version.parse::<u32>();
                (
                    id,
                    Some(version.context("use a version such as team/task@2")?),
                )
            }
            None => (name.as_str(), None),
        };
        let find = |registry: &Registry| match version {
            Some(version) => registry.get(id, version).cloned(),
            None => registry.latest(id).cloned(),
        };
        let catalog = ph_runtime::Builder::new(config).catalog()?;
        let model = match find(&catalog.registry) {
            Some(model) => Some(model),
            // Only a project that has this model must compile.
            None if root(&self.project)?.is_some() => {
                find(&Guest::compile(&self.project)?.registry)
            }
            None => None,
        };
        let model = model.with_context(|| {
            format!("no model {name}. `ph-rs models` lists the installed ones, and `ph-rs model inspect` the ones of a project")
        })?;
        if self.sdl {
            use ph_api::Subgraph;
            println!("{}", ph_api::ModelGraph::new(&model)?.sdl());
            return Ok(());
        }
        crate::print(model.definition())
    }
}

/// The options of `ph-rs build`.
#[derive(clap::Args)]
pub struct Build {
    /// The folder of the project.
    #[arg(long, default_value = ".")]
    project: PathBuf,
    /// The folder of the package. The default is dist/package in the project.
    /// The files of an earlier build are replaced, and the ones that you
    /// added stay.
    #[arg(long, value_name = "FOLDER")]
    out_dir: Option<PathBuf>,
    /// The npm name. The default is the name in Cargo.toml.
    #[arg(long)]
    name: Option<String>,
}
/// Add what the author added, such as a README or an .npmrc, to the next
/// package. The old one stays complete. `place` is a folder in both. Returns
/// the links, which nobody can copy on every system.
fn keep(old: &Path, next: &Path, place: &Path, generated: &[String]) -> Result<Vec<PathBuf>> {
    let mut links = vec![];
    for entry in fs::read_dir(old.join(place))? {
        let entry = entry?;
        let place = place.join(entry.file_name());
        let name = place.to_string_lossy().replace('\\', "/");
        let folder = format!("{name}/");
        if generated.contains(&name) || generated.contains(&folder) {
            continue;
        }
        let shared = generated.iter().any(|file| file.starts_with(&folder));
        let target = next.join(&place);
        let kind = entry.file_type()?;
        if kind.is_dir() {
            if !shared {
                fs::create_dir_all(&target)?;
            }
            links.extend(keep(old, next, &place, generated)?);
        } else if !target.try_exists()? {
            fs::create_dir_all(target.parent().context("missing folder")?)?;
            if kind.is_symlink() {
                links.push(place);
                continue;
            }
            // Not every file system has hard links.
            let from = entry.path();
            fs::hard_link(&from, &target)
                .or_else(|_| fs::copy(&from, &target).map(drop))
                .with_context(|| format!("copy {}", from.display()))?;
        }
    }
    Ok(links)
}
/// Where the old package is while the new one takes its place.
fn aside(output: &Path) -> Result<PathBuf> {
    let name = output.file_name().context("missing output folder")?;
    let name = format!(".{}.ph-rs-old", name.to_string_lossy());
    Ok(output.with_file_name(name))
}
/// Finish what a build left that was killed while it replaced the package.
fn recover(output: &Path) -> Result<()> {
    let old = aside(output)?;
    if !old.try_exists()? {
        return Ok(());
    }
    if output.try_exists()? {
        fs::remove_dir_all(&old).with_context(|| format!("cannot remove {}", old.display()))
    } else {
        rename_folder(&old, output).with_context(|| format!("cannot restore {}", output.display()))
    }
}
/// Put the finished package in the place of the old one. After a failure, the
/// old one is there again.
fn replace(output: &Path, next: &Path, links: &[PathBuf]) -> Result<()> {
    let old = aside(output)?;
    let failed = || format!("cannot replace {}", output.display());
    rename_folder(output, &old).with_context(failed)?;
    let mut moved = 0;
    let result = links
        .iter()
        .try_for_each(|link| {
            fs::rename(old.join(link), next.join(link))?;
            moved += 1;
            Ok(())
        })
        .and_then(|()| rename_folder(next, output));
    let Err(error) = result else {
        // An open file can hold it. The next build removes it then.
        let _ = fs::remove_dir_all(&old);
        return Ok(());
    };
    let back = links[..moved]
        .iter()
        .try_for_each(|link| fs::rename(next.join(link), old.join(link)))
        .and_then(|()| rename_folder(&old, output));
    if let Err(reason) = back {
        bail!(
            "{}: {error}. The old package is in {} now, because it cannot go back: {reason}",
            failed(),
            old.display()
        );
    }
    Err(error).with_context(failed)
}
impl Build {
    pub fn run(&self) -> Result<Value> {
        let guest = Guest::compile(&self.project)?;
        let name = self.name.as_ref().unwrap_or(&guest.name);
        let suites: Vec<_> = guest.cases()?.into_iter().map(|(_, bytes)| bytes).collect();
        let package =
            Distribution::build(name, &guest.version, &guest.wasm, &suites, &guest.details)?;
        let output = self.out_dir.clone();
        let output = output.unwrap_or_else(|| guest.root.join("dist/package"));
        let output = std::path::absolute(output)?;
        recover(&output)?;
        let old = output.try_exists()?;
        let mut generated = Vec::<String>::new();
        if old && fs::read_dir(&output)?.next().is_some() {
            let file = fs::read(output.join("package.json")).unwrap_or_default();
            let file = serde_json::from_slice::<Value>(&file).unwrap_or_default();
            ensure!(
                file["powerhouse"]["abi"].is_number() && output.join("model.wasm").is_file(),
                "{} has other files. Choose another folder with --out-dir",
                output.display()
            );
            // An earlier version of this command can write files that this one
            // does not.
            let files = serde_json::from_value(file["files"].clone());
            generated = files.unwrap_or_default();
        }
        let parent = output.parent().context("missing output folder")?;
        fs::create_dir_all(parent)?;
        let work = tempfile::tempdir_in(parent)?;
        let next = work.path().join("package");
        let digest = package.write(&next)?.digest()?;
        if old {
            let links = keep(&output, &next, Path::new(""), &generated)?;
            replace(&output, &next, &links)?;
        } else {
            rename_folder(&next, &output)?;
        }
        Ok(json!({
            "name": name,
            "version": guest.version,
            "directory": output,
            "manifest": output.join("powerhouse.json"),
            "digest": digest,
            "models": summary(&guest.registry),
            "cases": suites.len(),
        }))
    }
}

struct Approved {
    manifest: PathBuf,
    /// Only a package from a registry has one here.
    version: Option<String>,
    digest: String,
    missing: Vec<ph_packages::MissingPart>,
}
/// The approved packages of a project by name.
fn approved(folder: &Path) -> Result<BTreeMap<String, Approved>> {
    let mut settings = ph_switchboard::Config::default();
    settings.approve_project(folder)?;
    let packages = settings.node.packages.into_iter().map(|path| (path, None));
    let catalog = settings.node.catalog.into_iter();
    let mut found = BTreeMap::new();
    for (path, version) in packages.chain(catalog.map(|p| (p.manifest, p.version))) {
        let text = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        let manifest: ph_packages::PackageManifest = serde_json::from_slice(&text)
            .with_context(|| format!("{} is not a package manifest", path.display()))?;
        let version = match version {
            Some(version) => Some(version),
            None => crate::approve::release(&path)?.map(|release| release.version),
        };
        let digest = manifest.digest()?;
        let package = Approved {
            manifest: path,
            version,
            digest,
            missing: manifest.missing,
        };
        found.insert(manifest.name, package);
    }
    Ok(found)
}

/// The project of a command about packages. It can also be a TypeScript one.
pub fn home(folder: &Path) -> Result<PathBuf> {
    let own = || Ok(dunce::canonicalize(folder)?);
    root(folder)?.map_or_else(own, Ok)
}

/// `ph list`: the approved packages, and the ones that powerhouse.config.json
/// names. A server in Rust loads only the approved ones.
pub fn packages(folder: &Path) -> Result<Value> {
    let folder = home(folder)?;
    let mut list = Vec::new();
    let approved = approved(&folder)?;
    for (name, package) in &approved {
        let mut entry = json!({
            "name": name,
            "version": package.version,
            "digest": package.digest,
            "approved": true,
            "manifest": package.manifest,
        });
        if !package.missing.is_empty() {
            entry["missing"] = json!(package.missing);
        }
        list.push(entry);
    }
    let path = folder.join("powerhouse.config.json");
    if path.is_file() {
        let config: Value = serde_json::from_slice(&fs::read(&path)?)
            .with_context(|| format!("read {}", path.display()))?;
        for package in config["packages"].as_array().into_iter().flatten() {
            let Some(name) = package["packageName"].as_str() else {
                continue;
            };
            if !approved.contains_key(name) {
                list.push(json!({"name":name,"version":package["version"],"approved":false}));
            }
        }
    }
    Ok(Value::Array(list))
}

/// `ph inspect`: the manifest of a package that this project uses.
pub fn package(name: &str, folder: &Path) -> Result<Value> {
    let folder = home(folder)?;
    if let Some(Approved {
        manifest, version, ..
    }) = approved(&folder)?.get(name)
    {
        let package = ph_packages::verify(manifest)?;
        return Ok(json!({
            "name": name,
            "version": version,
            "manifest": manifest,
            "documentModels": package.models().collect::<Vec<_>>(),
            "extensions": package.extensions.iter()
                .map(|e| json!({"kind":e.kind,"export":e.export})).collect::<Vec<_>>(),
            "missing": package.missing(),
        }));
    }
    let plain = Path::new(name).components();
    if plain.clone().count() > 0 && plain.into_iter().all(|c| matches!(c, Component::Normal(_))) {
        let installed = folder.join("node_modules").join(name);
        // A package from `ph-rs build` has the file at its top.
        for file in ["dist/powerhouse.manifest.json", "powerhouse.manifest.json"] {
            let path = installed.join(file);
            if path.is_file() {
                return serde_json::from_slice(&fs::read(&path)?)
                    .with_context(|| format!("read {}", path.display()));
            }
        }
    }
    bail!(
        "the project in {} has no package {name}. `ph-rs list` lists its packages, and `ph-rs model inspect TYPE` prints a document model",
        folder.display()
    )
}

#[test]
fn a_new_build_keeps_only_the_files_of_the_author() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let [old, next] = ["old", "next"].map(|name| folder.path().join(name));
    let write = |root: &Path, names: &[&str]| -> Result<()> {
        for name in names {
            let path = root.join(name);
            fs::create_dir_all(path.parent().context("folder")?)?;
            fs::write(path, root.to_string_lossy().as_bytes())?;
        }
        Ok(())
    };
    let own = ["README.md", "browser/notes.txt", "docs/deep/guide.md"];
    let generated = ["guest.js", "browser/index.js", "gone/old.js"];
    write(&old, &own)?;
    write(&old, &generated)?;
    write(&next, &["browser/index.js"])?;
    keep(&old, &next, Path::new(""), &generated.map(String::from))?;
    for name in own {
        ensure!(next.join(name).is_file(), "{name} is lost");
        ensure!(old.join(name).is_file(), "{name} is gone before the end");
    }
    let index = fs::read_to_string(next.join("browser/index.js"))?;
    assert_eq!(index, next.to_string_lossy());
    ensure!(!next.join("guest.js").exists() && !next.join("gone").exists());
    Ok(())
}

#[test]
fn a_failed_move_leaves_the_old_package() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let output = folder.path().join("package");
    let readme = output.join("README.md");
    fs::create_dir(&output)?;
    fs::write(&readme, "mine")?;

    // The second move fails, because the new package is gone.
    let missing = folder.path().join("missing");
    ensure!(replace(&output, &missing, &[]).is_err());
    assert_eq!(fs::read_to_string(&readme)?, "mine");

    // A build that was killed between the two moves.
    fs::rename(&output, aside(&output)?)?;
    recover(&output)?;
    assert_eq!(fs::read_to_string(&readme)?, "mine");

    let next = folder.path().join("next");
    fs::create_dir(&next)?;
    replace(&output, &next, &[])?;
    ensure!(output.is_dir() && !readme.exists());
    assert_eq!(fs::read_dir(folder.path())?.count(), 1);
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_link_of_the_author_moves_to_the_new_package() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let [output, next] = ["package", "next"].map(|name| folder.path().join(name));
    fs::create_dir_all(output.join("node_modules"))?;
    fs::create_dir(&next)?;
    let link = Path::new("node_modules/tool");
    std::os::unix::fs::symlink(folder.path(), output.join(link))?;
    let links = keep(&output, &next, Path::new(""), &[])?;
    assert_eq!(links, [link]);
    // It returns after a failure. A folder cannot replace a file.
    let file = folder.path().join("file");
    fs::write(&file, "")?;
    ensure!(replace(&output, &file, &links).is_err());
    ensure!(output.join(link).is_symlink());
    replace(&output, &next, &links)?;
    ensure!(output.join(link).is_symlink());
    Ok(())
}
