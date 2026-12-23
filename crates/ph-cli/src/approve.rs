//! `ph-rs package add`: from the name of a published package to a manifest
//! that the operator approved. A server never downloads code, so this command
//! is the only way from a registry to a server. Nothing changes in the catalog
//! until the package is complete.
use crate::{assemble, npmrc, registry};
use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use ph_packages::{Binding, VerifiedPackage};
use ph_registry::{Client, Kind, Release};
use ph_switchboard::{PACKAGES_FOLDER, project_catalog, runtime::Approved, starts_live};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json, value::RawValue};
use std::{
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::process::Command;
use url::Url;
use zeroize::Zeroizing;

/// Holds the token for npm, which reads its name from the configuration.
const TOKEN: &str = "PH_PACKAGE_ADD_TOKEN";
const STAGING: &str = ".staging-";
const CACHE: &str = "npm-cache";

#[derive(Args)]
pub struct Add {
    /// The npm name, with a version or a tag. The default is latest.
    #[arg(value_name = "NAME[@VERSION]")]
    package: String,
    /// Registry base URL, overriding powerhouse.config.json.
    #[arg(long, env = "PH_REGISTRY_URL")]
    registry: Option<String>,
    /// Name of an environment variable with a token for --registry only.
    /// Without it the token comes from the npm configuration.
    #[arg(long)]
    token_env: Option<String>,
    /// Additional public URL prefix approved for tarballs. Never receives the registry token.
    #[arg(long)]
    asset_base: Vec<String>,
    /// Approve the package in this settings file of the server, instead of
    /// the project in the current folder.
    #[arg(long = "switchboard-config", value_name = "FILE")]
    settings: Option<PathBuf>,
    /// Load the package at each start of the server, without installPackage.
    /// A package with a workflow piece or a lifecycle plugin always needs this.
    #[arg(long)]
    at_start: bool,
    /// Export of a workflow piece, for a package that does not list its pieces.
    #[arg(long, value_name = "EXPORT")]
    piece: Vec<String>,
    /// Export of a lifecycle plugin, such as default.
    #[arg(long, value_name = "EXPORT")]
    plugin: Vec<String>,
    /// JSON declaring models, extension entrypoints and typed host options.
    #[arg(long)]
    recipe: Option<PathBuf>,
    /// Rust SDK checkout with npm dependencies installed.
    #[arg(long)]
    sdk: Option<PathBuf>,
}

impl Add {
    pub async fn run(&self) -> Result<Value> {
        let file = match &self.settings {
            Some(path) => dunce::canonicalize(path)
                .with_context(|| format!("open the settings file {}", path.display()))?,
            None => std::path::absolute(project_catalog(Path::new(".")))?,
        };
        let list = List::of(&file, self.settings.is_none());
        // A file that this command cannot change must fail before the download.
        list.read()?;
        let other = self.other(&list)?;
        let packages = match &self.settings {
            Some(_) => file.with_file_name(PACKAGES_FOLDER),
            None => file.parent().context("missing folder")?.to_owned(),
        };
        fs::create_dir_all(&packages)?;
        let _lock = exclusive(&packages)?;

        let address = registry::address(self.registry.as_deref())?;
        let (client, token) = self.client(&address)?;
        let release = client.resolve(&self.package, Kind::Package).await?;
        eprintln!(
            "{} {} from {} ({})",
            release.name, release.version, release.registry, release.integrity
        );
        if let Some(other) = other {
            ensure!(
                !other.has(&release.name)?,
                "{} is already approved in {}. The server reads both files, so add the package there or remove it from there",
                release.name,
                other.file.display()
            );
        }
        let stage = tempfile::Builder::new()
            .prefix(STAGING)
            .tempdir_in(&packages)?;
        let fetched = stage.path().join("release");
        client.fetch(&release, &fetched).await?;
        let built = match self.native(&fetched)? {
            true => fetched,
            false => {
                // The import runs inside this folder, so Node finds the modules.
                let project = stage.path();
                self.dependencies(&fetched, project, &release, token)
                    .await?;
                let output = project.join("package");
                self.build(&fetched, project, &output, &release).await?;
                output
            }
        };
        let package = ph_packages::verify(&built.join("powerhouse.json"))?;
        ensure!(
            package.name == release.name,
            "the package {} contains the manifest of {}",
            release.name,
            package.name
        );
        self.approve(&list, &packages, &built, &package, &release)
    }

    /// The server of this folder reads a settings file and the project.
    fn other(&self, list: &List) -> Result<Option<List>> {
        if !list.project {
            let file = std::path::absolute(project_catalog(Path::new(".")))?;
            return Ok(Some(List::of(&file, true)));
        }
        let Some(file) = ph_switchboard::dotenv::variable("PH_SWITCHBOARD_CONFIG") else {
            return Ok(None);
        };
        let file =
            dunce::canonicalize(&file).with_context(|| format!("open the settings file {file}"))?;
        Ok(Some(List::of(&file, false)))
    }
    fn client(&self, address: &str) -> Result<(Client, Option<Zeroizing<String>>)> {
        let mut client = registry::client(address, &self.asset_base)?;
        let token = match &self.token_env {
            Some(name) => {
                ensure!(
                    self.registry.is_some(),
                    "select --registry or PH_REGISTRY_URL explicitly for authenticated requests"
                );
                let token = std::env::var(name).context("missing registry token")?;
                Some(Zeroizing::new(token))
            }
            None => npmrc::token(&npmrc::files(Path::new(".")), &Url::parse(address)?)?,
        };
        if let Some(token) = &token {
            client = client.bearer(token)?;
        }
        Ok((client, token))
    }

    /// A Rust package brings its own manifest and needs no npm module.
    fn native(&self, folder: &Path) -> Result<bool> {
        let manifest = folder.join("powerhouse.json");
        if !manifest.is_file()
            || self.recipe.is_some()
            || !(self.piece.is_empty() && self.plugin.is_empty())
        {
            return Ok(false);
        }
        let value: Value = serde_json::from_slice(&fs::read(&manifest)?)?;
        if value["formatVersion"].is_null() {
            return Ok(false);
        }
        let package = ph_packages::verify(&manifest)
            .context("the package contains a manifest that is not valid")?;
        let own = |b: &Binding| matches!(b, Binding::Wasm { .. } | Binding::QuickJs { .. });
        Ok(!package.bindings().is_empty()
            && package.bindings().iter().all(own)
            && package.extensions.is_empty())
    }

    /// Install what the package depends on into a project of its own. npm
    /// locks the versions, and no lifecycle script of any package runs.
    async fn dependencies(
        &self,
        package: &Path,
        project: &Path,
        release: &Release,
        token: Option<Zeroizing<String>>,
    ) -> Result<()> {
        let sdk = crate::connect::sdk_root(&self.sdk)?;
        let read = |folder: &Path| -> Result<Value> {
            let bytes = fs::read(folder.join("package.json")).context("missing package.json")?;
            Ok(serde_json::from_slice(&bytes)?)
        };
        let manifest = needs(&read(package)?, &read(&sdk)?)?;
        fs::write(
            project.join("package.json"),
            serde_json::to_vec_pretty(&manifest)?,
        )?;
        let mut npm = Command::new(if cfg!(windows) { "npm.cmd" } else { "npm" });
        // The file of the project has a higher rank than the one of the user,
        // so copy it. Its values can be secret, so only variables have them.
        let mut settings = String::new();
        for (index, (key, value)) in npmrc::entries(Path::new(".npmrc"))?.iter().enumerate() {
            settings += &format!("{key}=${{{TOKEN}_{index}}}\n");
            npm.env(format!("{TOKEN}_{index}"), value.as_str());
        }
        if let Some((scope, _)) = release.name.split_once('/') {
            // Packages of the same scope are usually in the same registry.
            settings += &format!("{scope}:registry={}\n", release.registry);
        }
        if token.is_some() {
            let place = npmrc::scope(&release.registry);
            settings += &format!("{place}:_authToken=${{{TOKEN}}}\n");
        }
        fs::write(project.join(".npmrc"), settings)?;
        if let Some(token) = token {
            npm.env(TOKEN, token.as_str());
        }
        let status = npm
            .current_dir(project)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            // A dependency from Git can choose the program that fetches it.
            .env("npm_config_allow_git", "none")
            // The import installs the same files again from here.
            .env("npm_config_cache", project.join(CACHE))
            .args([
                "install",
                "--ignore-scripts",
                // The import needs the lock, also if npm is set to write none.
                "--save",
                "--package-lock",
                "--no-bin-links",
                "--no-audit",
                "--no-fund",
                "--no-update-notifier",
                "--no-progress",
                "--loglevel=error",
            ])
            .stdout(Stdio::null())
            .status()
            .await
            .context("package add needs npm")?;
        ensure!(
            status.success(),
            "npm could not install the dependencies of {}",
            release.name
        );
        Ok(())
    }

    async fn build(
        &self,
        package: &Path,
        project: &Path,
        output: &Path,
        release: &Release,
    ) -> Result<()> {
        let extra = |kind: &str, exports: &[String]| -> Vec<(String, String)> {
            let exports = exports.iter();
            exports.map(|e| (kind.to_owned(), e.clone())).collect()
        };
        let options = assemble::Options::published(assemble::Published {
            package: package.to_owned(),
            output: output.to_owned(),
            name: release.name.clone(),
            project: project.to_owned(),
            cache: project.join(CACHE),
            recipe: self.recipe.clone(),
            sdk: self.sdk.clone(),
            exports: [extra("piece", &self.piece), extra("plugin", &self.plugin)].concat(),
        });
        options.build().await?;
        Ok(())
    }

    /// Move the package to its place, and then name it in the catalog.
    fn approve(
        &self,
        list: &List,
        packages: &Path,
        built: &Path,
        package: &VerifiedPackage,
        release: &Release,
    ) -> Result<Value> {
        let digest = package.digest()?;
        let live = starts_live(package);
        let name = format!("{}-{}", release.version, &digest[..12]);
        let place = packages.join(&release.name).join(&name);
        let mut entry = Approved::local(place.join("powerhouse.json"));
        entry.registry_url = release.registry.to_string();
        entry.version = Some(release.version.clone());
        entry.digest = Some(digest.clone());
        eprintln!(
            "approve {} {} (integrity {}, digest {digest})",
            release.name, release.version, release.integrity
        );
        if place.try_exists()? {
            // An earlier run ended here, or the same version is added again.
            ensure!(
                ph_packages::verify(&entry.manifest)?.digest()? == digest,
                "{} has other files. Move that folder away and try again",
                place.display()
            );
        } else {
            readable(built)?;
            fs::create_dir_all(place.parent().context("missing folder")?)?;
            fs::rename(built, &place)
                .with_context(|| format!("move the package to {}", place.display()))?;
        }
        let lock = place.with_file_name(format!("{name}.lock.json"));
        replace(&lock, &serde_json::to_vec_pretty(release)?)?;
        let at_start = list.add(&release.name, &entry, self.at_start || !live)?;
        let next = match (at_start, live) {
            (true, true) => "restart the server. It loads the package at each start",
            (true, false) => {
                "restart the server. The package has a workflow piece or a lifecycle plugin, and these start only with the server"
            }
            (false, _) => {
                "restart the server or call reloadPackages as an administrator. Then call installPackage"
            }
        };
        Ok(json!({
            "name": release.name,
            "version": release.version,
            "registry": release.registry,
            "integrity": release.integrity,
            "digest": digest,
            "manifest": entry.manifest,
            "models": package.models().map(|m| json!({"id":m.id,"version":m.version})).collect::<Vec<_>>(),
            "extensions": package.extensions.iter().map(|e| json!({"kind":e.kind,"export":e.export})).collect::<Vec<_>>(),
            "approvedIn": list.file,
            "atStart": at_start,
            "next": next,
        }))
    }
}

/// The project in which npm finds the modules of a package. The server is the
/// host, so it provides the peers that it has in the versions of the SDK.
fn needs(package: &Value, sdk: &Value) -> Result<Value> {
    let group = |value: &Value, name: &str| -> Map<String, Value> {
        value[name].as_object().cloned().unwrap_or_default()
    };
    // Prerelease versions do not match the range of a peer in npm, so these
    // are always the versions that the host was tested with.
    let shared = |name: &str| name == "document-model" || name.starts_with("@powerhousedao/");
    let host = group(sdk, "dependencies");
    let optional = &package["peerDependenciesMeta"];
    let mut all = group(package, "peerDependencies");
    all.retain(|name, _| optional[name]["optional"] != true);
    for (name, version) in &mut all {
        if let Some(own) = host.get(name) {
            *version = own.clone();
        }
    }
    all.extend(group(package, "dependencies"));
    // Some packages name what the host provides only for their development.
    let own = group(package, "devDependencies");
    all.extend(
        own.into_iter()
            .filter(|(name, _)| shared(name) && host.contains_key(name)),
    );
    for (name, version) in &mut all {
        if let Some(own) = host.get(name).filter(|_| shared(name)) {
            *version = own.clone();
        }
    }
    // Every model, and every process of package code, uses these two.
    for name in ["document-model", "zod"] {
        if !all.contains_key(name) {
            let version = host
                .get(name)
                .context("the SDK does not name its modules")?;
            all.insert(name.into(), version.clone());
        }
    }
    for (name, version) in &all {
        let version = version.as_str().context("invalid dependency")?;
        let range = version.strip_prefix("npm:").unwrap_or(version);
        ensure!(
            !range.contains(':') && (version != range || !range.contains('/')),
            "the package depends on {name} from {version}. Only dependencies from a registry are possible"
        );
    }
    let mut overrides = Map::new();
    for (name, version) in all.iter().filter(|(name, _)| shared(name)) {
        overrides.insert(name.clone(), version.clone());
    }
    // npm writes the name to its lock. Without one it is the name of the
    // temporary folder, and the package has another digest each time.
    Ok(
        json!({"name":"dependencies","private":true,"type":"module","dependencies":all,"overrides":overrides}),
    )
}

/// One `package add` at a time changes a catalog. What a stopped one left
/// behind has no owner then.
fn exclusive(packages: &Path) -> Result<fs::File> {
    let path = packages.join(".lock");
    let lock = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => {
            eprintln!("another `ph-rs package add` runs here. Waiting until it ends");
            lock.lock()?;
        }
        Err(fs::TryLockError::Error(error)) => return Err(error.into()),
    }
    for entry in fs::read_dir(packages)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(STAGING) {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(lock)
}

/// The server can run as another user than the operator.
fn readable(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = fs::symlink_metadata(path)?.permissions();
        let folder = path.is_dir();
        let more = if folder { 0o755 } else { 0o644 };
        permissions.set_mode(permissions.mode() | more);
        fs::set_permissions(path, permissions)?;
        if folder {
            for entry in fs::read_dir(path)? {
                readable(&entry?.path())?;
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Write the whole file or nothing, and keep who can read it.
fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let folder = path.parent().context("missing folder")?;
    let mut file = tempfile::Builder::new();
    let before = match fs::metadata(path) {
        Ok(existing) => Some(existing),
        Err(e) if e.kind() == ErrorKind::NotFound => {
            // The server can run as another user.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.permissions(fs::Permissions::from_mode(0o644));
            }
            None
        }
        Err(e) => return Err(e.into()),
    };
    let mut file = file.tempfile_in(folder)?;
    file.write_all(bytes)?;
    file.write_all(b"\n")?;
    if let Some(before) = before {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, fchown};
            let now = file.as_file().metadata()?;
            if (now.uid(), now.gid()) != (before.uid(), before.gid()) {
                fchown(file.as_file(), Some(before.uid()), Some(before.gid()))
                    .with_context(|| format!("keep the owner of {}", path.display()))?;
            }
        }
        file.as_file().set_permissions(before.permissions())?;
    }
    file.as_file().sync_all()?;
    file.persist(path)?;
    Ok(())
}

type Object = indexmap::IndexMap<String, Box<RawValue>>;
type Entries = Vec<Box<RawValue>>;
fn raw(value: &impl Serialize) -> Result<Box<RawValue>> {
    Ok(serde_json::value::to_raw_value(value)?)
}

fn entries(node: &Object, key: &str) -> Result<Entries> {
    let list = node.get(key).map(|v| serde_json::from_str(v.get()));
    Ok(list.transpose()?.unwrap_or_default())
}

/// The approved packages in a settings file, or in the file of a project.
struct List {
    file: PathBuf,
    /// The file belongs to this command and can be absent.
    project: bool,
}
impl List {
    fn of(file: &Path, project: bool) -> Self {
        Self {
            file: file.to_owned(),
            project,
        }
    }
    /// The whole file, and the object in it with the two lists.
    fn read(&self) -> Result<(Object, Object)> {
        let name = self.file.display();
        let bytes = match fs::read(&self.file) {
            Ok(bytes) => bytes,
            Err(e) if self.project && e.kind() == ErrorKind::NotFound => b"{}".to_vec(),
            Err(e) => return Err(e).with_context(|| format!("read {name}")),
        };
        let whole: Object = serde_json::from_slice(&bytes)
            .with_context(|| format!("{name} must hold a JSON object"))?;
        if self.project {
            return Ok((Object::new(), whole));
        }
        // Do not add to a file that the server refuses.
        ph_switchboard::Config::load(&self.file)?;
        let node = match whole.get("node") {
            Some(node) => serde_json::from_str(node.get())?,
            None => Object::new(),
        };
        Ok((whole, node))
    }
    /// Approve the entry in place of an earlier one with its name. A package
    /// that the server loads at each start stays in that list.
    fn add(&self, name: &str, entry: &Approved, at_start: bool) -> Result<bool> {
        let (mut whole, mut node) = self.read()?;
        let (mut packages, mut catalog) = (entries(&node, "packages")?, entries(&node, "catalog")?);
        let (before, others) = (packages.len(), catalog.len());
        for list in [&mut packages, &mut catalog] {
            let mut kept = vec![];
            for entry in list.drain(..) {
                if !self.names(&entry, name)? {
                    kept.push(entry);
                }
            }
            *list = kept;
        }
        let at_start = at_start || packages.len() < before;
        let folder = self.file.parent().context("missing folder")?;
        let path = entry.manifest.strip_prefix(folder)?;
        let parts = path.components().map(|c| c.as_os_str().to_str());
        let path: Option<Vec<_>> = parts.collect();
        let path = path.context("expected a UTF-8 path")?.join("/");
        if at_start {
            packages.push(raw(&path)?);
        } else {
            catalog.push(raw(&Approved {
                manifest: path.into(),
                ..entry.clone()
            })?);
        }
        for (key, list, before) in [("packages", packages, before), ("catalog", catalog, others)] {
            if before > 0 || !list.is_empty() {
                node.insert(key.into(), raw(&list)?);
            }
        }
        let bytes = if self.project {
            serde_json::to_vec_pretty(&serde_json::to_value(&node)?)?
        } else {
            whole.insert("node".into(), pretty(&node, 1)?);
            pretty(&whole, 0)?.get().as_bytes().to_vec()
        };
        replace(&self.file, &bytes)?;
        Ok(at_start)
    }
    fn has(&self, name: &str) -> Result<bool> {
        let (_, node) = self.read()?;
        for entry in [entries(&node, "packages")?, entries(&node, "catalog")?].concat() {
            if self.names(&entry, name)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn names(&self, entry: &RawValue, name: &str) -> Result<bool> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Manifest {
            Path(PathBuf),
            Entry { manifest: PathBuf },
        }
        let (Manifest::Path(path) | Manifest::Entry { manifest: path }) =
            serde_json::from_str(entry.get())?;
        Ok(self.named(&path).as_deref() == Some(name))
    }
    /// The name of the package with this manifest. A manifest that is gone
    /// has none, and the server reports it.
    fn named(&self, manifest: &Path) -> Option<String> {
        let path = self.file.parent()?.join(manifest);
        let value: Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
        Some(value["name"].as_str()?.to_owned())
    }
}

/// An object with one line for each key. The values keep their own layout.
fn pretty(object: &Object, depth: usize) -> Result<Box<RawValue>> {
    if object.is_empty() {
        return raw(object);
    }
    let indent = "  ".repeat(depth + 1);
    let mut lines = vec![];
    for (key, value) in object {
        lines.push(format!("{indent}{}: {}", json!(key), value.get()));
    }
    let end = "  ".repeat(depth);
    let text = format!("{{\n{}\n{end}}}", lines.join(",\n"));
    match RawValue::from_string(text) {
        Ok(value) => Ok(value),
        Err(error) => bail!(error),
    }
}
