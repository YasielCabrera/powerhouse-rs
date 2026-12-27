//! `ph-rs package add` and `ph-rs install`: from the name of a published
//! package to a manifest that the operator approved. A server never downloads code, so these commands
//! are the only way from a registry to a server. Nothing changes in the catalog
//! until the package is complete.
use crate::{assemble, npm, npmrc, packages::Archive, registry, release::confirm};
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
use url::Url;
use zeroize::Zeroizing;

const STAGING: &str = ".staging-";
const CACHE: &str = "npm-cache";

#[derive(Args)]
pub struct Source {
    /// Registry base URL, overriding powerhouse.config.json.
    #[arg(long, env = "PH_REGISTRY_URL")]
    pub registry: Option<String>,
    /// Name of an environment variable with a token for --registry only.
    /// Without it the token comes from the npm configuration.
    #[arg(long)]
    token_env: Option<String>,
    /// Additional public URL prefix approved for tarballs. Never receives the registry token.
    #[arg(long)]
    asset_base: Vec<String>,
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
impl Source {
    pub fn registry(&self, project: &Path) -> Result<String> {
        registry::address(project, self.registry.as_deref())
    }
}

#[derive(Args)]
pub struct Add {
    /// The npm name, with a version or a tag. The default is latest.
    #[arg(value_name = "NAME[@VERSION]")]
    package: String,
    #[command(flatten)]
    source: Source,
    /// Approve the package in this settings file of the server, instead of
    /// the project in the current folder.
    #[arg(long = "switchboard-config", value_name = "FILE")]
    settings: Option<PathBuf>,
    /// Load the package at each start of the server, without installPackage.
    /// A package with a workflow piece or a lifecycle plugin always needs this.
    #[arg(long)]
    at_start: bool,
}
impl Add {
    pub async fn run(&self) -> Result<Value> {
        let task = Task {
            source: &self.source,
            project: Path::new("."),
            settings: self.settings.as_deref(),
            at_start: self.at_start,
            ask: false,
            online: None,
        };
        task.run(&self.package).await
    }
}

/// Approve packages for the server of one folder.
pub struct Task<'a> {
    pub source: &'a Source,
    pub project: &'a Path,
    pub settings: Option<&'a Path>,
    pub at_start: bool,
    /// Show the package and wait for a yes before its code runs.
    pub ask: bool,
    /// The address of the server that gets the package instead of this folder.
    pub online: Option<&'a str>,
}
/// A registry with the token for it.
type Registry = (Client, Option<Zeroizing<String>>);
impl Task<'_> {
    pub async fn run(&self, package: &str) -> Result<Value> {
        let file = match self.settings {
            Some(path) => dunce::canonicalize(path)
                .with_context(|| format!("open the settings file {}", path.display()))?,
            None => std::path::absolute(project_catalog(self.project))?,
        };
        let list = List::of(&file, self.settings.is_none());
        // A file that this command cannot change must fail before the download.
        list.read()?;
        let other = self.other(&list)?;
        let packages = match self.settings {
            Some(_) => file.with_file_name(PACKAGES_FOLDER),
            None => file.parent().context("missing folder")?.to_owned(),
        };
        fs::create_dir_all(&packages)?;
        let _lock = exclusive(&packages)?;

        let (registry, release) = self.resolve(package).await?;
        if let Some(other) = other {
            ensure!(
                !other.has(&release.name)?,
                "{} is already approved in {}. The server reads both files, so add the package there or remove it from there",
                release.name,
                other.file.display()
            );
        }
        unchanged(&packages, &release)?;
        let stage = tempfile::Builder::new()
            .prefix(STAGING)
            .tempdir_in(&packages)?;
        let built = self.prepare(registry, &release, stage.path()).await?;
        let package = ph_packages::verify(&built.join("powerhouse.json"))?;
        self.approve(&list, &packages, &built, &package, &release)
    }
    /// Bundle a package for the server in `online`, which has no folders.
    pub async fn archive(&self, package: &str) -> Result<(Release, Archive)> {
        let (registry, release) = self.resolve(package).await?;
        let stage = tempfile::Builder::new().prefix(STAGING).tempdir()?;
        let folder = dunce::canonicalize(stage.path())?;
        let built = self.prepare(registry, &release, &folder).await?;
        let archive = Archive::pack(&built.join("powerhouse.json"))?;
        Ok((release, archive))
    }
    async fn resolve(&self, package: &str) -> Result<(Registry, Release)> {
        let address = self.source.registry(self.project)?;
        let registry = self.client(&address)?;
        let release = registry.0.resolve(package, Kind::Package).await?;
        eprintln!(
            "{} {} from {} ({})",
            release.name, release.version, release.registry, release.integrity
        );
        Ok((registry, release))
    }
    /// Download the release and build what the server runs. All files are in
    /// the folder `stage`.
    async fn prepare(
        &self,
        (client, token): Registry,
        release: &Release,
        stage: &Path,
    ) -> Result<PathBuf> {
        let fetched = stage.join("release");
        client.fetch(release, &fetched).await?;
        let built = match self.native(&fetched)? {
            true => {
                self.review(release, &fetched, None)?;
                fetched
            }
            false => {
                // The import runs inside this folder, so Node finds the modules.
                let conflicts = self.dependencies(&fetched, stage, release, token).await?;
                self.review(release, &fetched, Some(stage))?;
                let output = stage.join("package");
                self.build(&fetched, stage, &output, release, conflicts)
                    .await?;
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
        Ok(built)
    }

    /// The server of this folder reads a settings file and the project.
    fn other(&self, list: &List) -> Result<Option<List>> {
        if !list.project {
            let file = std::path::absolute(project_catalog(self.project))?;
            return Ok(Some(List::of(&file, true)));
        }
        List::settings()
    }
    fn client(&self, address: &str) -> Result<Registry> {
        let mut client = registry::client(address, &self.source.asset_base)?;
        let token = match &self.source.token_env {
            Some(name) => {
                ensure!(
                    self.source.registry.is_some(),
                    "select --registry or PH_REGISTRY_URL explicitly for authenticated requests"
                );
                let token = std::env::var(name).context("missing registry token")?;
                Some(Zeroizing::new(token))
            }
            None => npmrc::token(&npmrc::files(self.project), &Url::parse(address)?)?,
        };
        if let Some(token) = &token {
            client = client.bearer(token)?;
        }
        Ok((client, token))
    }

    /// Say what the package brings, and stop without a yes. Nothing of it has
    /// run yet. `modules` is the folder with its installed dependencies.
    fn review(&self, release: &Release, package: &Path, modules: Option<&Path>) -> Result<()> {
        if !self.ask {
            return Ok(());
        }
        eprintln!("\n{} brings this to the server:", release.name);
        for line in parts(package)? {
            eprintln!("  {line}");
        }
        match modules {
            None => eprintln!("  WebAssembly models without access to files or the network"),
            Some(modules) => {
                let lock: Value =
                    serde_json::from_slice(&fs::read(modules.join("package-lock.json"))?)?;
                let all = lock["packages"].as_object().map_or(0, Map::len);
                let rights = match self.online {
                    Some(_) => "in isolates of the server",
                    None => "with the rights of the server",
                };
                eprintln!(
                    "  JavaScript of the package and of {} other packages, {rights}. It also runs here now, to read its models",
                    all.saturating_sub(1)
                );
            }
        }
        let (name, version) = (&release.name, &release.version);
        let (question, done) = match self.online {
            Some(url) => (format!("Install {name} {version} in {url}?"), "installed"),
            None => (format!("Approve {name} {version}?"), "approved"),
        };
        match confirm(&format!("{question} [y/N]"))? {
            Some(true) => Ok(()),
            Some(false) => bail!("{name} is not {done}, and nothing changed"),
            None => bail!("no answer, so {name} is not {done}. A script can add --yes"),
        }
    }

    /// A Rust package brings its own manifest and needs no npm module.
    fn native(&self, folder: &Path) -> Result<bool> {
        let manifest = folder.join("powerhouse.json");
        if !manifest.is_file()
            || self.source.recipe.is_some()
            || !(self.source.piece.is_empty() && self.source.plugin.is_empty())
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
    /// locks the versions, and no lifecycle script of any package runs. The
    /// answer says if npm had to accept peers that do not match.
    async fn dependencies(
        &self,
        package: &Path,
        project: &Path,
        release: &Release,
        token: Option<Zeroizing<String>>,
    ) -> Result<bool> {
        let sdk = crate::sdk::root(self.source.sdk.as_deref())?;
        let read = |folder: &Path| -> Result<Value> {
            let bytes = fs::read(folder.join("package.json")).context("missing package.json")?;
            Ok(serde_json::from_slice(&bytes)?)
        };
        let manifest = needs(&read(package)?, &read(&sdk)?)?;
        fs::write(
            project.join("package.json"),
            serde_json::to_vec_pretty(&manifest)?,
        )?;
        // Packages of the same scope are usually in the same registry.
        let scope = release.name.split_once('/');
        let scope = scope.map(|(scope, _)| format!("{scope}:registry={}\n", release.registry));
        let secret = token.as_ref().map(|t| t.as_str());
        let token = secret.map(|t| (&release.registry, t));
        // The file of the project has a higher rank than the one of the user,
        // so npm must also read it here.
        let own = [self.project.join(".npmrc")];
        let scope = scope.unwrap_or_default();
        let install = async |lenient: bool| -> Result<Result<(), npm::Failure>> {
            let mut npm = npm::command(project, &own, &scope, token)?;
            npm
                // A dependency from Git can choose the program that fetches it.
                .env("npm_config_allow_git", "none")
                // The import can install the same files again from here.
                .env("npm_config_cache", project.join(CACHE))
                .args([
                    "install",
                    "--ignore-scripts",
                    // The import takes the folders as they are.
                    "--install-strategy=hoisted",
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
                .args(lenient.then_some("--force"))
                .stdout(Stdio::null());
            let output = npm.output().await.context("the command needs npm")?;
            let text = String::from_utf8_lossy(&output.stderr);
            Ok(match output.status.success() {
                true => Ok(()),
                false => Err(npm::Failure::read(&text, secret)),
            })
        };
        let failed = |failure: npm::Failure| {
            anyhow::anyhow!(
                "npm could not install the dependencies of {}: {} {}",
                release.name,
                failure.code,
                failure.text
            )
        };
        match install(false).await? {
            Ok(()) => Ok(false),
            // pnpm, which most TypeScript projects use, only warns about this.
            // In npm --force does the same. It still checks each integrity.
            Err(conflict) if conflict.peers_conflict() => {
                // The rest is advice for somebody who runs npm.
                let text = conflict.text.split("Fix the upstream").next();
                eprintln!(
                    "warning: dependencies of {} want different versions of the same package. npm installs them with --force. pnpm also only warns about this:\n{}",
                    release.name,
                    text.unwrap_or_default().trim_end()
                );
                install(true).await?.map_err(failed)?;
                Ok(true)
            }
            Err(failure) => Err(failed(failure)),
        }
    }

    async fn build(
        &self,
        package: &Path,
        project: &Path,
        output: &Path,
        release: &Release,
        peer_conflicts: bool,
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
            peer_conflicts,
            recipe: self.source.recipe.clone(),
            sdk: self.source.sdk.clone(),
            portable: self.online.is_some(),
            exports: [
                extra("piece", &self.source.piece),
                extra("plugin", &self.source.plugin),
            ]
            .concat(),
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
            ph_packages::archive::rename_folder(built, &place)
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
        for missing in package.missing() {
            eprintln!(
                "warning: {} is approved without its {}: {}",
                release.name, missing.part, missing.reason
            );
        }
        Ok(json!({
            "name": release.name,
            "version": release.version,
            "registry": release.registry,
            "integrity": release.integrity,
            "digest": digest,
            "manifest": entry.manifest,
            "models": package.models().map(|m| json!({"id":m.id,"version":m.version})).collect::<Vec<_>>(),
            "extensions": package.extensions.iter().map(|e| json!({"kind":e.kind,"export":e.export})).collect::<Vec<_>>(),
            "missing": package.missing(),
            "approvedIn": list.file,
            "atStart": at_start,
            "next": next,
        }))
    }
}

/// What the manifest for people says about the package. Its author wrote it,
/// so it can be incomplete, and it must not control the terminal.
fn parts(package: &Path) -> Result<Vec<String>> {
    let files = ["powerhouse.manifest.json", "dist/powerhouse.manifest.json"];
    let file = files.iter().find(|name| package.join(name).is_file());
    let manifest: Value = match file {
        None => Value::Null,
        Some(file) => serde_json::from_slice(&fs::read(package.join(file))?)
            .with_context(|| format!("{file} of the package is not valid"))?,
    };
    let clean = |text: &str| -> String {
        let text = text.chars().filter(|c| npm::visible(*c));
        text.take(200).collect()
    };
    let list = |title: &str, names: Vec<&str>| {
        let mut shown: Vec<_> = names.iter().take(50).map(|name| clean(name)).collect();
        if names.len() > shown.len() {
            shown.push(format!("and {} more", names.len() - shown.len()));
        }
        (!shown.is_empty()).then(|| format!("{title}: {}", shown.join(", ")))
    };
    let mut lines = vec![];
    if manifest.is_null() {
        lines.push("The package has no manifest that lists its parts".into());
    }
    if let Some(text) = manifest["description"].as_str() {
        lines.push(format!("Description: {}", clean(text)));
    }
    if let Some(name) = manifest["publisher"]["name"].as_str() {
        lines.push(format!("Publisher, as the package says: {}", clean(name)));
    }
    for (key, title) in [
        ("documentModels", "Document models"),
        ("editors", "Editors, which a server does not use"),
        ("subgraphs", "Subgraphs"),
        ("processors", "Processors"),
        ("pieces", "Workflow pieces"),
    ] {
        let entries = manifest[key].as_array().into_iter().flatten();
        let names = entries.filter_map(|e| e["id"].as_str().or(e["name"].as_str()));
        lines.extend(list(title, names.collect()));
    }
    // The manifest can leave out a part. The server finds parts by these.
    let meta: Value = serde_json::from_slice(&fs::read(package.join("package.json"))?)?;
    if let Some(exports) = meta["exports"].as_object() {
        let names = exports.keys().map(String::as_str).collect();
        lines.extend(list("Entry points", names));
    }
    Ok(lines)
}

/// The release that an approved manifest came from.
pub fn release(manifest: &Path) -> Result<Option<Release>> {
    let Some(folder) = manifest.parent() else {
        return Ok(None);
    };
    let mut name = folder.file_name().unwrap_or_default().to_owned();
    name.push(".lock.json");
    let file = folder.with_file_name(name);
    match file.is_file() {
        true => registry::read_lock(&file)
            .with_context(|| format!("read {}", file.display()))
            .map(Some),
        false => Ok(None),
    }
}

/// A version never changes after its publication. If the registry has other
/// bytes for one that was approved here, somebody replaced them.
fn unchanged(packages: &Path, release: &Release) -> Result<()> {
    let folder = packages.join(&release.name);
    if !folder.is_dir() {
        return Ok(());
    }
    let mut earlier = vec![];
    for entry in fs::read_dir(&folder)? {
        let path = entry?.path();
        if path.to_string_lossy().ends_with(".lock.json") {
            let lock = registry::read_lock(&path);
            let lock = lock.with_context(|| format!("read {}", path.display()))?;
            if lock.version == release.version {
                earlier.push(lock.integrity);
            }
        }
    }
    ensure!(
        earlier.is_empty() || earlier.contains(&release.integrity),
        "the registry has other files for {} {} than the ones that were approved here. A published version must not change, so ask its publisher. The integrity was {} and is now {}. To accept the new files, uninstall the package and delete {}",
        release.name,
        release.version,
        earlier.join(" or "),
        release.integrity,
        folder.display()
    );
    Ok(())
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

/// One command at a time changes a catalog. What a stopped one left
/// behind has no owner then.
pub fn exclusive(packages: &Path) -> Result<fs::File> {
    let path = packages.join(".lock");
    let lock = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => {
            eprintln!("another command changes the packages here. Waiting until it ends");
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
pub fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let folder = path.parent().context("missing folder")?;
    #[cfg_attr(not(unix), expect(unused_mut))]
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

pub type Object = indexmap::IndexMap<String, Box<RawValue>>;
pub type Entries = Vec<Box<RawValue>>;
pub fn raw(value: &impl Serialize) -> Result<Box<RawValue>> {
    Ok(serde_json::value::to_raw_value(value)?)
}

pub fn entries(node: &Object, key: &str) -> Result<Entries> {
    let list = node.get(key).map(|v| serde_json::from_str(v.get()));
    Ok(list.transpose()?.unwrap_or_default())
}

/// The approved packages in a settings file, or in the file of a project.
pub struct List {
    pub file: PathBuf,
    /// The file belongs to this command and can be absent.
    project: bool,
}
impl List {
    /// The settings file that the server of this folder also reads.
    pub fn settings() -> Result<Option<Self>> {
        let Some(file) = ph_switchboard::dotenv::variable("PH_SWITCHBOARD_CONFIG") else {
            return Ok(None);
        };
        let file =
            dunce::canonicalize(&file).with_context(|| format!("open the settings file {file}"))?;
        Ok(Some(Self::of(&file, false)))
    }
    pub fn of(file: &Path, project: bool) -> Self {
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
        let (whole, node) = self.read()?;
        let (mut packages, started) = self.others(&node, "packages", name)?;
        let (mut catalog, _) = self.others(&node, "catalog", name)?;
        let at_start = at_start || started;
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
        self.write(whole, node, packages, catalog)?;
        Ok(at_start)
    }
    /// Take back an approval. Returns the list that had it.
    pub fn remove(&self, name: &str) -> Result<Option<&'static str>> {
        let (whole, node) = self.read()?;
        let (packages, started) = self.others(&node, "packages", name)?;
        let (catalog, waiting) = self.others(&node, "catalog", name)?;
        if started || waiting {
            self.write(whole, node, packages, catalog)?;
        }
        let waiting = waiting.then_some("catalog");
        Ok(if started { Some("packages") } else { waiting })
    }
    /// The entries of a list without this package, and whether it was there.
    fn others(&self, node: &Object, key: &str, name: &str) -> Result<(Entries, bool)> {
        let mut kept = vec![];
        let mut found = false;
        for entry in entries(node, key)? {
            match self.names(&entry, name)? {
                true => found = true,
                false => kept.push(entry),
            }
        }
        Ok((kept, found))
    }
    fn write(
        &self,
        mut whole: Object,
        mut node: Object,
        packages: Entries,
        catalog: Entries,
    ) -> Result<()> {
        for (key, list) in [("packages", packages), ("catalog", catalog)] {
            if node.contains_key(key) || !list.is_empty() {
                node.insert(key.into(), raw(&list)?);
            }
        }
        let bytes = if self.project {
            serde_json::to_vec_pretty(&serde_json::to_value(&node)?)?
        } else {
            whole.insert("node".into(), pretty(&node, 1)?);
            pretty(&whole, 0)?.get().as_bytes().to_vec()
        };
        replace(&self.file, &bytes)
    }
    pub fn has(&self, name: &str) -> Result<bool> {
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
    /// The name of the package with this manifest. If the manifest is gone,
    /// its folder tells it, so that the entry can still be removed.
    fn named(&self, manifest: &Path) -> Option<String> {
        let folder = self.file.parent()?;
        if let Ok(bytes) = fs::read(folder.join(manifest)) {
            let value: Value = serde_json::from_slice(&bytes).ok()?;
            return Some(value["name"].as_str()?.to_owned());
        }
        let place = manifest.strip_prefix(PACKAGES_FOLDER).unwrap_or(manifest);
        let place = place.parent()?.parent()?.to_str()?;
        Some(place.replace('\\', "/"))
    }
}

/// An object with one line for each key. The values keep their own layout.
pub fn pretty(object: &Object, depth: usize) -> Result<Box<RawValue>> {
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
