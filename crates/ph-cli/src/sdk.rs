//! `ph-rs use` and `ph-rs use-local`: where a project gets the crates of this
//! SDK from. All of them come from one source, because they are one version.
use crate::{guest, notices::REPOSITORY};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    io::ErrorKind,
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
};
use toml_edit::{DocumentMut, Item, TableLike, value};

#[derive(clap::Args)]
pub struct Use {
    /// A tag, or at least 7 digits of a commit. A branch is no revision,
    /// because it moves.
    revision: String,
    /// Another Git repository with this SDK, such as a fork.
    #[arg(long, value_name = "URL", default_value = REPOSITORY)]
    repository: String,
    #[command(flatten)]
    options: Options,
}

#[derive(clap::Args)]
pub struct UseLocal {
    /// The checkout of the SDK.
    path: PathBuf,
    #[command(flatten)]
    options: Options,
}

#[derive(clap::Args)]
struct Options {
    /// The folder of the project.
    #[arg(long, default_value = ".")]
    project: PathBuf,
    /// Only change the manifests. Cargo then finds a wrong revision, and
    /// updates Cargo.lock, in the next build.
    #[arg(short, long)]
    skip_install: bool,
}

/// The folder with the crates of an SDK checkout.
pub fn crates(checkout: &Path) -> Result<PathBuf> {
    let folder = dunce::canonicalize(checkout.join("crates"));
    let folder = folder
        .ok()
        .filter(|f| f.join("ph-model/Cargo.toml").is_file());
    folder.with_context(|| {
        format!(
            "{} is not a checkout of the Powerhouse Rust SDK",
            checkout.display()
        )
    })
}

/// The repository and the revision that `cargo install --git` built this
/// program from. `build.rs` finds them. A build in a checkout has none.
const INSTALLED: Option<(&str, &str)> = match (
    option_env!("PH_SDK_REPOSITORY"),
    option_env!("PH_SDK_REVISION"),
) {
    (Some(repository), Some(revision)) => Some((repository, revision)),
    _ => None,
};

/// The checkout that built this program. Cargo keeps the one of
/// `cargo install --git` in its home, and can remove it after some months.
pub fn built() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The files of the SDK that a command needs, such as the browser worker.
pub fn root(chosen: Option<&Path>) -> Result<PathBuf> {
    if let Some(checkout) = chosen {
        crates(checkout)?;
        return Ok(dunce::canonicalize(checkout)?);
    }
    let checkout = built();
    if crates(&checkout).is_ok() {
        return Ok(dunce::canonicalize(checkout)?);
    }
    let Some((repository, revision)) = INSTALLED else {
        bail!(
            "the checkout that built this ph-rs is gone. Pass --sdk PATH to a checkout of the Powerhouse Rust SDK"
        );
    };
    bail!(
        "this command needs the files of the SDK. Run `git clone {repository} powerhouse-rs`, and in that folder `git checkout {revision}` and `npm ci --ignore-scripts`. Then pass --sdk powerhouse-rs"
    )
}

/// The same, for a command that also runs JavaScript of the SDK.
pub fn with_packages(chosen: Option<&Path>) -> Result<PathBuf> {
    let root = root(chosen)?;
    // Node looks in each parent folder too.
    let mut folders = root.ancestors();
    ensure!(
        folders.any(|folder| folder.join("node_modules/esbuild").is_dir()),
        "this command needs the npm packages of the SDK. Run `npm ci --ignore-scripts` in {}",
        root.display()
    );
    Ok(root)
}

/// A path for Cargo.toml, on every system.
pub fn spelling(path: &Path) -> Result<String> {
    let path = path.to_str().context("the path of the SDK is not UTF-8")?;
    Ok(path.replace('\\', "/"))
}

pub enum Source {
    Git {
        repository: String,
        /// `tag` or `rev`, as Cargo names it.
        kind: &'static str,
        revision: String,
    },
    /// The folder with the crates.
    Local(PathBuf),
}
impl Source {
    /// The SDK of a new project: the folder that the user chose, or else the
    /// source of this program.
    pub fn of_project(chosen: Option<&Path>) -> Result<Self> {
        match (chosen, INSTALLED) {
            (None, Some((repository, revision))) => Self::git(repository, revision),
            _ => Ok(Self::Local(root(chosen)?.join("crates"))),
        }
    }
    /// Write each dependency `path = "@SDK@/NAME"` of a template.
    pub fn fill(&self, template: &str) -> Result<String> {
        const MARK: &str = "path = \"@SDK@/";
        let mut parts = template.split(MARK);
        let mut text = parts.next().unwrap_or_default().to_owned();
        for part in parts {
            let (name, rest) = part.split_once('"').context("an open quote")?;
            let keys = self.keys(name)?.into_iter();
            let keys = keys.map(|(key, text)| format!("{key} = {}", value(text)));
            text += &keys.collect::<Vec<_>>().join(", ");
            text += rest;
        }
        Ok(text)
    }
    pub fn git(repository: &str, revision: &str) -> Result<Self> {
        let plain = |c: char| c.is_ascii_alphanumeric() || "._-+/".contains(c);
        ensure!(
            !revision.is_empty() && !revision.starts_with('-') && revision.chars().all(plain),
            "{revision:?} is not a tag or a commit"
        );
        let hex = revision.bytes().all(|b| b.is_ascii_hexdigit());
        let commit = hex && (7..=40).contains(&revision.len());
        Ok(Self::Git {
            repository: repository.into(),
            kind: if commit { "rev" } else { "tag" },
            revision: revision.into(),
        })
    }
    fn keys(&self, name: &str) -> Result<Vec<(&'static str, String)>> {
        Ok(match self {
            Self::Git {
                repository,
                kind,
                revision,
            } => vec![("git", repository.clone()), (kind, revision.clone())],
            Self::Local(crates) => {
                let folder = crates.join(name);
                ensure!(
                    folder.join("Cargo.toml").is_file(),
                    "the SDK in {} has no {name}",
                    crates.display()
                );
                vec![("path", spelling(&folder)?)]
            }
        })
    }
    pub fn report(&self) -> Value {
        match self {
            Self::Git {
                repository,
                kind,
                revision,
            } => json!({"git":repository,*kind:revision}),
            Self::Local(crates) => json!({"path":crates.parent()}),
        }
    }
}

impl Use {
    pub async fn run(&self) -> Result<Value> {
        let source = Source::git(&self.repository, &self.revision)?;
        interruptible().await?;
        select(&source, &self.options)
    }
}
impl UseLocal {
    pub async fn run(&self) -> Result<Value> {
        let source = Source::Local(crates(&self.path)?);
        interruptible().await?;
        select(&source, &self.options)
    }
}

/// Ctrl+C then ends Cargo, but not this process, which must put the files back.
async fn interruptible() -> Result<()> {
    let mut stop = std::pin::pin!(tokio::signal::ctrl_c());
    // The first poll installs the handler, and it stays.
    tokio::select! {
        biased;
        stopped = &mut stop => {
            stopped?;
            bail!("stopped")
        }
        () = std::future::ready(()) => Ok(()),
    }
}

/// A file that this command changes, and what it was before.
struct Change {
    path: PathBuf,
    before: Option<Vec<u8>>,
}
impl Change {
    fn read(path: PathBuf) -> Result<Self> {
        let before = match fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => {
                return Err(error).with_context(|| format!("read {}", path.display()));
            }
        };
        Ok(Self { path, before })
    }
    fn restore(&self) -> std::io::Result<()> {
        match &self.before {
            Some(bytes) => fs::write(&self.path, bytes),
            None if self.path.exists() => fs::remove_file(&self.path),
            None => Ok(()),
        }
    }
}

fn select(source: &Source, options: &Options) -> Result<Value> {
    let root = guest::root(&options.project)?.with_context(|| {
        format!(
            "{} is not in a Rust project. Go to the folder of a project, or use --project PATH",
            options.project.display()
        )
    })?;
    let mut manifests = Vec::new();
    find(&root, &mut manifests)?;
    manifests.sort();
    let mut parsed = Vec::new();
    let mut places = BTreeSet::new();
    for path in manifests {
        let manifest = fs::read_to_string(&path)?.parse::<DocumentMut>();
        let mut manifest = manifest.with_context(|| format!("read {}", path.display()))?;
        let folder = path.parent().context("no folder")?;
        for table in dependencies(&mut manifest) {
            places.extend(models(table, folder));
        }
        parsed.push((path, manifest));
    }
    let mut changed = Vec::new();
    let mut texts = Vec::new();
    for (path, mut manifest) in parsed {
        let file = path.strip_prefix(&root)?;
        let file = spelling(file)?;
        let folder = path.parent().context("no folder")?;
        let mut names = Vec::new();
        for table in dependencies(&mut manifest) {
            replace(table, source, folder, &places, &mut names)?;
        }
        if !names.is_empty() {
            texts.push((Change::read(path)?, manifest.to_string()));
            names.sort();
            names.dedup();
            let names = names.into_iter();
            changed.extend(names.map(|name| json!({"file":file,"name":name})));
        }
    }
    ensure!(
        !changed.is_empty(),
        "no Cargo.toml in {} takes ph-model from a folder or a Git repository",
        root.display()
    );
    let mut done = vec![Change::read(root.join("Cargo.lock"))?];
    let result = (|| {
        for (change, text) in texts {
            let path = change.path.clone();
            done.push(change);
            fs::write(path, text)?;
        }
        let sdk = match source {
            Source::Local(crates) => crates.parent().map(Path::to_owned),
            Source::Git { .. } => None,
        };
        let sdk = match options.skip_install {
            true => sdk,
            false => sdk.or(resolve(&root, &changed)?),
        };
        let Some(sdk) = sdk else { return Ok(None) };
        let toolchain = Change::read(root.join("rust-toolchain.toml"))?;
        done.push(toolchain);
        compiler(&root, &sdk)
    })();
    let compiler = match result {
        Ok(compiler) => compiler,
        Err(error) => {
            let failed = |change: &Change| {
                let error = change.restore().err()?;
                Some(format!("{}: {error}", change.path.display()))
            };
            let failed: Vec<_> = done.iter().filter_map(failed).collect();
            return Err(error.context(match failed.is_empty() {
                true => "the project did not change".into(),
                false => format!(
                    "these files did not get their old text: {}",
                    failed.join(", ")
                ),
            }));
        }
    };
    Ok(json!({
        "project": root,
        "sdk": source.report(),
        "dependencies": changed,
        "rust": compiler,
    }))
}

/// Every Cargo.toml of the project, without the ones of build output and of an
/// SDK checkout in the project.
fn find(folder: &Path, found: &mut Vec<PathBuf>) -> Result<()> {
    if folder.join("crates/ph-model/Cargo.toml").is_file() {
        return Ok(());
    }
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if entry.file_type()?.is_dir() {
            if !name.starts_with('.') && !["target", "node_modules", "dist"].contains(&&*name) {
                find(&entry.path(), found)?;
            }
        } else if name == "Cargo.toml" {
            found.push(entry.path());
        }
    }
    Ok(())
}

fn dependencies(manifest: &mut DocumentMut) -> Vec<&mut dyn TableLike> {
    const TABLES: [&str; 3] = ["dependencies", "dev-dependencies", "build-dependencies"];
    let mut found = Vec::new();
    for (key, item) in manifest.iter_mut() {
        let Some(table) = item.as_table_like_mut() else {
            continue;
        };
        match key.get() {
            key if TABLES.contains(&key) => found.push(table),
            "workspace" => {
                let shared = table.get_mut("dependencies");
                found.extend(shared.and_then(Item::as_table_like_mut));
            }
            "target" => {
                for (_, target) in table.iter_mut() {
                    let Some(target) = target.as_table_like_mut() else {
                        continue;
                    };
                    let parts = target.iter_mut().filter(|(k, _)| TABLES.contains(&k.get()));
                    found.extend(parts.filter_map(|(_, part)| part.as_table_like_mut()));
                }
            }
            _ => {}
        }
    }
    found
}

/// Where a dependency comes from: a repository, or the folder beside the crate.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    Git(String),
    Folder(PathBuf),
}
impl Place {
    fn of(entry: &dyn TableLike, folder: &Path) -> Option<Self> {
        let text = |key| entry.get(key).and_then(Item::as_str);
        if let Some(url) = text("git") {
            return Some(Self::Git(url.into()));
        }
        let path = plain(&folder.join(text("path")?));
        Some(Self::Folder(path.parent()?.into()))
    }
}
fn package(key: &str, entry: &dyn TableLike) -> String {
    let package = entry.get("package").and_then(Item::as_str);
    package.unwrap_or(key).into()
}

/// Where the project gets `ph-model` from. The other crates of the SDK come
/// from the same place. Another crate can have a name that starts with `ph-`.
fn models(table: &dyn TableLike, folder: &Path) -> Vec<Place> {
    let entries = table.iter().filter_map(|(key, item)| {
        let entry = item.as_table_like()?;
        (package(key, entry) == "ph-model").then(|| Place::of(entry, folder))?
    });
    entries.collect()
}

/// Change the crates of the SDK in one table.
fn replace(
    table: &mut dyn TableLike,
    source: &Source,
    folder: &Path,
    places: &BTreeSet<Place>,
    names: &mut Vec<String>,
) -> Result<()> {
    for (key, item) in table.iter_mut() {
        let Some(entry) = item.as_table_like_mut() else {
            continue;
        };
        let name = package(key.get(), entry);
        let known = Place::of(entry, folder).is_some_and(|place| places.contains(&place));
        if !name.starts_with("ph-") || !known {
            continue;
        }
        let old = ["path", "git", "rev", "tag", "branch", "version"];
        let rest = entry.iter().filter(|(key, _)| !old.contains(key));
        let rest: Vec<_> = rest.map(|(k, v)| (k.to_owned(), v.clone())).collect();
        entry.clear();
        for (key, text) in source.keys(&name)? {
            entry.insert(key, value(text));
        }
        for (key, item) in rest {
            entry.insert(&key, item);
        }
        if let Some(inline) = item.as_inline_table_mut() {
            inline.fmt();
        }
        names.push(name);
    }
    Ok(())
}

/// The path without `.` and `..`. The folder can be gone.
fn plain(path: &Path) -> PathBuf {
    let mut plain = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                plain.pop();
            }
            Component::CurDir => {}
            part => plain.push(part),
        }
    }
    plain
}

/// Let Cargo load the crates and update Cargo.lock. Returns the folder of the SDK.
fn resolve(root: &Path, changed: &[Value]) -> Result<Option<PathBuf>> {
    let mut command = Command::new("cargo");
    command
        .current_dir(root)
        .args(["metadata", "--format-version", "1"])
        .stderr(Stdio::inherit());
    let output = command.output().context("start cargo")?;
    if !output.status.success() {
        bail!("Cargo cannot use this SDK. Its message is above");
    }
    let info: Value = serde_json::from_slice(&output.stdout)?;
    let packages = info["packages"].as_array().into_iter().flatten();
    let mut packages = packages.filter(|p| changed.iter().any(|c| c["name"] == p["name"]));
    let manifest = packages.find_map(|package| package["manifest_path"].as_str());
    // crates/NAME/Cargo.toml
    let sdk = manifest.and_then(|path| Path::new(path).ancestors().nth(3));
    Ok(sdk.map(Path::to_owned))
}

/// Use the compiler that the SDK is tested with. A project without a pinned
/// one stays without it.
fn compiler(root: &Path, sdk: &Path) -> Result<Option<String>> {
    let read = |folder: &Path| -> Result<Option<DocumentMut>> {
        let path = folder.join("rust-toolchain.toml");
        if !path.is_file() {
            return Ok(None);
        }
        let parsed = fs::read_to_string(&path)?.parse();
        Ok(Some(
            parsed.with_context(|| format!("read {}", path.display()))?,
        ))
    };
    let (Some(mut own), Some(theirs)) = (read(root)?, read(sdk)?) else {
        return Ok(None);
    };
    let channel = |file: &DocumentMut| {
        let table = file.get("toolchain")?.as_table_like()?;
        table.get("channel")?.as_str().map(str::to_owned)
    };
    let (Some(old), Some(new)) = (channel(&own), channel(&theirs)) else {
        return Ok(None);
    };
    if old != new {
        own["toolchain"]["channel"] = value(&new);
        fs::write(root.join("rust-toolchain.toml"), own.to_string())?;
    }
    Ok(Some(new))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_is_a_rev_and_another_name_is_a_tag() {
        for (revision, expected) in [
            ("67f0514", "rev"),
            ("97648049ebe0fe8669586f8d2ed9576b7ebd8660", "rev"),
            ("v1.0.0", "tag"),
            ("abc", "tag"),
        ] {
            let Source::Git { kind, .. } = Source::git(REPOSITORY, revision).unwrap() else {
                panic!()
            };
            assert_eq!(kind, expected, "{revision}");
        }
        for wrong in ["", "--tag", "a b", "a\"b"] {
            assert!(Source::git(REPOSITORY, wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn only_the_crates_of_the_sdk_change() {
        let root = std::path::absolute("project").unwrap();
        let text = r#"[dependencies]
serde = "1" # Data
ph-model = { path = "../old/ph-model" }
sdk = { path = "../app/../old/ph-sdk", package = "ph-sdk", optional = true }
ph-own = { path = "crates/ph-own" }
ph-other = { git = "https://example.org/other" }

[dependencies.ph-api]
git = "https://example.org/sdk"
branch = "main"
features = ["a"]

[target.'cfg(unix)'.dev-dependencies]
ph-web = { path = "../old/ph-web" }

[workspace.dependencies]
ph-model = { git = "https://example.org/sdk", rev = "1234567" }
ph-store = { git = "https://example.org/sdk", rev = "1234567" }
"#;
        let mut manifest: DocumentMut = text.parse().unwrap();
        let source = Source::git("https://example.org/new", "v2").unwrap();
        let mut places = BTreeSet::new();
        for table in dependencies(&mut manifest) {
            places.extend(models(table, &root));
        }
        let mut names = Vec::new();
        for table in dependencies(&mut manifest) {
            replace(table, &source, &root, &places, &mut names).unwrap();
        }
        names.sort();
        names.dedup();
        assert_eq!(
            names,
            ["ph-api", "ph-model", "ph-sdk", "ph-store", "ph-web"]
        );
        let new = r#"git = "https://example.org/new", tag = "v2""#;
        let expected = text
            .replace(r#"path = "../old/ph-model""#, new)
            .replace(
                r#"path = "../app/../old/ph-sdk", package"#,
                &format!("{new}, package"),
            )
            .replace(r#"path = "../old/ph-web""#, new)
            .replace(r#"git = "https://example.org/sdk", rev = "1234567""#, new)
            .replace(
                "git = \"https://example.org/sdk\"\nbranch = \"main\"",
                &new.replace(", ", "\n"),
            );
        assert_eq!(manifest.to_string(), expected);
    }
}
