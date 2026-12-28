//! `ph-rs publish`, `ph-rs unpublish` and `ph-rs registry-login`. npm talks to
//! the registry. This code decides what it sends, and with which token.
use crate::{
    guest,
    identity::{self, DAY},
    npm::{Failure, Npm, Source},
    npmrc, registry,
};
use anyhow::{Context, Result, bail, ensure};
use clap::{Args, ValueEnum};
use ph_packages::{VerifiedPackage, sha256};
use ph_registry::{Release, Request};
use ph_runtime::{Config, now};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{IsTerminal, Write},
    path::{Path, PathBuf},
};
use zeroize::Zeroizing;

/// A publish ends long before this.
const MOMENT: u64 = 5 * 60;

/// Ask on the terminal, or read the answer of a script. None: no answer came.
pub fn ask(question: &str) -> Result<Option<String>> {
    eprint!("{question} ");
    std::io::stderr().flush()?;
    let mut line = String::new();
    if std::io::stdin().read_line(&mut line)? == 0 {
        eprintln!();
        return Ok(None);
    }
    Ok(Some(line))
}
/// The same for a question with yes or no.
pub fn confirm(question: &str) -> Result<Option<bool>> {
    let line = ask(question)?.map(|line| line.trim().to_ascii_lowercase());
    Ok(line.map(|line| matches!(line.as_str(), "y" | "yes")))
}

#[derive(Args)]
pub struct Target {
    /// Registry base URL, overriding powerhouse.config.json.
    #[arg(long, env = "PH_REGISTRY_URL")]
    registry: Option<String>,
    /// Name of an environment variable with a token for --registry only.
    #[arg(long, value_name = "NAME")]
    token_env: Option<String>,
}
impl Target {
    /// npm with the token of this command, of `ph-rs login`, or of the npm
    /// configuration, in this order.
    async fn open(&self, package: &str, folder: Option<&Path>, config: &Config) -> Result<Npm> {
        let project = guest::home(Path::new("."))?;
        let address = registry::address(&project, self.registry.as_deref())?;
        let here = dunce::canonicalize(".")?;
        let mut files: Vec<PathBuf> = vec![];
        for folder in [Some(&*project), Some(&*here), folder]
            .into_iter()
            .flatten()
        {
            let file = folder.join(".npmrc");
            if !files.contains(&file) {
                files.push(file);
            }
        }
        let mut npm = Npm::new(&address, files)?;
        if let Some(name) = &self.token_env {
            ensure!(
                self.registry.is_some(),
                "select --registry or PH_REGISTRY_URL explicitly for authenticated requests"
            );
            let token = std::env::var(name).context("missing registry token")?;
            npm.authenticate(Zeroizing::new(token), Source::Variable)?;
            return Ok(npm);
        }
        match renown(config, &address, MOMENT).await {
            Ok(Some((token, _))) => {
                npm.authenticate(token, Source::Account)?;
                return Ok(npm);
            }
            Ok(None) => {}
            Err(error) => eprintln!("The sign-in of `ph-rs login` is not used: {error:#}"),
        }
        if let Err(failure) = npm.run(package, &["whoami"]).await? {
            return Err(refused(&failure, &npm));
        }
        Ok(npm)
    }
}

/// A token of the signed-in account that only this registry accepts, and its
/// lifetime. None without a sign-in.
async fn renown(
    config: &Config,
    registry: &str,
    seconds: u64,
) -> Result<Option<(Zeroizing<String>, u64)>> {
    // The identity makes a new key when there is none.
    if config.memory || config.account_proof().await?.is_none() {
        return Ok(None);
    }
    let (_, account) = config.current_identity().await?;
    let left = account.expires_at.map(|end| end.saturating_sub(now()));
    let seconds = left.map_or(seconds, |left| seconds.min(left.max(0) as u64));
    ensure!(
        seconds > 0,
        "the sign-in has expired. Run `ph-rs login` again"
    );
    let token = Zeroizing::new(config.bearer(seconds, Some(registry)).await?);
    let token = token.strip_prefix("Bearer ").unwrap_or(&token);
    Ok(Some((Zeroizing::new(token.to_owned()), seconds)))
}

fn refused(failure: &Failure, npm: &Npm) -> anyhow::Error {
    let (registry, text) = (npm.registry(), &failure.text);
    if failure.code == "EOTP" {
        return anyhow::anyhow!(
            "the registry {registry} needs a one-time password. Set NPM_CONFIG_OTP to the code of your authenticator for this command. npm says: {text}"
        );
    }
    if !failure.needs_login() {
        return anyhow::anyhow!("npm failed ({}): {text}", failure.code);
    }
    let help = match npm.source() {
        Source::Settings => format!(
            "Run `ph-rs login` for a registry that knows Renown, or `npm login --registry {registry}`. A script can name a variable with a token in --token-env"
        ),
        Source::Account => "It got a token of the account of `ph-rs login`. If the registry does not know Renown, name a variable with one of its tokens in --token-env, or run `ph-rs logout` to use the npm configuration. If it does, the account may lack the right to do this".into(),
        Source::Variable => "It does not accept the token of the variable in --token-env. Without this option, the command uses `ph-rs login` or `npm login`".into(),
    };
    anyhow::anyhow!("not authenticated with the registry {registry}. {help}. npm says: {text}")
}

/// npm always adds these files of the top folder, and nothing pins them.
fn is_document(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    // The copy of an editor.
    if name.ends_with(['~', '$']) {
        return false;
    }
    let stem = name.split('.').next().unwrap_or_default();
    ["readme", "license", "licence", "copying"].contains(&stem)
}

/// A package that was checked, and what each of its files was then.
struct Checked {
    folder: PathBuf,
    name: String,
    version: semver::Version,
    package: VerifiedPackage,
    documents: BTreeMap<String, String>,
}
impl Checked {
    fn read(folder: &Path) -> Result<Self> {
        let manifest = folder.join("powerhouse.json");
        ensure!(
            manifest.is_file(),
            "{} is not a package of a Rust project. Run `ph-rs build` first, or name the folder of `ph-rs package export-npm`. The TypeScript CLI publishes a TypeScript package",
            folder.display()
        );
        let package = ph_packages::verify(&manifest).with_context(|| {
            format!(
                "{} is not the package of the last build. Build it again",
                folder.display()
            )
        })?;
        let meta = package
            .bytes("package.json")
            .context("the manifest does not pin package.json. Build the package again")?;
        let meta: Value = serde_json::from_slice(&meta)?;
        ensure!(
            meta["name"] == package.name && meta["private"] != true,
            "package.json is private or names another package than powerhouse.json"
        );
        let version = meta["version"].as_str().context("missing version")?;
        let version = semver::Version::parse(version)?;
        // npm would publish it under another version than the package has.
        ensure!(
            version.build.is_empty(),
            "npm drops the part of {version} after the plus sign. Remove it from the version and build the package again"
        );
        Ok(Self {
            folder: dunce::canonicalize(folder)?,
            name: package.name.clone(),
            version,
            documents: documents(folder)?,
            package,
        })
    }

    /// Pack once, and return the file name and the integrity of the tarball if
    /// it has exactly the files that were checked.
    async fn pack(&self, npm: &Npm) -> Result<(String, String)> {
        let folder = self.folder.to_str().context("expected a UTF-8 path")?;
        let args = ["pack", folder, "--pack-destination=."];
        if let Err(failure) = npm.run(&self.name, &args).await? {
            bail!("npm could not pack {folder}: {}", failure.text);
        }
        let mut found = vec![];
        for entry in fs::read_dir(npm.folder())? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if name.ends_with(".tgz") {
                found.push(name);
            }
        }
        let [name] = &found[..] else {
            bail!("npm packed {} packages instead of one", found.len());
        };
        let bytes = fs::read(npm.folder().join(name))?;
        let integrity = self.compare(&bytes, npm)?;
        Ok((name.clone(), integrity))
    }

    /// The tarball as a consumer gets it must be the checked package.
    fn compare(&self, tarball: &[u8], npm: &Npm) -> Result<String> {
        let version = self.version.to_string();
        let release = Release::local(npm.registry(), &self.name, &version, tarball)?;
        let folder = npm.folder().join("unpacked");
        release.unpack(tarball, &folder)?;
        // The temporary folder can be a link, and the check follows it.
        let folder = folder.canonicalize()?;
        let changed = "a file changed after the check, so nothing was published";
        let packed = ph_packages::verify(&folder.join("powerhouse.json")).context(changed)?;
        ensure!(packed.digest()? == self.package.digest()?, changed);
        let mut known: Vec<_> = packed.approved_paths();
        known.push(folder.join("powerhouse.json"));
        let mut others = vec![];
        files(&folder, &mut others)?;
        others.retain(|path| !known.contains(path));
        let documents = documents(&folder)?;
        let strange = others.iter().find(|path| {
            let name = path.strip_prefix(&folder).ok().and_then(Path::to_str);
            !name.is_some_and(|name| documents.contains_key(name))
        });
        if let Some(path) = strange {
            bail!(
                "npm packs {}, which the manifest does not pin",
                path.strip_prefix(&folder)?.display()
            );
        }
        ensure!(documents == self.documents, changed);
        fs::remove_dir_all(folder)?;
        Ok(release.integrity)
    }
}

/// The hashes of the documents of a package.
fn documents(folder: &Path) -> Result<BTreeMap<String, String>> {
    let mut found = BTreeMap::new();
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if is_document(&name) && entry.file_type()?.is_file() {
            found.insert(name, sha256(&fs::read(entry.path())?));
        }
    }
    Ok(found)
}
fn files(folder: &Path, found: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        match path.is_dir() {
            true => files(&path, found)?,
            false => found.push(path),
        }
    }
    Ok(())
}

/// The package that `ph-rs build` writes for the project of this folder, or
/// this folder if it is a package itself.
fn built() -> Result<PathBuf> {
    let here = Path::new(".");
    if here.join("powerhouse.json").is_file() {
        return Ok(here.to_owned());
    }
    Ok(guest::home(here)?.join("dist/package"))
}

#[derive(Clone, Copy, ValueEnum)]
enum Access {
    Public,
    Restricted,
}

#[derive(Args)]
pub struct Publish {
    /// The folder of the package. The default is dist/package of the project,
    /// where `ph-rs build` writes it.
    #[arg(value_name = "FOLDER")]
    folder: Option<PathBuf>,
    #[command(flatten)]
    target: Target,
    /// The dist tag that points to this version. A prerelease version needs one.
    #[arg(long)]
    tag: Option<String>,
    /// Who can read a scoped package, on a registry that knows the difference.
    #[arg(long)]
    access: Option<Access>,
    /// Check and pack the package, and ask npm what it would publish.
    #[arg(long)]
    dry_run: bool,
    /// Link the package to the build that publishes it, in a CI system that
    /// npm supports. The package must name its repository.
    #[arg(long)]
    provenance: bool,
}
impl Publish {
    pub async fn run(&self, config: &Config) -> Result<Value> {
        let folder = self.folder.clone().map_or_else(built, Ok)?;
        let checked = Checked::read(&folder)?;
        let npm = self
            .target
            .open(&checked.name, Some(&checked.folder), config);
        let npm = npm.await?;
        let tag = self.tag(&checked.version)?;
        let (tarball, integrity) = checked.pack(&npm).await?;
        let version = checked.version.to_string();
        eprintln!(
            "publish {} {version} to {} with the tag {tag} ({integrity})",
            checked.name,
            npm.registry()
        );
        let (tarball, tag_arg) = (format!("./{tarball}"), format!("--tag={tag}"));
        let mut args = vec!["publish", &tarball, "--json", &tag_arg];
        match self.access {
            Some(Access::Public) => args.push("--access=public"),
            Some(Access::Restricted) => args.push("--access=restricted"),
            None => {}
        }
        if self.dry_run {
            args.push("--dry-run");
        }
        if self.provenance {
            args.push("--provenance");
        }
        let answer = match npm.run(&checked.name, &args).await? {
            Ok(answer) => serde_json::from_str::<Value>(&answer).unwrap_or_default(),
            Err(failure) => return Err(refused(&failure, &npm)),
        };
        // npm names the bytes that it sent.
        let sent = answer["integrity"].as_str();
        let sent = sent.or_else(|| answer[&checked.name]["integrity"].as_str());
        ensure!(
            sent.is_none_or(|sent| sent == integrity),
            "npm published another tarball than the checked one: {sent:?} instead of {integrity}. Unpublish {} {version}",
            checked.name
        );
        Ok(json!({
            "name": checked.name,
            "version": version,
            "registry": npm.registry(),
            "tag": tag,
            "integrity": integrity,
            "digest": checked.package.digest()?,
            "published": !self.dry_run,
        }))
    }

    /// Nobody should get a prerelease as the latest version by accident.
    fn tag(&self, version: &semver::Version) -> Result<String> {
        if let Some(tag) = &self.tag {
            ensure!(
                tag.starts_with(|c: char| c.is_ascii_alphanumeric())
                    && semver::VersionReq::parse(tag).is_err()
                    && tag
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
                "{tag} is not a dist tag. Use a word such as dev"
            );
            return Ok(tag.clone());
        }
        let label = version.pre.split('.').next().unwrap_or_default();
        if label.is_empty() {
            return Ok("latest".into());
        }
        let word = label.starts_with(|c: char| c.is_ascii_alphabetic());
        let label = if word { label } else { "next" };
        let interactive = std::io::stdin().is_terminal() && std::env::var_os("CI").is_none();
        if interactive {
            let question =
                format!("{version} is a prerelease. Publish it with the tag {label}? [y/N]");
            if confirm(&question)? == Some(true) {
                return Ok(label.to_owned());
            }
        }
        bail!(
            "{version} is a prerelease and needs a dist tag. Add --tag, for example --tag {label}"
        )
    }
}

#[derive(Args)]
pub struct Unpublish {
    /// A version, or a name for all versions. The default is the version in
    /// dist/package of the project.
    #[arg(value_name = "NAME[@VERSION]")]
    package: Option<String>,
    #[command(flatten)]
    target: Target,
    /// Do not ask.
    #[arg(long, short)]
    yes: bool,
}
impl Unpublish {
    pub async fn run(&self, config: &Config) -> Result<Value> {
        let spec = self.package.clone().map_or_else(current, Ok)?;
        let request: Request = spec.parse()?;
        let all = spec == request.name;
        ensure!(
            all || semver::Version::parse(&request.selector).is_ok_and(|v| v.build.is_empty()),
            "name an exact version without build metadata, or only the name for all versions"
        );
        let npm = self.target.open(&request.name, None, config).await?;
        let registry = npm.registry();
        // npm says nothing for a version that does not exist, and also for a
        // package without the tag latest.
        let field = ["view", &spec, "name", "--json"];
        let found = match npm.run(&request.name, &field).await? {
            Ok(answer) => all || !answer.trim().is_empty(),
            Err(failure) if failure.code == "E404" => false,
            Err(failure) => return Err(refused(&failure, &npm)),
        };
        ensure!(found, "the registry {registry} has no {spec}");
        if !self.yes {
            let what = if all { "all versions of " } else { "" };
            let question = format!("Unpublish {what}{spec} from {registry}? [y/N]");
            match confirm(&question)? {
                Some(true) => {}
                Some(false) => {
                    return Ok(json!({"package":spec,"registry":registry,"unpublished":false}));
                }
                None => bail!("no answer. Add --yes to unpublish {spec} without a question"),
            }
        }
        // npm refuses to remove an old package without --force. That is a rule
        // of its public registry.
        let args = ["unpublish", &spec, "--force"];
        if let Err(failure) = npm.run(&request.name, &args).await? {
            return Err(refused(&failure, &npm));
        }
        Ok(json!({"package":spec,"registry":registry,"unpublished":true}))
    }
}
/// The name and version of the built package.
fn current() -> Result<String> {
    let folder = built()?;
    let meta = fs::read(folder.join("package.json")).with_context(|| {
        format!(
            "name a package, such as @team/boards@1.2.0. {} has none",
            folder.display()
        )
    })?;
    let meta: Value = serde_json::from_slice(&meta)?;
    let text = |key: &str| meta[key].as_str().context("package.json is not valid");
    Ok(format!("{}@{}", text("name")?, text("version")?))
}

#[derive(Args)]
pub struct Login {
    /// Registry base URL, overriding powerhouse.config.json.
    #[arg(long, env = "PH_REGISTRY_URL")]
    registry: Option<String>,
    /// The lifetime of the token, such as 30d, 24h or 3600s. A plain number is
    /// seconds. The token ends with the sign-in, if that is earlier.
    #[arg(long, value_name = "TIME", value_parser = identity::lifetime, default_value = "30d")]
    expiry: u64,
}
impl Login {
    pub async fn run(&self, config: &Config) -> Result<Value> {
        let project = guest::home(Path::new("."))?;
        let address = registry::address(&project, self.registry.as_deref())?;
        ph_registry::Client::new(&address)?;
        let (token, seconds) = renown(config, &address, self.expiry).await?.with_context(|| {
            format!(
                "not signed in. Run `ph-rs login` first. For a registry without Renown, use `npm login --registry {address}`"
            )
        })?;
        let file = npmrc::user().context("no home folder for the npm configuration")?;
        npmrc::save(&file, &address.parse()?, &token)?;
        Ok(json!({
            "registry": address,
            "file": file,
            "expiresIn": identity::duration(seconds),
            "expiresInDays": seconds / DAY,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn publish(tag: Option<&str>, version: &str) -> Result<String> {
        let publish = Publish {
            folder: None,
            target: Target {
                registry: None,
                token_env: None,
            },
            tag: tag.map(str::to_owned),
            access: None,
            dry_run: false,
            provenance: false,
        };
        publish.tag(&version.parse()?)
    }

    #[test]
    fn a_dist_tag_is_a_word() -> Result<()> {
        assert_eq!(publish(None, "1.0.0")?, "latest");
        assert_eq!(publish(Some("dev"), "1.0.0-dev.1")?, "dev");
        for tag in ["", "1.0.0", "^1", "a b", "--force"] {
            assert!(publish(Some(tag), "1.0.0").is_err(), "{tag}");
        }
        Ok(())
    }
}
