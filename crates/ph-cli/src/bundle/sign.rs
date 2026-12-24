//! Sign an installer with the certificate that the environment names. Without
//! one the build stays as it is. A certificate that does not work stops the
//! build before it compiles anything.
//!
//! macOS seals the contents of an app, so the programs inside it come first:
//! the native modules of packages, Node, the application, the disk image. The
//! application pins the digests of the packages and of Node, so these two get
//! their signatures before it is compiled.
use anyhow::{Context, Result, bail, ensure};
use base64::Engine;
use ph_packages::{
    NodeTree,
    archive::{Receipt, pack, unpack},
};
use serde_json::{Value, json};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Output},
};

const IDENTITY: &str = "APPLE_SIGNING_IDENTITY";
const CERTIFICATE: &str = "APPLE_CERTIFICATE";
const CERTIFICATE_PASSWORD: &str = "APPLE_CERTIFICATE_PASSWORD";
const ACCOUNT: [&str; 3] = ["APPLE_ID", "APPLE_PASSWORD", "APPLE_TEAM_ID"];
const KEY: [&str; 3] = ["APPLE_API_KEY", "APPLE_API_ISSUER", "APPLE_API_KEY_PATH"];
const WINDOWS: &str = "PH_WINDOWS_SIGN_COMMAND";
/// A signature without a certificate. It works on this computer only.
const AD_HOC: &str = "-";

type Variable<'a> = &'a dyn Fn(&str) -> Option<String>;

/// All variables of one group, or none of them.
fn group<const N: usize>(names: [&str; N], var: Variable) -> Result<Option<[String; N]>> {
    let values = names.map(var);
    if values.iter().all(Option::is_none) {
        return Ok(None);
    }
    let missing: Vec<_> = names
        .iter()
        .zip(&values)
        .filter_map(|(name, value)| value.is_none().then_some(*name))
        .collect();
    ensure!(
        missing.is_empty(),
        "signing also needs {}",
        missing.join(", ")
    );
    Ok(Some(values.map(Option::unwrap_or_default)))
}

/// What Apple's notary service asks for.
#[derive(Debug, PartialEq)]
enum Notary {
    Account([String; 3]),
    Key([String; 3]),
}
impl Notary {
    fn variables(&self) -> impl Iterator<Item = (&str, &str)> {
        let (names, values) = match self {
            Self::Account(values) => (ACCOUNT, values),
            Self::Key(values) => (KEY, values),
        };
        names.into_iter().zip(values.iter().map(String::as_str))
    }
    fn arguments(&self) -> [&str; 6] {
        match self {
            Self::Account([id, password, team]) => {
                ["--apple-id", id, "--password", password, "--team-id", team]
            }
            Self::Key([id, issuer, path]) => ["--key-id", id, "--issuer", issuer, "--key", path],
        }
    }
}

#[derive(Debug, PartialEq)]
enum Settings {
    Apple {
        identity: Option<String>,
        certificate: Option<[String; 2]>,
        notary: Option<Notary>,
    },
    Windows(String),
}
impl Settings {
    fn read(os: &str, var: Variable) -> Result<Option<Self>> {
        // A CI system passes a missing secret on as an empty text. Without this
        // check, such a release would have no signature.
        let names: &[&str] = match os {
            "windows" => &[WINDOWS],
            "macos" => &[IDENTITY, CERTIFICATE, CERTIFICATE_PASSWORD],
            _ => return Ok(None),
        };
        let notary = if os == "macos" {
            [ACCOUNT, KEY].concat()
        } else {
            vec![]
        };
        for name in names.iter().copied().chain(notary) {
            ensure!(
                var(name).is_none_or(|value| !value.trim().is_empty()),
                "{name} is empty. Set it, or remove the variable"
            );
        }
        if os == "windows" {
            let Some(command) = var(WINDOWS) else {
                return Ok(None);
            };
            ensure!(
                command.split_whitespace().skip(1).any(|part| part == "%1"),
                "{WINDOWS} needs a program and %1 in the place of the file"
            );
            return Ok(Some(Self::Windows(command)));
        }
        let identity = var(IDENTITY);
        let certificate = group([CERTIFICATE, CERTIFICATE_PASSWORD], var)?;
        let notary = match (group(ACCOUNT, var)?, group(KEY, var)?) {
            (None, None) => None,
            (Some(values), None) => Some(Notary::Account(values)),
            (None, Some(values)) => Some(Notary::Key(values)),
            _ => bail!("choose either APPLE_ID or APPLE_API_KEY for the notary service"),
        };
        if identity.is_none() && certificate.is_none() {
            ensure!(
                notary.is_none(),
                "the notary service accepts only a signed app. Set {IDENTITY} or {CERTIFICATE}"
            );
            return Ok(None);
        }
        ensure!(
            identity.as_deref() != Some(AD_HOC) || (certificate.is_none() && notary.is_none()),
            "{IDENTITY}={AD_HOC} signs without a certificate. Remove it or the other variables"
        );
        Ok(Some(Self::Apple {
            identity,
            certificate,
            notary,
        }))
    }
}

fn run(command: &mut Command, action: &str) -> Result<Output> {
    let output = command.output().with_context(|| action.to_owned())?;
    // Never print the command. Its arguments can contain a password.
    ensure!(
        output.status.success(),
        "{action}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr).trim_end()
    );
    Ok(output)
}

/// A keychain with one imported certificate. The list of keychains that
/// `codesign` searches is a preference below HOME. A HOME of its own keeps the
/// keychains and preferences of the user unchanged.
struct Keychain {
    home: tempfile::TempDir,
    file: PathBuf,
}
impl Keychain {
    fn import([certificate, password]: &[String; 2]) -> Result<Self> {
        let data: String = certificate.split_whitespace().collect();
        let data = base64::engine::general_purpose::STANDARD
            .decode(data)
            .with_context(|| format!("{CERTIFICATE} must be a .p12 file in Base64"))?;
        let home = tempfile::Builder::new().prefix("ph-sign-").tempdir()?;
        remove_when_stopped(home.path().to_owned())?;
        for name in ["Library/Preferences", "Library/Keychains"] {
            fs::create_dir_all(home.path().join(name))?;
        }
        let file = dunce::canonicalize(home.path())?.join("signing.keychain-db");
        let source = home.path().join("certificate.p12");
        fs::write(&source, data)?;
        let this = Self { home, file };
        let lock = &uuid::Uuid::new_v4().to_string();
        let action = "create a temporary keychain";
        let file = this.file.as_os_str();
        for args in [
            &["create-keychain", "-p", lock][..],
            &["unlock-keychain", "-p", lock],
            &["set-keychain-settings"],
        ] {
            run(this.security().args(args).arg(file), action)?;
        }
        run(
            this.security()
                .args(["list-keychains", "-d", "user", "-s"])
                .arg(file),
            action,
        )?;
        run(
            this.security()
                .arg("import")
                .arg(&source)
                .arg("-k")
                .arg(file)
                .args(["-f", "pkcs12", "-P", password])
                .args(["-T", "/usr/bin/codesign"]),
            &format!("import {CERTIFICATE} with {CERTIFICATE_PASSWORD}"),
        )?;
        fs::remove_file(source)?;
        let tools = "apple-tool:,apple:,codesign:";
        run(
            this.security()
                .args(["set-key-partition-list", "-S", tools, "-s", "-k", lock])
                .arg(file),
            action,
        )?;
        Ok(this)
    }
    fn security(&self) -> Command {
        let mut command = Command::new("/usr/bin/security");
        command.env("HOME", self.home.path());
        command
    }
    /// The name of the only signing certificate in this keychain.
    fn identity(&self) -> Result<String> {
        let output = run(
            self.security()
                .args(["find-identity", "-p", "codesigning"])
                .arg(&self.file),
            "read the imported certificate",
        )?;
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        let names: std::collections::BTreeSet<_> = text
            .lines()
            .filter_map(|line| line.split_once('"')?.1.split_once('"'))
            .map(|(name, _)| name)
            .collect();
        match names.into_iter().collect::<Vec<_>>()[..] {
            [name] => Ok(name.to_owned()),
            [] => bail!("{CERTIFICATE} has no certificate with a private key for signing code"),
            _ => bail!("{CERTIFICATE} has several certificates. Select one with {IDENTITY}"),
        }
    }
}

/// An interrupted build does not clean up, and the folder has a private key.
fn remove_when_stopped(folder: PathBuf) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    std::thread::spawn(move || {
        if runtime.block_on(ph_switchboard::shutdown_signal()).is_ok() {
            let _ = fs::remove_dir_all(folder);
            std::process::exit(130);
        }
    });
    Ok(())
}

/// The certificate and its team, as `codesign -dvv` shows them. Without a
/// certificate there is only a mark.
fn author(shown: &str) -> Option<[&str; 2]> {
    let line = |name| shown.lines().find_map(|line| line.strip_prefix(name));
    let team = line("TeamIdentifier=").unwrap_or("not set");
    let name = line("Authority=").or_else(|| line("Signature=").filter(|mark| *mark == "adhoc"));
    Some([name?, team])
}

struct Apple {
    identity: String,
    /// What a program with this signature shows.
    author: [String; 2],
    keychain: Option<Keychain>,
    notary: Option<Notary>,
    /// Finds the tools of Xcode.
    xcrun: PathBuf,
}

enum Kind {
    Apple(Box<Apple>),
    Windows(String),
}

pub(crate) struct Signer {
    kind: Kind,
    /// A rehearsal. It needs no time stamp and no notary, so no network.
    debug: bool,
}

/// Whether the system runs or loads this file as native code.
fn is_program(path: &Path) -> Result<bool> {
    let mut start = Vec::new();
    fs::File::open(path)?.take(8).read_to_end(&mut start)?;
    Ok(match start.get(..4) {
        Some([0xcf | 0xce, 0xfa, 0xed, 0xfe]) => true,
        // A Java class starts like a universal binary, but with a version
        // instead of a small number of architectures.
        Some([0xca, 0xfe, 0xba, 0xbe]) => start[4..].starts_with(&[0, 0, 0]) && start[7] < 40,
        _ => cfg!(windows) && start.starts_with(&[0x4d, 0x5a]),
    })
}
fn programs(directory: &Path, found: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            programs(&entry.path(), found)?;
        } else if kind.is_file() && is_program(&entry.path())? {
            found.push(entry.path());
        }
    }
    Ok(())
}

/// Whether a Windows program has a table with signatures. This does not say
/// that the system trusts them.
fn has_signature(program: &[u8]) -> Option<bool> {
    let number = |at: usize| {
        let bytes = program.get(at..at + 4)?;
        Some(u32::from_le_bytes(bytes.try_into().ok()?))
    };
    let header = number(0x3c)? as usize;
    if program.get(header..header + 4)? != b"PE\0\0" {
        return None;
    }
    let optional = header + 24;
    let tables = match program.get(optional..optional + 2)? {
        [0x0b, 0x01] => optional + 96,
        [0x0b, 0x02] => optional + 112,
        _ => return None,
    };
    Some(number(tables + 4 * 8 + 4)? > 0)
}

fn property_list(entitlements: &[&str]) -> String {
    let entries: String = entitlements
        .iter()
        .map(|name| format!("<key>com.apple.security.cs.{name}</key><true/>"))
        .collect();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>{entries}</dict></plist>
"#
    )
}

impl Apple {
    fn codesign(&self) -> Command {
        let mut command = Command::new("/usr/bin/codesign");
        if let Some(keychain) = &self.keychain {
            command.env("HOME", keychain.home.path());
        }
        command
    }
    fn sign(&self, path: &Path, stamp: bool, options: &[&str]) -> Result<()> {
        let mut command = self.codesign();
        command.args(["--force", "--sign", &self.identity]);
        if let Some(keychain) = &self.keychain {
            command.arg("--keychain").arg(&keychain.file);
        }
        command.args(options);
        command.arg(if stamp {
            "--timestamp"
        } else {
            "--timestamp=none"
        });
        let name = path.file_name().unwrap_or_default().display();
        let action = format!("sign {name} with the certificate {:?}", self.identity);
        run(command.arg(path), &action)?;
        Ok(())
    }
    /// What Node needs beyond the hardened runtime. V8 compiles JavaScript to
    /// native code. Node loads the native modules of packages, which have the
    /// team of this certificate. Without a team they cannot match.
    fn entitlements(&self) -> &[&'static str] {
        const NAMES: [&str; 2] = ["allow-jit", "disable-library-validation"];
        // Only a certificate from Apple names a team.
        if self.author[1] == "not set" {
            &NAMES
        } else {
            &NAMES[..1]
        }
    }
    /// Every program in the app must have the selected signature.
    fn check(&self, app: &Path) -> Result<()> {
        let mut found = vec![app.to_owned()];
        programs(app, &mut found)?;
        ensure!(found.len() > 1, "the app has no program");
        for path in &found {
            let name = path.file_name().unwrap_or_default().display();
            let action = format!("check the signature of {name}");
            run(
                self.codesign()
                    .args(["--verify", "--deep", "--strict"])
                    .arg(path),
                &action,
            )?;
            let output = run(self.codesign().arg("-dvv").arg(path), &action)?;
            let text = String::from_utf8_lossy(&output.stderr).into_owned();
            let hardened = text
                .lines()
                .any(|line| line.contains("flags=") && line.contains("runtime"));
            ensure!(
                hardened && author(&text).is_some_and(|author| author == self.author),
                "{name} does not have the signature of {:?}",
                self.identity
            );
        }
        Ok(())
    }
    /// Apple examines the file, and the ticket then becomes a part of it.
    fn notarize(&self, notary: &Notary, path: &Path) -> Result<()> {
        let xcrun = || Command::new(&self.xcrun);
        let work = tempfile::tempdir()?;
        let mut upload = path.to_owned();
        if path.is_dir() {
            upload = work.path().join("app.zip");
            run(
                Command::new("/usr/bin/ditto")
                    .args(["-c", "-k", "--keepParent", "--sequesterRsrc"])
                    .args([path, &upload]),
                "pack the app for the notary service",
            )?;
        }
        eprintln!("The notary service examines the app. This can take some minutes.");
        let output = xcrun()
            .args(["notarytool", "submit"])
            .arg(&upload)
            .args(["--wait", "--output-format", "json"])
            .args(notary.arguments())
            .output()
            .context("install the command line tools of Xcode")?;
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap_or_default();
        if !output.status.success() || answer["status"] != "Accepted" {
            let mut reason = String::from_utf8_lossy(&output.stderr).into_owned();
            if let Some(id) = answer["id"].as_str()
                && let Ok(log) = xcrun()
                    .args(["notarytool", "log", id])
                    .args(notary.arguments())
                    .output()
            {
                reason += &String::from_utf8_lossy(&log.stdout);
            }
            let status = answer["status"].as_str().unwrap_or("no answer");
            bail!("the notary service refused the app: {status}. {reason}");
        }
        run(
            xcrun().args(["stapler", "staple"]).arg(path),
            "add the ticket of the notary service",
        )?;
        Ok(())
    }
}

impl Signer {
    pub(crate) fn from_env(debug: bool) -> Result<Option<Self>> {
        let var = |name: &str| std::env::var(name).ok();
        Settings::read(std::env::consts::OS, &var)?
            .map(|settings| Self::open(settings, debug))
            .transpose()
    }
    fn open(settings: Settings, debug: bool) -> Result<Self> {
        let (identity, certificate, notary) = match settings {
            Settings::Windows(command) => {
                let kind = Kind::Windows(command);
                return Ok(Self { kind, debug });
            }
            Settings::Apple {
                identity,
                certificate,
                notary,
            } => (identity, certificate, notary),
        };
        let notary = match notary {
            // Another tool later reads this path from another folder.
            Some(Notary::Key([id, issuer, path])) => {
                let path = dunce::canonicalize(&path)
                    .with_context(|| format!("read APPLE_API_KEY_PATH {path}"))?;
                Some(Notary::Key([id, issuer, path.display().to_string()]))
            }
            other => other,
        };
        let keychain = certificate.as_ref().map(Keychain::import).transpose()?;
        let identity = match (&keychain, identity) {
            (_, Some(name)) => name,
            (Some(keychain), None) => keychain.identity()?,
            (None, None) => bail!("missing signing identity"),
        };
        let mut apple = Apple {
            identity,
            keychain,
            notary,
            author: Default::default(),
            xcrun: "xcrun".into(),
        };
        // Try the certificate now, and not after a long build.
        let work = tempfile::tempdir()?;
        let sample = work.path().join("sample");
        fs::write(&sample, "sample")?;
        apple.sign(&sample, false, &[])?;
        let output = run(
            apple.codesign().arg("-dvv").arg(&sample),
            "read the certificate",
        )?;
        let text = String::from_utf8_lossy(&output.stderr).into_owned();
        let author = author(&text).context("the certificate made no signature")?;
        apple.author = author.map(str::to_owned);
        if apple.identity != AD_HOC {
            if debug {
                eprintln!("warning: a debug build is not notarized");
            } else if apple.notary.is_none() {
                eprintln!(
                    "warning: without APPLE_API_KEY or APPLE_ID the app is signed, but not notarized. macOS refuses it on other computers"
                );
            }
        }
        let kind = Kind::Apple(Box::new(apple));
        Ok(Self { kind, debug })
    }
    fn notary<'a>(&self, apple: &'a Apple) -> Option<&'a Notary> {
        apple.notary.as_ref().filter(|_| !self.debug)
    }
    fn stamp(&self, apple: &Apple) -> bool {
        !self.debug && apple.identity != AD_HOC
    }
    /// Without the certificate itself, for the result of the build.
    pub(crate) fn describe(&self) -> Value {
        match &self.kind {
            Kind::Apple(apple) => {
                json!({"identity":apple.identity,"notarized":self.notary(apple).is_some()})
            }
            Kind::Windows(_) => json!({"command":true}),
        }
    }

    /// Sign a program that is not the application itself. Only Node runs
    /// code that it makes at run time.
    pub(crate) fn program(&self, path: &Path, node: bool) -> Result<()> {
        match &self.kind {
            Kind::Apple(apple) => {
                let options = ["--options", "runtime"];
                if !node {
                    return apple.sign(path, self.stamp(apple), &options);
                }
                let work = tempfile::tempdir()?;
                let file = work.path().join("entitlements.plist");
                fs::write(&file, property_list(apple.entitlements()))?;
                let file = file.to_str().context("expected a UTF-8 temporary folder")?;
                let options = [&options[..], &["--entitlements", file]].concat();
                apple.sign(path, self.stamp(apple), &options)
            }
            Kind::Windows(command) => {
                let mut parts = command.split_whitespace();
                let mut sign = Command::new(parts.next().unwrap_or_default());
                for part in parts {
                    if part == "%1" {
                        sign.arg(path);
                    } else {
                        sign.arg(part);
                    }
                }
                let name = path.file_name().unwrap_or_default().display();
                run(&mut sign, &format!("sign {name} with {WINDOWS}"))?;
                self.check(path)
            }
        }
    }

    /// Pack an approved package with signed native modules. They are a part
    /// of the digest of the package, so the application then pins a new one.
    pub(crate) fn pack(&self, manifest: &Path, archive: &Path, work: &Path) -> Result<Receipt> {
        let receipt = pack(manifest, archive)?;
        let stage = tempfile::tempdir_in(work)?;
        let copy = stage.path().join("package");
        unpack(archive, &copy, &receipt.sha256)?;
        let modules = copy.join("node_modules");
        let mut found = Vec::new();
        if modules.is_dir() {
            programs(&modules, &mut found)?;
        }
        if found.is_empty() {
            return Ok(receipt);
        }
        for path in &found {
            self.program(path, false)?;
        }
        let manifest = copy.join("powerhouse.json");
        let mut content: Value = serde_json::from_slice(&fs::read(&manifest)?)?;
        content["nodeTree"] = serde_json::to_value(NodeTree::capture(&copy)?)?;
        fs::write(&manifest, serde_json::to_vec_pretty(&content)?)?;
        fs::remove_file(archive)?;
        pack(&manifest, archive)
    }

    /// Sign a complete macOS app, after the programs inside it.
    pub(crate) fn app(&self, path: &Path) -> Result<()> {
        let Kind::Apple(apple) = &self.kind else {
            bail!("only macOS has apps to sign")
        };
        apple.sign(path, self.stamp(apple), &["--options", "runtime"])?;
        apple.check(path)?;
        if let Some(notary) = self.notary(apple) {
            apple.notarize(notary, path)?;
        }
        Ok(())
    }
    /// Sign the finished installer around a signed application.
    pub(crate) fn installer(&self, path: &Path) -> Result<()> {
        if let Kind::Apple(apple) = &self.kind {
            apple.sign(path, self.stamp(apple), &[])?;
            if let Some(notary) = self.notary(apple) {
                apple.notarize(notary, path)?;
            }
        }
        // The packager signs the installers of Windows itself.
        self.check(path)
    }
    /// Never publish an unsigned installer by mistake.
    pub(crate) fn check(&self, path: &Path) -> Result<()> {
        match &self.kind {
            Kind::Apple(apple) if path.is_dir() => {
                apple.check(path)?;
                if self.notary(apple).is_some() {
                    run(
                        Command::new(&apple.xcrun)
                            .args(["stapler", "validate"])
                            .arg(path),
                        "check the ticket of the notary service",
                    )?;
                }
            }
            Kind::Apple(apple) => {
                let action = "check the signature of the installer";
                run(
                    apple.codesign().args(["--verify", "--strict"]).arg(path),
                    action,
                )?;
            }
            Kind::Windows(_) => ensure!(
                has_signature(&fs::read(path)?) != Some(false),
                "{WINDOWS} reported no error, but {} has no signature",
                path.file_name().unwrap_or_default().display()
            ),
        }
        Ok(())
    }

    /// Let cargo-packager sign what it creates on Windows.
    pub(crate) fn configure(&self, config: &mut Value) {
        if let Kind::Windows(command) = &self.kind {
            config["windows"] = json!({"signCommand":command});
        }
    }
    /// Settings for the bundle section of tauri.conf.json. Tauri signs in the
    /// same order, with the same entitlements for all programs.
    pub(crate) fn tauri(&self, work: &Path) -> Result<Value> {
        Ok(match &self.kind {
            Kind::Apple(apple) => {
                let file = work.join("entitlements.plist");
                fs::write(&file, property_list(apple.entitlements()))?;
                json!({"macOS":{
                    "signingIdentity":apple.identity,"hardenedRuntime":true,"entitlements":file,
                }})
            }
            Kind::Windows(command) => json!({"windows":{"signCommand":command}}),
        })
    }
}

/// Give Tauri the certificate that this build has checked. It would otherwise
/// add a keychain to the list of the user.
pub(super) fn environment(signer: Option<&Signer>, command: &mut Command) -> Result<()> {
    let names = [IDENTITY, CERTIFICATE, CERTIFICATE_PASSWORD];
    for name in names.iter().chain(&ACCOUNT).chain(&KEY) {
        command.env_remove(name);
    }
    let Some((signer, Kind::Apple(apple))) = signer.map(|signer| (signer, &signer.kind)) else {
        return Ok(());
    };
    if let Some(notary) = signer.notary(apple) {
        command.envs(notary.variables());
    }
    if let Some(keychain) = &apple.keychain {
        // Cargo and rustup find their own files below HOME.
        let home = PathBuf::from(std::env::var_os("HOME").context("set HOME")?);
        for (name, folder) in [("CARGO_HOME", ".cargo"), ("RUSTUP_HOME", ".rustup")] {
            if std::env::var_os(name).is_none() {
                command.env(name, home.join(folder));
            }
        }
        command.env("HOME", keychain.home.path());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
