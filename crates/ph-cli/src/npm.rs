//! Run npm for one registry with the npm settings of the user. A token never
//! is an argument of the process or a part of its output: npm reads it from a
//! variable that the settings name.
use crate::npmrc;
use anyhow::{Context, Result, ensure};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
};
use tempfile::TempDir;
use tokio::process::Command;
use url::Url;
use zeroize::Zeroizing;

/// Holds the token, and with a number the value of another setting.
const TOKEN: &str = "PH_NPM_TOKEN";
/// npm would do the work of a command for other packages with these.
const WORKSPACES: [&str; 3] = ["workspace", "workspaces", "include-workspace-root"];

/// On Windows npm writes small files through a memory map, and Node flushes
/// each one to the disk before it writes the next. On a slow disk that takes
/// ten times as long. This variable replaces the flag for it, here with
/// O_TRUNC, which npm sets anyway. An npm that does not know the variable is
/// only slower.
pub const PLAIN_WRITES: Option<(&str, &str)> = if cfg!(windows) {
    Some(("__FAKE_FS_O_FILENAME__", "512"))
} else {
    None
};

/// npm with the settings of the user, for a project that has its own ones.
pub fn plain() -> Command {
    let mut npm = Command::new(if cfg!(windows) { "npm.cmd" } else { "npm" });
    npm.stdin(Stdio::null())
        .envs(PLAIN_WRITES)
        .kill_on_drop(true);
    npm
}

/// The folder of the npm cache of the user. Any npmrc can name it, also one for
/// all users, and a program with fewer variables does not find that file.
pub async fn cache(folder: &Path) -> Option<PathBuf> {
    let mut npm = Command::new(if cfg!(windows) { "npm.cmd" } else { "npm" });
    // npm refuses this command for a workspace, and the folder can be in one.
    npm.args(["config", "get", "cache", "--workspaces=false"])
        .current_dir(folder)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    for (name, _) in std::env::vars_os() {
        let key = name.to_string_lossy().to_ascii_lowercase();
        if key
            .strip_prefix("npm_config_")
            .is_some_and(selects_workspace)
        {
            npm.env_remove(name);
        }
    }
    let output = npm.output().await.ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    let path = PathBuf::from(text.trim());
    (output.status.success() && path.is_absolute()).then_some(path)
}

fn selects_workspace(key: &str) -> bool {
    let key = key.to_ascii_lowercase().replace('_', "-");
    WORKSPACES.contains(&key.as_str())
}

/// npm in this folder. It reads the settings of the user itself, and here the
/// ones of `files`, the last of which has the highest rank.
pub fn command(
    folder: &Path,
    files: &[PathBuf],
    more: &str,
    token: Option<(&Url, &str)>,
) -> Result<Command> {
    let mut npm = Command::new(if cfg!(windows) { "npm.cmd" } else { "npm" });
    npm.current_dir(folder)
        .stdin(Stdio::null())
        .envs(PLAIN_WRITES)
        .kill_on_drop(true);
    for (name, value) in std::env::vars_os() {
        let key = name.to_string_lossy().to_ascii_lowercase();
        let Some(key) = key.strip_prefix("npm_config_") else {
            continue;
        };
        if selects_workspace(key) {
            npm.env_remove(name);
        } else if ["userconfig", "globalconfig"].contains(&key) && !value.is_empty() {
            // npm runs in another folder than this command.
            npm.env(name, std::path::absolute(value)?);
        }
    }
    // Every value can be secret, so only variables have them.
    let mut settings = String::new();
    let mut index = 0;
    for file in files {
        for (key, value) in npmrc::entries(file)? {
            if !selects_workspace(&key) {
                settings += &format!("{key}=${{{TOKEN}_{index}}}\n");
                npm.env(format!("{TOKEN}_{index}"), value.as_str());
                index += 1;
            }
        }
    }
    settings += more;
    if let Some((registry, token)) = token {
        settings += &format!("{}:_authToken=${{{TOKEN}}}\n", npmrc::scope(registry));
        npm.env(TOKEN, token);
    }
    fs::write(folder.join(".npmrc"), settings)?;
    Ok(npm)
}

/// Whether a terminal shows the character as itself. Text of others must not
/// move the cursor, change its color or turn its direction.
pub fn visible(c: char) -> bool {
    let hidden = matches!(
        c,
        '\u{ad}' | '\u{61c}' | '\u{feff}' | '\u{200b}'..='\u{200f}'
    ) || matches!(c, '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}');
    !c.is_control() && !hidden
}

/// Why npm failed.
#[derive(Debug)]
pub struct Failure {
    /// The code of npm, such as E401.
    pub code: String,
    pub text: String,
}
impl Failure {
    pub fn read(output: &str, secret: Option<&str>) -> Self {
        let lines = output.lines().filter_map(|line| {
            let line = line.strip_prefix("npm ")?;
            line.strip_prefix("error ")
                .or_else(|| line.strip_prefix("ERR! "))
        });
        let mut code = String::new();
        let mut text = vec![];
        for line in lines {
            if let Some(word) = line.strip_prefix("code ") {
                code = word.trim().to_owned();
            } else if !line.contains("A complete log of this run") {
                text.push(line.trim_end());
            }
        }
        let mut text = text.join("\n");
        if text.is_empty() {
            text = output.trim().to_owned();
        }
        if let Some(secret) = secret.filter(|secret| !secret.is_empty()) {
            text = text.replace(secret, "***");
        }
        text.retain(|c| c == '\n' || visible(c));
        code.retain(visible);
        if code.is_empty() {
            code = "without a code".into();
        }
        Self { code, text }
    }
    /// Two packages want different versions of the same peer.
    pub fn peers_conflict(&self) -> bool {
        self.code == "ERESOLVE"
    }
    /// The registry does not know who asks.
    pub fn needs_login(&self) -> bool {
        matches!(self.code.as_str(), "ENEEDAUTH" | "E401")
            || self.text.contains("authentication required")
    }
}

/// Where the token of the registry comes from.
#[derive(Clone, Copy)]
pub enum Source {
    Variable,
    Account,
    /// The npm configuration, if it has one.
    Settings,
}

/// npm for one registry, in a folder of its own.
pub struct Npm {
    folder: TempDir,
    files: Vec<PathBuf>,
    /// As the user wrote it.
    registry: String,
    url: Url,
    token: Option<Zeroizing<String>>,
    source: Source,
}
impl Npm {
    pub fn new(registry: &str, files: Vec<PathBuf>) -> Result<Self> {
        // The same addresses as for a download: never a token without TLS.
        ph_registry::Client::new(registry)?;
        let folder = tempfile::Builder::new().prefix("ph-npm-").tempdir()?;
        // Without it npm looks for a project in the folders above.
        fs::write(folder.path().join("package.json"), "{\"private\":true}")?;
        Ok(Self {
            folder,
            files,
            registry: registry.to_owned(),
            url: Url::parse(registry)?,
            token: None,
            source: Source::Settings,
        })
    }
    pub fn folder(&self) -> &Path {
        self.folder.path()
    }
    pub fn registry(&self) -> &str {
        &self.registry
    }
    pub fn source(&self) -> Source {
        self.source
    }
    pub fn authenticate(&mut self, token: Zeroizing<String>, source: Source) -> Result<()> {
        ensure!(
            !token.is_empty() && !token.contains(char::is_whitespace),
            "the token of the registry is not valid"
        );
        self.token = Some(token);
        self.source = source;
        Ok(())
    }
    /// Run a command for this package, and return what it prints.
    pub async fn run(&self, package: &str, args: &[&str]) -> Result<Result<String, Failure>> {
        let token = self.token.as_ref().map(|t| (&self.url, t.as_str()));
        let mut npm = command(self.folder(), &self.files, "", token)?;
        npm.args(args);
        npm.arg(format!("--registry={}", self.registry));
        if let Some((scope, _)) = package.split_once('/') {
            // The settings of the user can name another one for the scope, and
            // that would win.
            npm.arg(format!("--{scope}:registry={}", self.registry));
        }
        npm.args([
            "--ignore-scripts",
            "--workspaces=false",
            "--loglevel=error",
            "--no-update-notifier",
            "--no-progress",
        ]);
        let output = npm.output().await.context("this command needs npm")?;
        let text = |bytes| String::from_utf8_lossy(bytes).into_owned();
        if output.status.success() {
            return Ok(Ok(text(&output.stdout)));
        }
        let secret = self.token.as_ref().map(|token| token.as_str());
        Ok(Err(Failure::read(&text(&output.stderr), secret)))
    }
}

#[test]
fn an_error_of_npm_has_no_token_and_no_path_of_a_log() {
    let output = "npm error code E401\nnpm error Unable\u{1b}[31m to\u{202e} use s3cret here\nnpm error A complete log of this run can be found in: /home\n";
    let failure = Failure::read(output, Some("s3cret"));
    assert!(failure.needs_login());
    assert_eq!(failure.text, "Unable[31m to use *** here");
}

#[tokio::test]
async fn the_cache_is_found_from_a_workspace() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let member = dir.path().join("member");
    fs::create_dir(&member)?;
    let root = r#"{"name":"root","workspaces":["member"]}"#;
    fs::write(dir.path().join("package.json"), root)?;
    fs::write(member.join("package.json"), r#"{"name":"member"}"#)?;
    let found = cache(&member).await;
    assert!(found.is_some());
    assert_eq!(found, cache(dir.path()).await);
    Ok(())
}
