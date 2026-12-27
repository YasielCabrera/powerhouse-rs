//! `ph-rs cloud init`. The folder `examples/cloud` is what it writes for a
//! person who answered nothing.
use super::*;

/// The versions that every project starts with.
const LOCK: &str = include_str!("../../../../examples/cloud/package-lock.json");
macro_rules! template {
    ($path:literal, $file:literal) => {
        (
            $path,
            include_str!(concat!("../../templates/cloud/", $file, ".in")),
        )
    };
}
/// The configuration comes first: a second run after an interruption then
/// asks nothing and writes the rest.
const FILES: &[(&str, &str)] = &[
    template!("wrangler.jsonc", "wrangler.jsonc"),
    template!("package.json", "package.json"),
    template!("src/worker.js", "worker.js"),
    template!("public/robots.txt", "robots.txt"),
    template!(".dev.vars.example", "dev.vars.example"),
    template!("README.md", "README.md"),
];
const DOCKERFILE: (&str, &str) = template!("companion/Dockerfile", "companion.Dockerfile");
/// What the files have more for the container, at these places.
const COMPANION: [(&str, &str); 6] = [
    (
        "@SETTING@",
        "\n      // Code of packages that needs Node runs in the container.\n      \"extensions\": { \"companion\": true },",
    ),
    (
        "@OBJECT@",
        ", { \"name\": \"COMPANION\", \"class_name\": \"Companion\" }",
    ),
    (
        "@MIGRATION@",
        ", { \"tag\": \"v2\", \"new_sqlite_classes\": [\"Companion\"] }",
    ),
    (
        "@CONTAINER@",
        r#"
  // Your account pays for the container while it runs. It starts for a call, and
  // sleeps some minutes after the last one.
  "containers": [
    {
      "class_name": "Companion",
      "image": "./companion/Dockerfile",
      "instance_type": "basic",
      "max_instances": 1
    }
  ],"#,
    ),
    ("@CLASS@", "Companion, "),
    (
        "@README@",
        "| `companion/Dockerfile` | The image for code of packages that needs Node. A new version of the server needs a new one |\n",
    ),
];
/// The names of files with secrets, which Git must never take.
const IGNORED: &str = include_str!("../../templates/cloud/gitignore.in");

#[derive(clap::Args)]
pub struct Init {
    /// The folder of the deployment. It can be a new one.
    #[arg(default_value = ".")]
    pub folder: PathBuf,
    /// The name of the server on the platform. The default is the name of the folder.
    #[arg(long)]
    name: Option<String>,
    /// The address for the clients: https://docs.example.org for a domain of
    /// your Cloudflare account, or https://NAME.TEAM.workers.dev.
    #[arg(long)]
    url: Option<String>,
    /// The account of the first administrator, as 0x with 40 digits. Repeat it
    /// for more.
    #[arg(long, value_name = "ADDRESS")]
    admin: Vec<String>,
    /// Take the server from this file instead of the npm registry.
    /// `npm run pack:worker` makes one in a checkout of this repository.
    #[arg(long, value_name = "FILE")]
    server: Option<PathBuf>,
    /// Also run code of packages that needs Node, in a container of this image.
    /// `docker build` with docker/companion.Dockerfile makes one in a checkout
    /// of this repository.
    #[arg(long, value_name = "IMAGE")]
    companion: Option<String>,
    #[command(flatten)]
    pub containers: containers::Options,
}

/// What the templates leave open.
struct Answers {
    name: String,
    address: String,
    admins: String,
    /// The version of the package, or `file:` with a file of the project.
    source: String,
    /// The project has a container for the companion.
    container: bool,
    /// The image for it.
    companion: Option<String>,
}
impl Init {
    pub fn run(&self) -> Result<Value> {
        if !self.containers.is_cloudflare()? {
            return containers::init(self);
        }
        let package = Package::read()?;
        fs::create_dir_all(&self.folder)?;
        let folder = dunce::canonicalize(&self.folder)?;
        let new = !folder.join(CONFIG).exists();
        let other = ["wrangler.json", "wrangler.toml", "package.json"];
        let other = other.iter().find(|name| folder.join(name).exists());
        if let Some(name) = other.filter(|_| new) {
            bail!(
                "{} already has a project with {name}. Name another folder",
                folder.display()
            );
        }
        let file = self.server.as_deref();
        let source = match file.map(|path| (path, path.file_name().and_then(|n| n.to_str()))) {
            Some((path, Some(name))) if path.is_file() && name.ends_with(".tgz") => {
                format!("file:{name}")
            }
            Some((path, _)) => bail!("{} is not a .tgz file", path.display()),
            None => Package::VERSION.to_owned(),
        };
        let manifests = ["package.json", "package-lock.json"];
        let whole = manifests.iter().all(|name| folder.join(name).exists());
        ensure!(
            whole || file.is_some() || package.published,
            "the package {} is not published yet. In a checkout of this repository, run `npm run build:worker` and `npm run pack:worker`, and name the file with --server",
            package.name
        );
        if let Some(image) = &self.companion {
            ensure!(
                !image.is_empty() && image.chars().all(|c| c.is_ascii_graphic()),
                "\"{image}\" is not the name of an image"
            );
        }
        let answers = if new {
            self.ask(&folder, source)?
        } else {
            let worker = Project::open(&folder)?.worker;
            // The person can have changed the file.
            let lacks = worker.lacks_companion();
            if self.companion.is_some() {
                ensure!(
                    lacks.is_empty(),
                    "`init` does not change {CONFIG}. To use a container for Node, first add there: {}. Also set \"extensions\": {{ \"companion\": true }} in PH_CONFIG, and export the class Companion in {ENTRY}",
                    lacks.join("; ")
                );
            }
            Answers {
                name: worker.name,
                address: String::new(),
                admins: String::new(),
                source,
                container: lacks.is_empty(),
                companion: self.companion.clone(),
            }
        };
        let (mut created, mut kept) = (vec![], vec![]);
        ignore_secrets(&folder)?;
        if let (Some(path), Some(name)) = (file, answers.source.strip_prefix("file:")) {
            let copy = folder.join(name);
            if !copy.exists() {
                // A part of a package must not stay under its name.
                backup::write(&copy, &fs::read(path)?)?;
                created.push(name.to_owned());
            }
        }
        for (path, text) in render(&package, &answers)? {
            let target = folder.join(path);
            if target.exists() {
                kept.push(path);
                continue;
            }
            fs::create_dir_all(target.parent().context("no parent folder")?)?;
            // A file is complete, or it is not there.
            backup::write(&target, text.as_bytes())?;
            created.push(path.to_owned());
        }
        if local_secrets(&folder)? {
            created.push(LOCAL_SECRETS.to_owned());
        }
        eprintln!(
            "A deployment needs the plan \"Workers Paid\" of Cloudflare, which costs money each month. `ph-rs cloud dev` needs no account."
        );
        Ok(json!({
            "project": folder,
            "worker": answers.name,
            "created": created,
            "kept": kept,
            "start": ["ph-rs cloud dev", "ph-rs cloud deploy"],
        }))
    }
    pub fn only_for_cloudflare(&self) -> Result<()> {
        ensure!(
            self.server.is_none() && self.companion.is_none(),
            "--server and --companion are only for Cloudflare. The other platforms run an image"
        );
        Ok(())
    }
    /// The name of the server, or of the folder.
    pub fn name(&self, folder: &Path, longest: usize, what: &str) -> Result<String> {
        let name = match &self.name {
            Some(name) => name.clone(),
            None => {
                let own = folder.file_name().and_then(|name| name.to_str());
                own.unwrap_or_default().to_ascii_lowercase()
            }
        };
        let known = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
        ensure!(
            (1..=longest).contains(&name.len())
                && name.bytes().all(known)
                && !name.starts_with('-')
                && !name.ends_with('-'),
            "\"{name}\" is not a name for {what}. Choose one with --name, of at most {longest} lowercase letters, digits and hyphens"
        );
        Ok(name)
    }
    /// The address for the clients.
    pub fn address(&self, example: &str) -> Result<String> {
        given(
            self.url.clone(),
            format!(
                "The address for the clients, such as https://docs.example.org for your own domain, or {example}:"
            ),
            "its address. Name it with --url",
        )
    }
    /// The accounts of the administrators. On a public address, nobody could
    /// claim the server safely.
    pub fn admins(&self) -> Result<Vec<String>> {
        let admins = (!self.admin.is_empty()).then(|| self.admin.join(","));
        let admins = given(
            admins,
            "The account of the first administrator, as 0x with 40 digits:".into(),
            "an administrator. Name the account with --admin",
        )?;
        let admins: Vec<_> = admins.split(',').map(|own| own.trim().to_owned()).collect();
        for admin in &admins {
            let digits = admin.strip_prefix("0x").unwrap_or_default();
            ensure!(
                digits.len() == 40 && digits.bytes().all(|b| b.is_ascii_hexdigit()),
                "{admin} is not the address of an account. It has 0x and 40 digits"
            );
        }
        Ok(admins)
    }
    fn ask(&self, folder: &Path, source: String) -> Result<Answers> {
        // The bucket has six letters more, and can have 63.
        let name = self.name(folder, 57, "a Worker")?;
        let address = self.address(&format!("https://{name}.TEAM.workers.dev"))?;
        let address = deploy::address(&address, &name)?.to_string();
        Ok(Answers {
            name,
            address: address.trim_end_matches('/').to_owned(),
            admins: self.admins()?.join(","),
            source,
            container: self.companion.is_some(),
            companion: self.companion.clone(),
        })
    }
}
/// The option, or the answer of a person.
fn given(value: Option<String>, question: String, option: &str) -> Result<String> {
    match value {
        Some(value) => Ok(value),
        None => crate::release::ask(&question)?
            .map(|line| line.trim().to_owned())
            .filter(|line| !line.is_empty())
            .with_context(|| format!("the server needs {option}")),
    }
}

/// The path and the text of each file without a secret.
fn render(package: &Package, answers: &Answers) -> Result<Vec<(&'static str, String)>> {
    let image = answers.companion.as_deref();
    let fill = |text: &str| {
        let mut text = text.to_owned();
        for (place, part) in COMPANION {
            text = text.replace(place, if answers.container { part } else { "" });
        }
        text.replace("@PACKAGE@", &package.name)
            .replace("@SOURCE@", &answers.source)
            .replace("@NAME@", &answers.name)
            .replace("@ADDRESS@", &answers.address)
            .replace("@ADMINS@", &answers.admins)
            .replace("@IMAGE@", image.unwrap_or_default())
    };
    let mut files: Vec<_> = FILES
        .iter()
        .chain(image.map(|_| &DOCKERFILE))
        .map(|(path, text)| (*path, fill(text)))
        .collect();
    let mut lock: Value = serde_json::from_str(LOCK)?;
    let packages = &mut lock["packages"];
    packages[""]["dependencies"][&package.name] = json!(answers.source);
    let entry = &mut packages[format!("node_modules/{}", package.name)];
    let own = answers.source.starts_with("file:");
    if own || entry["version"] != Package::VERSION {
        // The registry has another file.
        let entry = entry.as_object_mut().context("the lock file")?;
        entry.remove("integrity");
        entry.remove("resolved");
        entry.insert("version".into(), json!(Package::VERSION));
        if own {
            entry.insert("resolved".into(), json!(answers.source));
        }
    }
    let lock = serde_json::to_string_pretty(&lock)? + "\n";
    files.push(("package-lock.json", lock));
    Ok(files)
}

/// Make sure that Git takes no file with a secret, also in a folder that had
/// rules before.
pub fn ignore_secrets(folder: &Path) -> Result<()> {
    let path = folder.join(".gitignore");
    let old = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error).context("could not read .gitignore"),
    };
    let has = |line: &str| old.lines().any(|own| own.trim() == line);
    let missing: String = IGNORED
        .lines()
        .filter(|line| !has(line))
        .map(|line| format!("{line}\n"))
        .collect();
    if IGNORED
        .lines()
        .any(|line| !line.starts_with('#') && !has(line))
    {
        let gap = if old.is_empty() || old.ends_with('\n') {
            ""
        } else {
            "\n"
        };
        fs::write(path, format!("{old}{gap}{missing}"))?;
    }
    Ok(())
}
/// Make the file with the secrets of this computer, if it is not there. Only
/// this account can read it.
pub fn local_secrets(folder: &Path) -> Result<bool> {
    // Also for a file that was here before.
    ignore_secrets(folder)?;
    let path = folder.join(LOCAL_SECRETS);
    if path.exists() {
        return Ok(false);
    }
    let text = new_key("The secrets of `ph-rs cloud dev`. The deployed server has another key.");
    write_secrets(folder, LOCAL_SECRETS, &text)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A page can offer this folder with a button, and `init` makes the same
    /// files. Neither may change alone.
    #[test]
    fn the_template_is_what_init_writes() -> Result<()> {
        let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cloud");
        let answers = Answers {
            name: "switchboard".into(),
            address: String::new(),
            admins: String::new(),
            source: Package::VERSION.into(),
            container: false,
            companion: None,
        };
        let mut files = render(&Package::read()?, &answers)?;
        files.push((".gitignore", IGNORED.into()));
        for (path, text) in files {
            let path = folder.join(path);
            if std::env::var_os("PH_WRITE_TEMPLATE").is_some() {
                fs::create_dir_all(path.parent().context("folder")?)?;
                fs::write(&path, &text)?;
            }
            let current = fs::read_to_string(&path).unwrap_or_default();
            ensure!(
                current.replace("\r\n", "\n") == text.replace("\r\n", "\n"),
                "{} is not current. Run PH_WRITE_TEMPLATE=1 cargo test --locked -p ph-cli --bin ph-rs template",
                path.display()
            );
        }
        Ok(())
    }

    #[test]
    fn git_ignores_what_an_interrupted_command_leaves() -> Result<()> {
        let dir = tempfile::tempdir()?;
        for name in [LOCAL_SECRETS, SECRETS] {
            let file = temporary(dir.path(), name)?;
            let own = file.path().file_name().and_then(|own| own.to_str());
            assert!(own.is_some_and(|own| own.starts_with(name)), "{own:?}");
            assert!(IGNORED.lines().any(|line| line == format!("{name}*")));
        }
        Ok(())
    }

    #[test]
    fn rules_of_git_stay_and_get_what_is_missing() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(".gitignore");
        fs::write(&path, "/dist\nnode_modules/")?;
        ignore_secrets(dir.path())?;
        let text = fs::read_to_string(&path)?;
        assert!(
            text.starts_with("/dist\nnode_modules/\n.wrangler/\n"),
            "{text}"
        );
        assert!(text.contains("\n.dev.vars*\n.prod.vars*\n"), "{text}");
        ignore_secrets(dir.path())?;
        assert_eq!(fs::read_to_string(&path)?, text);
        Ok(())
    }
}
