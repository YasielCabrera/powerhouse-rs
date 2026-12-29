//! `ph-rs cloud` for the platforms that run the container image: Vercel, Cloud
//! Run and Fly.io. The project has the files of the platform and the settings
//! of the server, and the tool of the platform deploys it.
use super::*;
use ph_identity::AuthorizationPolicy;
use serde::Serialize;
use std::collections::BTreeSet;
use tokio::io::AsyncWriteExt;
use zeroize::Zeroizing;

/// What `ph-rs` has to know about a project, because it does not read the
/// files of the platforms.
pub const PROJECT: &str = "cloud.json";
const SETTINGS: &str = "server/switchboard.json";
const DATABASE: &str = "PH_REACTOR_DATABASE_URL";
const MASTER: &str = "PH_WORKFLOWS_SECRETS_MASTER_KEY";
const BUCKET_KEYS: [&str; 2] = [
    "PH_ATTACHMENT_S3_ACCESS_KEY_ID",
    "PH_ATTACHMENT_S3_SECRET_ACCESS_KEY",
];
/// The services of Cloud Run. The one for the background work prepares the store.
const SERVICES: [&str; 2] = ["background.yaml", "requests.yaml"];
/// Queries that run at the end of a connection can take this long.
const FINISH: u64 = 20;

/// Where a deployment runs.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum, Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    /// A Durable Object, with its own database.
    #[default]
    Cloudflare,
    /// Several copies of the container with one PostgreSQL database.
    Vercel,
    /// Several copies of the container with one PostgreSQL database.
    Cloudrun,
    /// One machine with SQLite on a volume.
    Fly,
}

macro_rules! template {
    ($path:literal, $file:literal) => {
        (
            $path,
            include_str!(concat!("../../templates/", $file, ".in")),
        )
    };
}
type Files = &'static [(&'static str, &'static str)];
impl Platform {
    fn name(self) -> &'static str {
        match self {
            Self::Cloudflare => "Cloudflare",
            Self::Vercel => "Vercel",
            Self::Cloudrun => "Cloud Run",
            Self::Fly => "Fly.io",
        }
    }
    fn files(self) -> Files {
        match self {
            Self::Cloudflare => &[],
            Self::Vercel => &[
                template!("vercel.json", "vercel/vercel.json"),
                template!("server/Dockerfile", "vercel/Dockerfile"),
                template!(".vercelignore", "vercel/vercelignore"),
                template!("README.md", "vercel/README.md"),
            ],
            Self::Cloudrun => &[
                template!("requests.yaml", "cloudrun/requests.yaml"),
                template!("background.yaml", "cloudrun/background.yaml"),
                template!("README.md", "cloudrun/README.md"),
            ],
            Self::Fly => &[
                template!("fly.toml", "fly/fly.toml"),
                template!("server/Dockerfile", "fly/Dockerfile"),
                template!(".dockerignore", "fly/dockerignore"),
                template!("README.md", "fly/README.md"),
            ],
        }
    }
    /// The tool, and how to sign in with it.
    fn tool(self) -> (&'static str, &'static str) {
        match self {
            Self::Cloudflare => ("wrangler", "wrangler login"),
            Self::Vercel => ("vercel", "vercel login"),
            Self::Cloudrun => ("gcloud", "gcloud auth login"),
            Self::Fly => ("fly", "fly auth login"),
        }
    }
    /// Whether several servers share the store.
    fn is_fleet(self) -> bool {
        matches!(self, Self::Vercel | Self::Cloudrun)
    }
    /// The longest time of a connection in seconds.
    fn longest(self) -> Option<u64> {
        match self {
            Self::Vercel => Some(800),
            Self::Cloudrun => Some(3600),
            _ => None,
        }
    }
    fn example(self, name: &str) -> String {
        match self {
            Self::Cloudflare | Self::Vercel => format!("https://{name}.vercel.app"),
            Self::Cloudrun => format!("https://{name}-<project number>.<region>.run.app"),
            Self::Fly => format!("https://{name}.fly.dev"),
        }
    }
    /// The longest name that every part of a deployment can have.
    fn longest_name(self) -> usize {
        match self {
            // A service account has at most 30 characters.
            Self::Cloudrun => 30,
            _ => 57,
        }
    }
}

/// The options of `init` for these platforms.
#[derive(clap::Args)]
pub struct Options {
    /// Where the server runs.
    #[arg(long, value_enum, default_value_t)]
    pub platform: Platform,
    /// The image of the server, in a registry that the platform can read.
    /// `docker build` with docker/Dockerfile makes one in a checkout of this
    /// repository. For Vercel, Cloud Run and Fly.io.
    #[arg(long)]
    image: Option<String>,
    /// The region of the platform, near the database: such as fra1 for Vercel,
    /// europe-west3 for Cloud Run or fra for Fly.io.
    #[arg(long)]
    region: Option<String>,
    /// The ID of the Google Cloud project. For Cloud Run.
    #[arg(long)]
    project: Option<String>,
    /// The team of Vercel or the organization of Fly.io that gets the project.
    /// The tool asks if there are several. Without a terminal it cannot.
    #[arg(long)]
    organization: Option<String>,
    /// The address of one more server with the same store, for TypeScript
    /// clients that send more than the platform accepts in one request. For
    /// Vercel and Cloud Run.
    #[arg(long, value_name = "URL")]
    sync_url: Option<String>,
    /// The S3 bucket for files, as the address of the service and the name of
    /// the bucket: https://s3.eu-central-1.amazonaws.com/team-files. For Vercel
    /// and Cloud Run.
    #[arg(long, value_name = "URL")]
    bucket: Option<String>,
    /// The region of the bucket. The default is the one in the address, or
    /// `auto`.
    #[arg(long, value_name = "REGION")]
    bucket_region: Option<String>,
}
impl Options {
    /// Refuse options that another platform has.
    fn check(&self) -> Result<()> {
        let fleet = self.platform.is_fleet();
        let container = self.platform != Platform::Cloudflare;
        for (given, right, name) in [
            (self.image.is_some(), container, "--image"),
            (self.region.is_some(), container, "--region"),
            (
                self.project.is_some(),
                self.platform == Platform::Cloudrun,
                "--project",
            ),
            (
                self.organization.is_some(),
                matches!(self.platform, Platform::Vercel | Platform::Fly),
                "--organization",
            ),
            (self.sync_url.is_some(), fleet, "--sync-url"),
            (self.bucket.is_some(), fleet, "--bucket"),
            (
                self.bucket_region.is_some(),
                fleet && self.bucket.is_some(),
                "--bucket-region",
            ),
        ] {
            ensure!(
                right || !given,
                "{name} does not fit to --platform {}{}",
                format!("{:?}", self.platform).to_lowercase(),
                if name == "--bucket-region" {
                    " without --bucket"
                } else {
                    ""
                }
            );
        }
        Ok(())
    }
    pub fn is_cloudflare(&self) -> Result<bool> {
        self.check()?;
        Ok(self.platform == Platform::Cloudflare)
    }
}

/// The attachments of the settings, for a bucket such as
/// `https://s3.example.org/files`.
fn bucket(address: &str, region: Option<&str>) -> Result<Value> {
    let form = "--bucket needs the address of an S3 service and the name of the bucket, such as https://s3.eu-central-1.amazonaws.com/team-files";
    let url = url::Url::parse(address).context(form)?;
    let name = url.path().trim_matches('/');
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && !name.is_empty()
            && !name.contains('/')
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none(),
        "{form}"
    );
    let host = url.host_str().context(form)?;
    let amazon = host
        .strip_prefix("s3.")
        .and_then(|rest| rest.strip_suffix(".amazonaws.com"));
    let endpoint = url[..url::Position::BeforePath].to_owned();
    Ok(json!({
        "bucket": name,
        "s3": {
            "endpoint": endpoint,
            "region": region.or(amazon).unwrap_or("auto"),
            "forcePathStyle": amazon.is_none(),
        }
    }))
}

#[derive(Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct About {
    platform: Platform,
    name: String,
    region: String,
    /// The Google Cloud project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project: Option<String>,
    /// The team of Vercel, or the organization of Fly.io.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    organization: Option<String>,
}

/// `ph-rs cloud init` for these platforms. A second run writes only what is
/// missing.
pub fn init(init: &files::Init) -> Result<Value> {
    let options = &init.containers;
    let platform = options.platform;
    init.only_for_cloudflare()?;
    fs::create_dir_all(&init.folder)?;
    let folder = dunce::canonicalize(&init.folder)?;
    let about = folder.join(PROJECT);
    if about.exists() {
        let there = Project::open(&folder)?;
        ensure!(
            there.about.platform == platform,
            "{} already has a project for {}. Name another folder",
            folder.display(),
            there.about.platform.name()
        );
        // The files can have the changes of somebody, so none is written again.
        let mut created = vec![];
        if write_missing_secrets(&folder, platform, there.settings()?.attachments.enabled)? {
            created.push(SECRETS);
        }
        return Ok(json!({ "project": folder, "created": created }));
    }
    let taken = |name: &str| {
        let folder = folder.display();
        format!("{folder} already has a project with {name}. Name another folder")
    };
    for name in [CONFIG, "wrangler.json", "wrangler.toml"] {
        ensure!(!folder.join(name).exists(), taken(name));
    }

    let name = init.name(&folder, platform.longest_name(), "a server")?;
    ensure!(
        platform != Platform::Cloudrun
            || (name.len() >= 6 && name.starts_with(|c: char| c.is_ascii_lowercase())),
        "\"{name}\" is not a name for a service account of Google Cloud. Choose one with --name, of 6 to 30 characters that start with a letter"
    );
    let image = options.image.clone().with_context(|| format!(
        "{} needs the image of the server, and this project publishes none. Build it in a checkout of this repository with `docker build -f docker/Dockerfile --target slim -t REGISTRY/switchboard .`, push it to a registry that the platform can read, and name it with --image",
        platform.name()
    ))?;
    let plain = |text: &str| !text.is_empty() && text.chars().all(|c| c.is_ascii_graphic());
    ensure!(
        plain(&image) && !image.contains(['"', '\\']),
        "\"{image}\" is not the name of an image"
    );
    let region = options
        .region
        .clone()
        .context("name the region of the platform with --region. Take one near the database")?;
    let word = |text: &str| {
        let known = |b: u8| b.is_ascii_alphanumeric() || b == b'-';
        !text.is_empty() && text.bytes().all(known)
    };
    ensure!(word(&region), "\"{region}\" is not a region");
    let project = options.project.clone();
    if platform == Platform::Cloudrun {
        ensure!(
            project.as_deref().is_some_and(word),
            "name the ID of your Google Cloud project with --project"
        );
    }
    let organization = options.organization.clone();
    ensure!(
        organization.as_deref().is_none_or(word),
        "--organization needs the short name of the team, as in its address"
    );
    let address = init.address(&platform.example(&name))?;
    let address = deploy::address(&address, &name)?.to_string();
    let admins = init.admins()?;

    let mut attachments = json!({ "enabled": false });
    if !platform.is_fleet() {
        attachments = json!({});
    } else if let Some(own) = &options.bucket {
        attachments = bucket(own, options.bucket_region.as_deref())?;
    }
    let mut settings = json!({
        "node": {
            "systemModels": true,
            "renown": { "source": "rest", "url": "https://www.renown.id" },
        },
        "server": {
            "publicUrl": address.trim_end_matches('/'),
            "modelGraphs": true,
            "trustForwardedHeaders": true,
        },
        "authorization": { "policy": "DOCUMENT_PERMISSIONS", "admins": admins },
        "attachments": attachments,
    });
    if platform == Platform::Fly {
        // The last address of X-Forwarded-For is the one of the app there.
        settings["server"]["clientAddressHeader"] = json!("Fly-Client-IP");
    }
    if platform.is_fleet() {
        let node = &mut settings["node"];
        node["instances"] = json!("many");
        node["identityStore"] = json!("store");
        node["postgresEnv"] = json!(DATABASE);
        // Each copy has its own, and there can be many. With fewer, only one
        // request at a time could read.
        node["postgresConnections"] = json!(4);
        let server = &mut settings["server"];
        if let Some(address) = &options.sync_url {
            server["syncUrl"] = json!(address.trim_end_matches('/'));
        }
        let end = platform.longest().context("no limit")? - FINISH - 10;
        server["limits"] = match platform {
            Platform::Vercel => json!({ "platform": "vercel", "connectionSeconds": end }),
            // The platform refuses a request above 32 MiB.
            _ => json!({ "maxBodyBytes": 32 << 20, "connectionSeconds": end }),
        };
    }

    let has_files = !platform.is_fleet() || options.bucket.is_some();
    let secrets = names(platform, has_files);
    let references: String = secrets
        .iter()
        .map(|secret| {
            format!(
                "            - name: {secret}\n              valueFrom:\n                secretKeyRef:\n                  name: \"{name}-{secret}\"\n                  key: latest\n"
            )
        })
        .collect();
    let fill = |text: &str| {
        text.replace("@SECRETS@\n", &references)
            .replace(
                "@NAME@@@PROJECT@",
                &format!("{name}@{}", project.as_deref().unwrap_or_default()),
            )
            .replace("@NAME@", &name)
            .replace("@REGION@", &region)
            .replace("@IMAGE@", &image)
    };
    let mut files: Vec<_> = platform
        .files()
        .iter()
        .map(|(path, text)| (*path, fill(text)))
        .collect();
    files.push((SETTINGS, serde_json::to_string_pretty(&settings)? + "\n"));
    // The last one: without it, an interrupted run begins again.
    let own = About {
        platform,
        name: name.clone(),
        region,
        project,
        organization,
    };
    files.push((PROJECT, serde_json::to_string_pretty(&own)? + "\n"));

    let staging = tempfile::tempdir_in(&folder)?;
    for (path, text) in &files {
        let copy = staging.path().join(path);
        fs::create_dir_all(copy.parent().context("no parent folder")?)?;
        fs::write(copy, text)?;
    }
    // A mistake in an option must leave no project that a second run keeps.
    let staged = Project::open(staging.path())?;
    let warnings = staged.warnings(&staged.settings()?);
    for (path, text) in &files {
        // An interrupted run left some of these files.
        let there = fs::read_to_string(folder.join(path));
        let same = there.as_ref().map_or_else(
            |error| error.kind() == std::io::ErrorKind::NotFound,
            |there| there == text,
        );
        ensure!(same || *path == "README.md", taken(path));
    }
    let mut created = vec![];
    if write_missing_secrets(&folder, platform, has_files)? {
        created.push(SECRETS);
    }
    for (path, _) in &files {
        let target = folder.join(path);
        if target.exists() {
            continue;
        }
        fs::create_dir_all(target.parent().context("no parent folder")?)?;
        fs::rename(staging.path().join(path), &target)?;
        created.push(path);
    }
    for warning in &warnings {
        eprintln!("warning: {warning}");
    }
    let lines = secrets.iter().filter(|name| !GENERATED.contains(name));
    let open: Vec<_> = lines.collect();
    if !open.is_empty() {
        eprintln!("Write the values of these secrets into {SECRETS}: {open:?}");
    }
    Ok(json!({
        "project": folder,
        "platform": platform,
        "name": name,
        "created": created,
        "warnings": warnings,
        "secrets": open,
        "start": ["ph-rs cloud deploy --dry-run", "ph-rs cloud deploy"],
    }))
}

/// The ones that `init` makes.
const GENERATED: [&str; 2] = [KEY, MASTER];
/// The secrets that a server on this platform needs.
fn names(platform: Platform, has_files: bool) -> Vec<&'static str> {
    let fleet = platform.is_fleet();
    let database = fleet.then_some(DATABASE);
    let files = BUCKET_KEYS.into_iter().filter(|_| fleet && has_files);
    GENERATED.into_iter().chain(database).chain(files).collect()
}
/// Make the file with the secrets, if it is not there.
fn write_missing_secrets(folder: &Path, platform: Platform, has_files: bool) -> Result<bool> {
    ignore(folder)?;
    if folder.join(SECRETS).exists() {
        return Ok(false);
    }
    let mut text = new_key(
        "The keys of the public server. Keep a copy of this file at a safe place. All\n# copies of the server need the same ones.",
    );
    // 32 bytes, of which 244 bits are random.
    let master = [uuid::Uuid::new_v4(), uuid::Uuid::new_v4()].map(|part| part.simple().to_string());
    text.push_str(&format!("{MASTER}='{}'\n", master.concat()));
    for name in names(platform, has_files) {
        if name == DATABASE {
            text.push_str(&format!(
                "# postgres://USER:PASSWORD@HOST/DATABASE?sslmode=require. With a pooler such as\n# PgBouncer in front of the database, also add &statement-cache-capacity=0.\n{name}=''\n"
            ));
        } else if !GENERATED.contains(&name) {
            text.push_str(&format!("{name}=''\n"));
        }
    }
    write_secrets(folder, SECRETS, &text)?;
    Ok(true)
}
/// Git must take no secret, and nothing that the tools keep.
fn ignore(folder: &Path) -> Result<()> {
    files::ignore_secrets(folder)?;
    let path = folder.join(".gitignore");
    let mut text = fs::read_to_string(&path)?;
    if !text.lines().any(|line| line == ".vercel/") {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        fs::write(path, text + ".vercel/\n")?;
    }
    Ok(())
}

/// One call of the tool of the platform.
struct Step {
    /// What it does, for a person.
    says: String,
    args: Vec<String>,
    input: Input,
    /// The call fails with one of these texts if somebody did it before.
    done: &'static [&'static str],
}
/// What the tool reads from its input, because every program of this computer
/// can read arguments.
enum Input {
    Nothing,
    /// The value of this secret alone.
    Value(String),
    /// These secrets, as one line for each.
    Lines(Vec<String>),
}
impl Step {
    fn new(says: impl Into<String>, args: &[&str]) -> Self {
        Self {
            says: says.into(),
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            input: Input::Nothing,
            done: &[],
        }
    }
    fn reads(mut self, input: Input) -> Self {
        self.input = input;
        self
    }
    fn unless(mut self, done: &'static [&'static str]) -> Self {
        self.done = done;
        self
    }
}

pub struct Project {
    folder: PathBuf,
    about: About,
}
impl Project {
    /// The project of one of these platforms. None for the one of Cloudflare.
    pub fn find(folder: &Path, asked: Option<Platform>) -> Result<Option<Self>> {
        let there = folder.join(PROJECT).exists();
        if asked == Some(Platform::Cloudflare) || (asked.is_none() && !there) {
            return Ok(None);
        }
        let project = Self::open(folder)?;
        let own = project.about.platform;
        ensure!(
            asked.is_none_or(|asked| asked == own),
            "the project is for {}, and not for {}",
            own.name(),
            asked.unwrap_or(own).name()
        );
        Ok(Some(project))
    }
    fn open(folder: &Path) -> Result<Self> {
        let path = folder.join(PROJECT);
        let text = fs::read(&path).with_context(|| {
            format!(
                "could not read {}. `ph-rs cloud init --platform …` makes the files of a deployment",
                path.display()
            )
        })?;
        let about: About = serde_json::from_slice(&text)
            .with_context(|| format!("{} is not valid", path.display()))?;
        ensure!(
            about.platform != Platform::Cloudflare,
            "{PROJECT} is for Vercel, Cloud Run and Fly.io"
        );
        Ok(Self {
            folder: dunce::canonicalize(folder)?,
            about,
        })
    }
    fn settings(&self) -> Result<Config> {
        let settings = Config::load(&self.folder.join(SETTINGS))?;
        settings
            .validate()
            .with_context(|| format!("the settings in {SETTINGS} do not work"))?;
        Ok(settings)
    }
    /// What works less well than it could.
    fn warnings(&self, settings: &Config) -> Vec<String> {
        let platform = self.about.platform;
        let mut all = vec![];
        if !platform.is_fleet() {
            return all;
        }
        if settings.server.sync_url.is_none() {
            let most = match platform {
                Platform::Vercel => "4.5 MB",
                _ => "32 MiB",
            };
            all.push(format!(
                "there is no address for synchronization. {} refuses requests above {most}, and a TypeScript client then gives up what it wanted to send. Start one more server with the same store and the same secrets in a place without this limit, and set server.syncUrl in {SETTINGS} to its address",
                platform.name()
            ));
        }
        if !settings.attachments.enabled {
            all.push(format!(
                "there is no shared storage for files, so the server takes no attachments. The disk of one copy is not there for the others. Name an S3 bucket with --bucket in a new project. In this one, set attachments.bucket and attachments.s3 in {SETTINGS}, remove \"enabled\": false there, and write {} into {SECRETS}",
                BUCKET_KEYS.join(" and ")
            ));
        }
        all
    }

    /// Check everything that needs no account.
    fn check(&self) -> Result<Config> {
        let platform = self.about.platform;
        for (path, _) in platform.files() {
            ensure!(
                path.ends_with(".md") || self.folder.join(path).is_file(),
                "the project has no {path}. `ph-rs cloud init` in a new folder shows what belongs there"
            );
        }
        let settings = self.settings()?;
        let access = &settings.authorization;
        ensure!(
            access.policy == AuthorizationPolicy::Open || !access.admins.is_empty(),
            "the server has no administrator. Name an account in authorization.admins of {SETTINGS}. On a public address nobody can claim the server later"
        );
        let public = settings.server.public_url.as_deref();
        deploy::address(public.unwrap_or_default(), &self.about.name)?;
        ensure!(
            platform.is_fleet() == (settings.node.instances == ph_runtime::Instances::Many),
            "node.instances in {SETTINGS} has to be \"{}\" on {}",
            if platform.is_fleet() { "many" } else { "one" },
            platform.name()
        );
        ensure!(
            !platform.is_fleet() || settings.node.postgres_env.is_some(),
            "node.postgresEnv in {SETTINGS} has to name the variable with the URL of PostgreSQL"
        );
        if let Some(longest) = self.longest()? {
            let own = settings.server.limits.connection_seconds;
            ensure!(
                own.is_some_and(|own| own + FINISH <= longest),
                "{} ends a connection after {longest} seconds without a word. Set server.limits.connectionSeconds in {SETTINGS} to at most {}, so that the server ends it before and no client misses a change",
                platform.name(),
                longest.saturating_sub(FINISH)
            );
        }
        Ok(settings)
    }
    /// The longest time of a connection, as the files of the platform say.
    fn longest(&self) -> Result<Option<u64>> {
        let platform = self.about.platform;
        Ok(match platform {
            Platform::Vercel => {
                let text = fs::read_to_string(self.folder.join("vercel.json"))?;
                let file: Value =
                    serde_json::from_str(&text).context("vercel.json is not valid")?;
                let services = file["services"].as_object();
                let mut own = services.into_iter().flat_map(|all| all.values());
                let functions = own.find_map(|service| service["functions"].as_object());
                let mut times = functions
                    .into_iter()
                    .flat_map(|all| all.values())
                    .filter_map(|function| function["maxDuration"].as_u64());
                // The default of the plan Pro.
                Some(times.next().unwrap_or(300))
            }
            Platform::Cloudrun => {
                let text = fs::read_to_string(self.folder.join("requests.yaml"))?;
                let mut lines = text.lines().map(str::trim);
                let own = lines.find_map(|line| line.strip_prefix("timeoutSeconds:"));
                Some(own.and_then(|own| own.trim().parse().ok()).unwrap_or(300))
            }
            _ => None,
        })
    }
    /// The secrets of the file, and the ones of the environment that the
    /// settings need. A name without a value has none yet.
    fn values(&self, settings: &Config) -> Result<BTreeMap<String, Option<String>>> {
        let mut values: BTreeMap<_, _> = secrets(&self.folder.join(SECRETS))?
            .into_iter()
            .map(|(name, value)| (name, Some(value)))
            .collect();
        let platform = self.about.platform;
        let mut needed: BTreeSet<_> = names(platform, settings.attachments.enabled)
            .into_iter()
            .collect();
        needed.extend(settings.needed_variables());
        if platform.is_fleet() {
            needed.remove(DATABASE);
            needed.extend(settings.node.postgres_env.as_deref());
        }
        for name in needed {
            let value = || dotenv::variable(name);
            values.entry(name.to_owned()).or_insert_with(value);
        }
        Ok(values)
    }

    /// The name of a secret on the platform. One project of Google Cloud can
    /// have several servers.
    fn stored(&self, secret: &str) -> String {
        match self.about.platform {
            Platform::Cloudrun => format!("{}-{secret}", self.about.name),
            _ => secret.to_owned(),
        }
    }
    /// The call that lists the names of the secrets on the platform.
    fn list(&self) -> Vec<&str> {
        match self.about.platform {
            Platform::Vercel => vec!["env", "list", "--environment", "production"],
            Platform::Cloudrun => {
                let mut args = vec!["secrets", "list", "--format=value(name)", "--limit=10000"];
                args.extend(self.google());
                args
            }
            _ => vec!["secrets", "list", "--app", &self.about.name, "--json"],
        }
    }
    fn google(&self) -> [&str; 2] {
        ["--project", self.about.project.as_deref().unwrap_or("")]
    }
    /// What comes before the secrets.
    fn first(&self) -> Vec<Step> {
        let name = self.about.name.as_str();
        match self.about.platform {
            Platform::Vercel => vec![Step::new(
                format!(
                    "connect this folder with the project {name}, and create it if it is not there"
                ),
                &[&["link", "--yes", "--project", name], &*self.own("--scope")].concat(),
            )],
            Platform::Cloudrun => {
                let [flag, project] = self.google();
                vec![Step::new(
                    format!("create the service account {name}, if it is not there. The servers run with it"),
                    &["iam", "service-accounts", "create", name, flag, project],
                )
                .unless(&["already exists", "ALREADY_EXISTS"])]
            }
            _ => vec![],
        }
    }
    /// The app of Fly.io. Its name can belong to somebody else, so this is only
    /// for an app that the account does not have.
    fn app(&self) -> Step {
        let name = self.about.name.as_str();
        Step::new(
            format!("create the app {name}, if it is not there"),
            &[&["apps", "create", name], &*self.own("--org")].concat(),
        )
    }
    /// The organization as an option of the tool.
    fn own<'a>(&'a self, flag: &'a str) -> Vec<&'a str> {
        let own = self.about.organization.as_deref();
        own.map_or(vec![], |own| vec![flag, own])
    }
    /// Store these secrets.
    fn store(&self, names: &[String]) -> Vec<Step> {
        let says = |name: &str| format!("store the secret {name}, if it is not there");
        match self.about.platform {
            Platform::Vercel => names
                .iter()
                .map(|name| {
                    let args = [
                        "env",
                        "add",
                        name,
                        "--environment",
                        "production",
                        "--type",
                        "secret",
                    ];
                    Step::new(says(name), &args).reads(Input::Value(name.clone()))
                })
                .collect(),
            Platform::Cloudrun => {
                let [flag, project] = self.google();
                let create = |name: &String| {
                    let own = self.stored(name);
                    let add = [
                        "secrets",
                        "versions",
                        "add",
                        &own,
                        "--data-file=-",
                        flag,
                        project,
                    ];
                    let value = Input::Value(name.clone());
                    [
                        self.create(&own),
                        Step::new("store its value, if it has none", &add).reads(value),
                    ]
                };
                names.iter().flat_map(create).collect()
            }
            _ if names.is_empty() => vec![],
            _ => vec![
                Step::new(
                    format!(
                        "store these secrets, if they are not there: {}",
                        names.join(", ")
                    ),
                    &["secrets", "import", "--stage", "--app", &self.about.name],
                )
                .reads(Input::Lines(names.to_vec())),
            ],
        }
    }
    /// Create an empty secret of Google Cloud.
    fn create(&self, secret: &str) -> Step {
        let [flag, project] = self.google();
        let policy = "--replication-policy=automatic";
        Step::new(
            format!("create the secret {secret}, if it is not there"),
            &["secrets", "create", secret, policy, flag, project],
        )
        .unless(&["already exists", "ALREADY_EXISTS"])
    }
    /// Whether this secret of Google Cloud has a value. A deployment that ended
    /// in the middle can leave one without.
    fn values_of<'a>(&'a self, secret: &'a str) -> Vec<&'a str> {
        let mut args = vec!["secrets", "versions", "list", secret];
        args.extend([
            "--filter=state=enabled",
            "--limit=1",
            "--format=value(name)",
        ]);
        args.extend(self.google());
        args
    }
    /// What comes after the secrets. `names` are all secrets of the server, and
    /// `files` is the folder with the files of `stamp`.
    fn last(&self, names: &[String], files: &Path) -> Vec<Step> {
        let name = self.about.name.as_str();
        let region = self.about.region.as_str();
        match self.about.platform {
            Platform::Vercel => {
                vec![
                    Step::new(
                        "tell the platform that the server listens on port 4001",
                        &[
                            "env",
                            "add",
                            "PORT",
                            "--environment",
                            "production",
                            "--type",
                            "config",
                            "--value",
                            "4001",
                            "--force",
                            "--yes",
                        ],
                    ),
                    Step::new(
                        "build the image and deploy the service and the daemon",
                        &["deploy", "--prod", "--yes"],
                    ),
                ]
            }
            Platform::Cloudrun => {
                let [flag, project] = self.google();
                let settings = format!("{name}-settings");
                let file = format!("--data-file={SETTINGS}");
                let member =
                    format!("--member=serviceAccount:{name}@{project}.iam.gserviceaccount.com");
                let mut steps = vec![
                    self.create(&settings),
                    Step::new(
                        format!("store {SETTINGS} as its new version"),
                        &[
                            "secrets", "versions", "add", &settings, &file, flag, project,
                        ],
                    ),
                ];
                let all = names.iter().map(|name| self.stored(name));
                for secret in all.chain([settings.clone()]) {
                    steps.push(Step::new(
                        format!("let the service account read {secret}"),
                        &[
                            "secrets",
                            "add-iam-policy-binding",
                            &secret,
                            &member,
                            "--role=roles/secretmanager.secretAccessor",
                            flag,
                            project,
                        ],
                    ));
                }
                for file in SERVICES {
                    let path = files.join(file);
                    let path = path.to_string_lossy();
                    steps.push(Step::new(
                        format!("deploy the service of {file}"),
                        &[
                            "run", "services", "replace", &path, "--region", region, flag, project,
                        ],
                    ));
                }
                steps
            }
            _ => vec![Step::new(
                "build the image, and start one machine with its volume",
                &["deploy", "--ha=false", "--yes"],
            )],
        }
    }
    /// Write the services of Cloud Run with a new label into this folder. The
    /// platform starts new copies only if a file changed, and the settings and
    /// the secrets are not in the files.
    fn stamp(&self, folder: &Path) -> Result<()> {
        if self.about.platform != Platform::Cloudrun {
            return Ok(());
        }
        let now = std::time::UNIX_EPOCH.elapsed()?.as_secs();
        for file in SERVICES {
            let text = fs::read_to_string(self.folder.join(file))?;
            let text = text.replace("deployed: \"0\"", &format!("deployed: \"{now}\""));
            fs::write(folder.join(file), text)?;
        }
        Ok(())
    }
    /// Cloud Run gets the secrets that its files name.
    fn check_references(&self, names: &[String]) -> Result<()> {
        if self.about.platform != Platform::Cloudrun {
            return Ok(());
        }
        for file in SERVICES {
            let text = fs::read_to_string(self.folder.join(file))?;
            for name in names.iter().map(|name| self.stored(name)) {
                ensure!(
                    text.contains(&name),
                    "{file} does not pass the secret {name} to the server. Add it under `env`, in the form of the others"
                );
            }
        }
        Ok(())
    }

    pub async fn deploy(&self, dry_run: bool, yes: bool, wait: u64) -> Result<Value> {
        let platform = self.about.platform;
        ignore(&self.folder)?;
        let settings = self.check()?;
        let warnings = self.warnings(&settings);
        for warning in &warnings {
            eprintln!("warning: {warning}");
        }
        let values = self.values(&settings)?;
        if let Some(Some(key)) = values.get(KEY) {
            // The reason could show a part of the key.
            ensure!(
                AppKey::from_key_pair(key).is_ok(),
                "the value of {KEY} is not a key pair. `ph-rs cloud init` makes one if there is no {SECRETS}"
            );
        }
        let names: Vec<String> = values.keys().cloned().collect();
        self.check_references(&names)?;
        let public = settings.server.public_url.unwrap_or_default();
        let empty: Vec<_> = values
            .iter()
            .filter_map(|(name, value)| value.is_none().then_some(name))
            .collect();
        let (tool, sign_in) = platform.tool();
        if dry_run {
            let mut steps = self.first();
            if platform == Platform::Fly {
                steps.insert(0, self.app());
            }
            steps.extend(self.store(&names));
            steps.extend(self.last(&names, Path::new("")));
            let steps: Vec<_> = steps
                .iter()
                .map(|step| json!({ "does": step.says, "runs": format!("{tool} {}", step.args.join(" ")) }))
                .collect();
            return Ok(json!({
                "platform": platform,
                "name": self.about.name,
                "region": self.about.region,
                "url": public,
                "administrators": settings.authorization.admins,
                "secrets": names,
                "withoutValue": empty,
                "warnings": warnings,
                "steps": steps,
            }));
        }

        let tool = Tool {
            program: tool,
            sign_in,
            folder: &self.folder,
            values: &values,
        };
        eprintln!(
            "This deploys {} to {} for {public}. It creates what is missing, and never deletes anything. Your account pays for what the server uses.",
            self.about.name,
            platform.name()
        );
        if !yes {
            match confirm("Go on? [y/N]")? {
                Some(true) => {}
                Some(false) => bail!("nothing changed"),
                None => bail!(
                    "nothing changed. Without a terminal, add --yes. --dry-run shows each step"
                ),
            }
        }
        for step in self.first() {
            tool.run(&step).await?;
        }
        if platform == Platform::Fly {
            let apps = tool.tell(&["apps", "list", "--json"]).await?;
            let apps: Value = serde_json::from_str(&apps).context("fly lists no apps")?;
            let mut names = apps.as_array().into_iter().flatten();
            if !names.any(|app| app["Name"] == *self.about.name) {
                tool.run(&self.app()).await?;
            }
        }
        let listed = tool.tell(&self.list()).await?;
        let mut there: BTreeSet<&str> = listed
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
            .collect();
        if platform == Platform::Cloudrun {
            for secret in names.iter().map(|name| self.stored(name)) {
                if there.contains(secret.as_str())
                    && tool.tell(&self.values_of(&secret)).await?.trim().is_empty()
                {
                    there.remove(secret.as_str());
                }
            }
        }
        let missing: Vec<String> = names
            .iter()
            .filter(|name| !there.contains(self.stored(name).as_str()))
            .cloned()
            .collect();
        if let Some(name) = missing.iter().find(|name| values[*name].is_none()) {
            bail!("the server needs the secret {name}. Write it into {SECRETS}, as {name}='…'");
        }
        let mut steps = self.store(&missing);
        let files = tempfile::tempdir()?;
        self.stamp(files.path())?;
        steps.extend(self.last(&names, files.path()));
        for step in &steps {
            tool.run(step).await?;
        }
        let ready = wait > 0;
        if ready {
            let url = deploy::address(&public, &self.about.name)?.join("ready")?;
            let log = match platform {
                Platform::Vercel => "vercel logs".to_owned(),
                Platform::Cloudrun => {
                    format!("gcloud run services logs read {}", self.about.name)
                }
                _ => "fly logs".to_owned(),
            };
            deploy::wait(&url, std::time::Duration::from_secs(wait), &log).await?;
        }
        Ok(json!({
            "platform": platform,
            "name": self.about.name,
            "url": public,
            "ready": ready.then_some(true),
            "warnings": warnings,
        }))
    }
}

/// The tool of the platform, which the person installed.
struct Tool<'a> {
    program: &'static str,
    sign_in: &'static str,
    folder: &'a Path,
    values: &'a BTreeMap<String, Option<String>>,
}
impl Tool<'_> {
    fn command<S: AsRef<std::ffi::OsStr>>(&self, args: &[S]) -> Process {
        // Windows has scripts and not programs for these names.
        let mut command = if cfg!(windows) {
            let mut command = Process::new("cmd");
            command.args(["/d", "/c", self.program]);
            command
        } else {
            Process::new(self.program)
        };
        command
            .args(args)
            .current_dir(self.folder)
            .kill_on_drop(true);
        command
    }
    fn missing(&self) -> String {
        let program = self.program;
        format!("`{program}` did not start. Install the tool of the platform first")
    }
    fn failed<S: AsRef<str>>(&self, args: &[S], text: &str) -> String {
        let args: Vec<_> = args.iter().map(AsRef::as_ref).collect();
        format!(
            "`{} {}` failed. If you are not signed in, run `{}`.\n{}",
            self.program,
            args.join(" "),
            self.sign_in,
            text.trim()
        )
    }
    async fn ask<S: AsRef<std::ffi::OsStr>>(&self, args: &[S]) -> Result<Result<String, String>> {
        let command = self.command(args);
        answer(command).await.with_context(|| self.missing())
    }
    /// The output of a call that has to work.
    async fn tell(&self, args: &[&str]) -> Result<String> {
        let told = self.ask(args).await?;
        told.map_err(|text| anyhow::anyhow!(self.failed(args, &text)))
    }
    fn value(&self, name: &str) -> Result<&str> {
        let value = self.values.get(name).and_then(Option::as_deref);
        value.with_context(|| format!("{name} has no value"))
    }
    async fn run(&self, step: &Step) -> Result<()> {
        eprintln!("- {}", step.says);
        let input = match &step.input {
            Input::Nothing if step.done.is_empty() => {
                // The tool shows its progress, and can ask something.
                let status = self
                    .command(&step.args)
                    .stdout(Stdio::from(std::io::stderr()))
                    .status()
                    .await
                    .with_context(|| self.missing())?;
                ensure!(status.success(), self.failed(&step.args, ""));
                return Ok(());
            }
            Input::Nothing => {
                return match self.ask(&step.args).await? {
                    Err(text) if !step.done.iter().any(|done| text.contains(done)) => {
                        bail!(self.failed(&step.args, &text))
                    }
                    _ => Ok(()),
                };
            }
            Input::Value(name) => Zeroizing::new(self.value(name)?.to_owned()),
            Input::Lines(names) => {
                let mut lines = Zeroizing::new(String::new());
                for name in names {
                    lines.push_str(&line(name, self.value(name)?)?);
                }
                lines
            }
        };
        let mut child = self
            .command(&step.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::from(std::io::stderr()))
            .spawn()
            .with_context(|| self.missing())?;
        let mut pipe = child.stdin.take().context("no input")?;
        let written = pipe.write_all(input.as_bytes()).await;
        drop(pipe);
        // An early end of the tool explains a broken pipe better.
        ensure!(child.wait().await?.success(), self.failed(&step.args, ""));
        Ok(written?)
    }
}
/// A secret as a line of an environment file.
fn line(name: &str, value: &str) -> Result<String> {
    let quote = ['\'', '"']
        .into_iter()
        .find(|quote| !value.contains(*quote));
    let quote = quote
        .filter(|_| !value.contains(['\n', '\r']))
        .with_context(|| {
            format!("{name} has both quotes or a line break, and Fly.io cannot take it from a line")
        })?;
    Ok(format!("{name}={quote}{value}{quote}\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bucket_has_a_service_and_a_name() {
        let own = |address| bucket(address, None).ok();
        assert_eq!(
            own("https://s3.eu-west-1.amazonaws.com/docs"),
            Some(json!({"bucket": "docs", "s3": {
                "endpoint": "https://s3.eu-west-1.amazonaws.com",
                "region": "eu-west-1",
                "forcePathStyle": false,
            }}))
        );
        let other = own("http://127.0.0.1:9000/docs/").unwrap();
        assert_eq!(other["s3"]["endpoint"], "http://127.0.0.1:9000");
        assert_eq!(other["s3"]["region"], "auto");
        assert_eq!(other["s3"]["forcePathStyle"], true);
        for address in [
            "docs",
            "https://s3.example.org",
            "https://s3.example.org/a/b",
            "https://key:secret@s3.example.org/docs",
            "s3://docs",
        ] {
            assert_eq!(own(address), None, "{address}");
        }
    }

    #[test]
    fn a_line_keeps_each_character_of_a_secret() -> Result<()> {
        assert_eq!(line("A", r#"{"k":"v #1"}"#)?, "A='{\"k\":\"v #1\"}'\n");
        assert_eq!(line("A", "it's")?, "A=\"it's\"\n");
        assert!(line("A", "'\"").is_err());
        assert!(line("A", "1\n2").is_err());
        Ok(())
    }
}
