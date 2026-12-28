//! `ph-rs cloud deploy`. Each step looks first at what is there, so a second
//! run, also after an interruption, does only what is missing.
use super::{
    history::{Change, FILE, History, Running},
    *,
};
use ph_identity::AuthorizationPolicy;
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;
use url::{Host, Url};
use zeroize::Zeroizing;

#[derive(clap::Args)]
pub struct Deploy {
    /// The folder of the deployment.
    #[arg(default_value = ".")]
    folder: PathBuf,
    /// Where the server runs. The project knows it, so this only makes sure.
    #[arg(long, value_enum)]
    platform: Option<containers::Platform>,
    /// Check everything and print the plan. This needs no account, and changes
    /// nothing.
    #[arg(long)]
    dry_run: bool,
    /// Create what is missing without a question, for a script.
    #[arg(long, short)]
    yes: bool,
    /// How long the new server may need until it is ready. A new domain can
    /// take some minutes. With 0, the command does not wait.
    #[arg(long, value_name = "SECONDS", default_value_t = 300)]
    wait: u64,
}

/// The address of a deployment. The platform gives each Worker a name below
/// the one of its account, or a domain of the account.
pub fn address(text: &str, name: &str) -> Result<Url> {
    let url = if text.contains("://") {
        Url::parse(text)
    } else {
        Url::parse(&format!("https://{text}"))
    };
    let url = url.with_context(|| format!("\"{text}\" is not an address"))?;
    let host = match url.host() {
        Some(Host::Domain(host)) if host.contains('.') => host,
        _ => "",
    };
    ensure!(
        url.scheme() == "https"
            && !host.is_empty()
            && url.port().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.username().is_empty(),
        "{text} is not the public address of a server. It needs a form such as https://docs.example.org"
    );
    if let Some(own) = host.strip_suffix(PLATFORM) {
        let team = own.strip_prefix(name).and_then(|own| own.strip_prefix('.'));
        ensure!(
            team.is_some_and(|team| !team.is_empty() && !team.contains('.')),
            "the Worker {name} has the address https://{name}.TEAM{PLATFORM}, and not {text}. TEAM is the name of your account"
        );
    }
    Ok(url)
}
const PLATFORM: &str = ".workers.dev";

/// What the deployment is, before anybody asked the account.
pub struct Plan<'a> {
    project: &'a Project,
    pub url: Url,
    /// `wrangler` connects this domain to the Worker.
    domain: Option<String>,
    /// All domains that it connects, also the ones in the file.
    domains: BTreeSet<String>,
    administrators: Vec<String>,
    /// The secrets that must be there, and the ones of the file.
    secrets: BTreeSet<String>,
    /// Their values, and where each comes from.
    values: BTreeMap<String, (String, &'static str)>,
    /// Whether code of packages runs in a container.
    container: bool,
    /// The Connect site.
    site: Option<Value>,
}
const CONTAINER: &str =
    "builds the image for code that needs Node with the Docker of this computer, and stores it";
impl<'a> Plan<'a> {
    pub fn read(project: &'a Project) -> Result<Self> {
        let settings = project.settings(|_| None)?;
        let worker = &project.worker;
        let access = &settings.authorization;
        // The server itself also starts without one, if somebody can sign in.
        // Then nobody could install a package or give a right.
        ensure!(
            access.policy == AuthorizationPolicy::Open || !access.admins.is_empty(),
            "the server has no administrator. Name an account in ADMINS of {CONFIG}. On a public address nobody can claim the server later"
        );
        let public = settings.server.public_url.as_deref().unwrap_or_default();
        let url = address(public, &worker.name)?;
        ensure!(
            worker.has_object("SWITCHBOARD", "Switchboard"),
            "{CONFIG} needs the Durable Object SWITCHBOARD with the class Switchboard"
        );
        ensure!(
            worker.creates("Switchboard"),
            "{CONFIG} needs a migration with \"new_sqlite_classes\": [\"Switchboard\"]"
        );
        ensure!(
            worker
                .migrations
                .iter()
                .all(|step| step.deleted_classes.is_empty() && step.renamed_classes.is_empty()),
            "{CONFIG} deletes or renames the class of an object. This can delete all documents, so `ph-rs` does not deploy it"
        );
        project.check_files()?;
        let own = worker.route.is_some() || worker.routes.is_some();
        let host = url.host_str().unwrap_or_default();
        let domain = (!own && !host.ends_with(PLATFORM)).then(|| host.to_owned());
        let mut domains: BTreeSet<_> = worker.domains().map(str::to_owned).collect();
        domains.extend(domain.clone());
        ensure!(
            !worker.vars.contains_key(KEY),
            "{CONFIG} has the signing key in `vars`, where everybody who sees the deployment can read it. Remove it there, and use a new key as a secret"
        );
        // The file wins: it is the copy that somebody keeps.
        let mut values: BTreeMap<_, _> = secrets(&project.folder.join(SECRETS))?
            .into_iter()
            .map(|(name, value)| (name, (value, SECRETS)))
            .collect();
        let needed = settings.needed_variables().into_iter();
        let mut names: BTreeSet<String> = needed.chain([KEY]).map(str::to_owned).collect();
        for name in &names {
            if worker.vars.contains_key(name) {
                eprintln!(
                    "warning: everybody who sees the deployment can read {name}, because it is in `vars` of {CONFIG}"
                );
            } else if !values.contains_key(name)
                && let Some(value) = dotenv::variable(name)
            {
                values.insert(name.clone(), (value, "the environment"));
            }
        }
        for name in settings.database_bindings() {
            if !values.contains_key(name)
                && let Some(value) = dotenv::variable(name)
            {
                values.insert(name.to_owned(), (value, "the environment"));
            }
        }
        worker.check_databases(&settings, |name| values.contains_key(name))?;
        names.extend(values.keys().cloned());
        names.retain(|name| !worker.vars.contains_key(name));
        Ok(Self {
            site: project.site(&settings)?,
            project,
            url,
            domain,
            domains,
            administrators: access.admins.clone(),
            secrets: names,
            values,
            container: settings.extensions.companion.on() && !worker.has_program(),
        })
    }
    pub fn upload(&self) -> Vec<&str> {
        let mut args = vec!["deploy"];
        if let Some(domain) = &self.domain {
            args.extend(["--domain", domain]);
        }
        args
    }
    /// The whole plan for `--dry-run`, which cannot know what is there.
    fn report(&self, server: &Server, change: Option<&Change>) -> Value {
        let worker = &self.project.worker;
        let bucket = worker.bucket().and_then(|b| b.bucket_name.as_deref());
        let mut steps = vec![format!(
            "create the Worker {} with a new, empty database, if it is not there",
            worker.name
        )];
        steps.extend(bucket.map(|b| format!("create the R2 bucket {b}, if it is not there")));
        for name in &self.secrets {
            let source = match self.values.get(name) {
                Some((_, source)) => format!(", from {source}"),
                None if name == KEY => format!(". It is a new key, with a copy in {SECRETS}"),
                None => ". It has no value yet".to_owned(),
            };
            steps.push(format!(
                "store the secret {name}, if it is not there{source}"
            ));
        }
        if self.container {
            steps.push(format!("{CONTAINER}, with wrangler"));
        }
        steps.extend(change.into_iter().flat_map(Change::lines));
        steps.push(format!("run wrangler {}", self.upload().join(" ")));
        steps.push(format!("wait for {}ready", self.url));
        json!({
            "worker": worker.name,
            "url": self.url.as_str().trim_end_matches('/'),
            "domain": self.domain,
            "administrators": self.administrators,
            "bucket": bucket,
            "container": self.container,
            "connect": self.site,
            "secrets": self.secrets,
            "server": server.version,
            "storedForm": change.map(Change::report),
            "plan": "Workers Paid",
            "steps": steps,
        })
    }
}

impl Deploy {
    pub async fn run(&self) -> Result<Value> {
        if let Some(project) = containers::Project::find(&self.folder, self.platform)? {
            return project.deploy(self.dry_run, self.yes, self.wait).await;
        }
        let project = Project::open(&self.folder)?;
        let mut plan = Plan::read(&project)?;
        if let Some((key, _)) = plan.values.get(KEY) {
            // The reason could show a part of the key.
            ensure!(
                AppKey::from_key_pair(key).is_ok(),
                "the value of {KEY} is not a key pair. `ph-rs cloud deploy` makes one if there is none"
            );
        }
        let mut history = History::read(&project.folder)?;
        let wrangler = project.wrangler().await?;
        let server = &wrangler.server;
        let form = server.form.as_ref().with_context(|| {
            format!(
                "the project has the server {}, which does not say how it changes the store. Install the version {}, or use the `ph-rs` of that server",
                server.version,
                Package::VERSION
            )
        })?;
        if !self.dry_run && !history.is_settled() {
            history.settle(wrangler.running().await?.as_ref())?;
        }
        let change = history.change(form);
        ensure!(
            change.as_ref().is_none_or(|change| !change.is_back()),
            "a later version of the server runs there, and the {} of the project cannot start with its store. Install that version in the project, or take the deployment back with `ph-rs cloud rollback`",
            server.version
        );
        if self.dry_run {
            let mut args = plan.upload();
            args.push("--dry-run");
            wrangler.run(&args).await?;
            return Ok(plan.report(server, change.as_ref()));
        }

        let worker = &project.worker;
        let stored = wrangler.secrets().await?;
        let mut news = change.as_ref().map(Change::lines).unwrap_or_default();
        if stored.is_some() && history.is_empty() {
            eprintln!(
                "warning: {FILE} does not have the present deployment, so nobody can tell whether this one changes the form of the store"
            );
        }
        if stored.is_none() {
            news.push(format!(
                "creates the Worker {} with a new, empty database",
                worker.name
            ));
        } else if stored.as_ref().is_some_and(|all| !all.contains(KEY)) {
            // It can be another program with the same name.
            news.push(format!(
                "replaces the code of the Worker {}, which is there and is no complete Switchboard",
                worker.name
            ));
        }
        let bucket = match worker.bucket() {
            Some(bucket) if !wrangler.has_bucket(bucket).await? => Some(bucket),
            _ => None,
        };
        let name = bucket.and_then(|bucket| bucket.bucket_name.as_deref());
        news.extend(name.map(|name| format!("creates the R2 bucket {name}")));
        let stored = stored.unwrap_or_default();
        let missing: Vec<_> = plan.secrets.difference(&stored).cloned().collect();
        for name in &missing {
            if let Some((_, source)) = plan.values.get(name) {
                news.push(format!("stores the secret {name} from {source}"));
            } else if name == KEY {
                news.push(format!(
                    "makes the signing key of the server, keeps a copy in {SECRETS}, and stores it as the secret {KEY}"
                ));
            } else {
                bail!(
                    "the settings need the secret {name}, and the Worker does not have it. Write it into {SECRETS}, as {name}='…'"
                );
            }
        }
        self.agree(&plan, server, &news)?;

        if let Some(bucket) = bucket {
            wrangler.create_bucket(bucket).await?;
        }
        if missing.iter().any(|name| name == KEY) && !plan.values.contains_key(KEY) {
            // The copy comes first. Nobody can read a stored secret again.
            let key = keep_key(&project.folder)?;
            plan.values.insert(KEY.into(), (key, SECRETS));
        }
        if !missing.is_empty() {
            let all = missing.iter().map(|name| (name, &plan.values[name].0));
            wrangler.store(all.collect()).await?;
        }
        // A secret makes a version too, so this comes after them.
        let over = wrangler.running().await?;
        history.begin(&server.version, form, worker.objects(), over.as_ref())?;
        let uploaded = wrangler.upload(&plan.upload()).await;
        // Without an answer, the next command asks again.
        let running = wrangler.running().await;
        let settled = running.and_then(|running| history.settle(running.as_ref()));
        let version = uploaded?;
        settled.with_context(|| {
            format!(
                "the server is deployed, but {FILE} does not have its time. Run the command again"
            )
        })?;
        let ready = self.wait > 0;
        if ready {
            let limit = Duration::from_secs(self.wait);
            wait(&plan.url.join("ready")?, limit, "npx wrangler tail").await?;
        }
        let url = plan.url.as_str().trim_end_matches('/');
        Ok(json!({
            "worker": worker.name,
            "url": url,
            "version": version,
            "ready": ready.then_some(true),
            "next": [format!("ph-rs install NAME --url {url} --server-token-env VARIABLE")],
        }))
    }
    /// Show the plan, and ask if it creates something.
    fn agree(&self, plan: &Plan<'_>, server: &Server, news: &[String]) -> Result<()> {
        eprintln!("This deployment");
        for line in news {
            eprintln!("- {line}");
        }
        if plan.container {
            eprintln!("- {CONTAINER}. Your account pays while one runs");
        }
        eprintln!("- uploads the server {} to {}", server.version, plan.url);
        // Without a terminal, wrangler asks nothing and replaces what is there.
        let replaces = !plan.domains.is_empty() && !terminal();
        for domain in plan.domains.iter().filter(|_| replaces) {
            eprintln!(
                "- points {domain} to this Worker, also if it has a DNS record or belongs to another Worker"
            );
        }
        if self.yes || (news.is_empty() && !replaces) {
            return Ok(());
        }
        if !news.is_empty() {
            eprintln!(
                "It needs the plan \"Workers Paid\" of Cloudflare, and your account pays for what the server uses."
            );
        }
        match confirm("Go on? [y/N]")? {
            Some(true) => Ok(()),
            Some(false) => bail!("nothing changed"),
            None => bail!("nothing changed. Without a terminal, add --yes to agree to this plan"),
        }
    }
}

/// Make the key of the public server, in a file that only this account can read.
fn keep_key(folder: &Path) -> Result<String> {
    let path = folder.join(SECRETS);
    let mut text = match fs::read_to_string(&path) {
        // The other secrets of the file stay.
        Ok(old) => Zeroizing::new(format!("{}\n", old.trim_end())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Zeroizing::default(),
        Err(error) => return Err(error).with_context(|| format!("could not read {SECRETS}")),
    };
    text.push_str(&new_key(
        "The key of the public server. Keep a copy at a safe place.",
    ));
    write_secrets(folder, SECRETS, &text)?;
    secrets(&path)?
        .remove(KEY)
        .context("the new key is not in its file")
}

pub fn client() -> Result<reqwest::Client> {
    ph_http::use_ring();
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .pool_idle_timeout(ph_http::IDLE)
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}
/// What somebody else wrote, for a terminal.
pub fn reason(text: &str) -> String {
    let text = text.chars().filter(|&c| npm::visible(c));
    text.take(500).collect()
}

/// Ask until the server is ready. A new domain has no certificate at first.
pub async fn wait(url: &Url, limit: Duration, log: &str) -> Result<()> {
    eprintln!("Waiting for {url}");
    let client = client()?;
    let end = Instant::now() + limit;
    let mut pause = Duration::from_millis(200);
    loop {
        let last = match client.get(url.clone()).send().await {
            Ok(answer) if answer.status().is_success() => return Ok(()),
            Ok(answer) => {
                let status = answer.status();
                let text = answer.text().await.unwrap_or_default();
                format!("it answers with HTTP {status}: {}", reason(&text))
            }
            Err(error) => format!("{:#}", anyhow::Error::from(error.without_url())),
        };
        ensure!(
            Instant::now() < end,
            "the server is deployed, but {url} is not ready: {last}. `{log}` shows its log. You can run this command again"
        );
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(5));
    }
}

impl Bucket {
    /// A call of `wrangler` for this bucket.
    fn named<'a>(&'a self, call: &[&'a str]) -> Vec<&'a str> {
        let mut args = call.to_vec();
        if let Some(place) = &self.jurisdiction {
            args.extend(["--jurisdiction", place]);
        }
        args.extend(self.bucket_name.as_deref());
        args
    }
}
impl Wrangler {
    /// An answer that says no is good too. Another error ends the command.
    async fn exists(&self, args: &[&str], absent: &[&str]) -> Result<Option<String>> {
        match self.ask(args).await? {
            Ok(text) => Ok(Some(text)),
            Err(text) if absent.iter().any(|word| text.contains(word)) => Ok(None),
            Err(text) => bail!(
                "`wrangler {}` failed. If you are not signed in, run `npx wrangler login`, or set CLOUDFLARE_API_TOKEN.\n{}",
                args.join(" "),
                text.trim()
            ),
        }
    }
    /// The names of the secrets of the Worker, or nothing if there is no Worker.
    async fn secrets(&self) -> Result<Option<BTreeSet<String>>> {
        #[derive(Deserialize)]
        struct Secret {
            name: String,
        }
        let args = ["secret", "list", "--format", "json"];
        let list = self.exists(&args, &["\" not found.", "[code: 10007]", "[code: 10090]"]);
        let Some(text) = list.await? else {
            return Ok(None);
        };
        let list: Vec<Secret> =
            serde_json::from_str(&text).context("wrangler gave no list of the secrets")?;
        Ok(Some(list.into_iter().map(|secret| secret.name).collect()))
    }
    /// The version of the Worker that answers now. None without a deployment.
    pub async fn running(&self) -> Result<Option<Running>> {
        #[derive(Deserialize)]
        struct Deployment {
            created_on: chrono::DateTime<chrono::Utc>,
            versions: Vec<Version>,
        }
        #[derive(Deserialize)]
        struct Version {
            version_id: String,
        }
        let args = ["deployments", "status", "--json"];
        let absent = [
            "\" not found.",
            "[code: 10007]",
            "[code: 10090]",
            "has no deployments",
        ];
        let Some(text) = self.exists(&args, &absent).await? else {
            return Ok(None);
        };
        let now: Deployment =
            serde_json::from_str(&text).context("wrangler does not say which version runs")?;
        let Ok([version]) = <[Version; 1]>::try_from(now.versions) else {
            bail!(
                "more than one version of the Worker answers now. Deploy only one of them with `npx wrangler versions deploy`"
            );
        };
        Ok(Some(Running {
            version_id: version.version_id,
            since: now.created_on,
        }))
    }
    async fn has_bucket(&self, bucket: &Bucket) -> Result<bool> {
        // `info` also needs the right to read the statistics of the account.
        let args = bucket.named(&["r2", "bucket", "lifecycle", "list"]);
        let absent = ["[code: 10006]", "bucket does not exist"];
        Ok(self.exists(&args, &absent).await?.is_some())
    }
    async fn create_bucket(&self, bucket: &Bucket) -> Result<()> {
        let args = bucket.named(&["r2", "bucket", "create"]);
        // Somebody can have made it in between.
        let there = ["[code: 10004]", "you own it"];
        self.exists(&args, &there).await?;
        Ok(())
    }
    /// A person can say no to a question of `wrangler`, and it then ends without
    /// an error. Its report has the version that it uploaded.
    pub async fn upload(&self, args: &[&str]) -> Result<String> {
        let folder = tempfile::tempdir()?;
        let report = folder.path().join("report");
        let mut command = self.command(args);
        command.env("WRANGLER_OUTPUT_FILE_PATH", &report);
        let status = command.status().await.context(MISSING)?;
        ensure!(status.success(), "`wrangler {}` failed", args.join(" "));
        let report = fs::read_to_string(report).unwrap_or_default();
        let mut lines = report.lines().map(serde_json::from_str::<Value>);
        let version = lines.find_map(|line| {
            let line = line.ok().filter(|line| line["type"] == "deploy")?;
            line["version_id"].as_str().map(str::to_owned)
        });
        version.context("wrangler uploaded nothing. The server is as it was before")
    }
    /// The values go through a pipe, and not into an argument or a file.
    async fn store(&self, secrets: BTreeMap<&String, &String>) -> Result<()> {
        let text = Zeroizing::new(serde_json::to_string(&secrets)?);
        let mut command = self.command(&["secret", "bulk"]);
        let mut child = command.stdin(Stdio::piped()).spawn().context(MISSING)?;
        let mut input = child.stdin.take().context("no input")?;
        let written = input.write_all(text.as_bytes()).await;
        drop(input);
        // An early end of wrangler explains a broken pipe better.
        ensure!(
            child.wait().await?.success(),
            "wrangler did not store the secrets"
        );
        Ok(written?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_must_reach_the_worker() {
        for (text, good) in [
            ("https://docs.example.org", true),
            ("docs.example.org", true),
            ("https://notes.team.workers.dev/", true),
            ("https://other.team.workers.dev", false),
            ("https://notes.workers.dev", false),
            ("http://docs.example.org", false),
            ("https://docs.example.org:8443", false),
            ("https://docs.example.org/api", false),
            ("https://127.0.0.1", false),
            ("https://localhost", false),
            ("", false),
        ] {
            assert_eq!(address(text, "notes").is_ok(), good, "{text}");
        }
    }

    #[tokio::test]
    async fn the_command_waits_until_the_server_is_ready() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let asked = std::sync::Arc::new(AtomicUsize::new(0));
        let ready = move || {
            let first = asked.fetch_add(1, Ordering::Relaxed) == 0;
            let status = if first { 503 } else { 200 };
            std::future::ready(axum::http::StatusCode::from_u16(status).unwrap())
        };
        let router = axum::Router::new().route("/ready", axum::routing::get(ready));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        tokio::spawn(async move { axum::serve(listener, router).await });
        wait(
            &Url::parse(&format!("{base}/ready"))?,
            Duration::from_secs(60),
            "log",
        )
        .await?;
        let error = wait(&Url::parse(&base)?, Duration::ZERO, "log")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("HTTP 404"), "{error}");
        Ok(())
    }
}
