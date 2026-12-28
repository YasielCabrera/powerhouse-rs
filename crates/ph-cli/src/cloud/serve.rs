//! `ph-rs cloud serve`: the Worker of a project on a private server, in
//! workerd. Everything that the platform gives is a part of workerd here: the
//! objects with their alarms, the bucket, the static files and the loader for
//! the code of packages. The data folder has it all.
use super::{CONFIG, ENTRY, KEY, Package, Project, SECRETS, deploy, private};
use crate::{
    Options,
    app::guard::Guard,
    shared::{self, uses},
};
use anyhow::{Context, Result, bail, ensure};
use ph_host::runs::terminate;
use ph_identity::{AppKey, AuthorizationPolicy};
use ph_runtime::shutdown_signal;
use ph_switchboard::{Config, dotenv};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    fs::{self, File},
    net::{Ipv4Addr, TcpListener},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    process::{Child, Command as Process},
    time::{Instant, sleep, timeout},
};
use url::Url;

/// The first version of workerd whose bucket keeps files on a disk, as far as
/// the tests know. The package of the project has the same number.
const LEAST: &str = "2026-12-17";
/// Never change it: the names of all objects come from it.
const OBJECTS: &str = "powerhouse-switchboard";
const LOCK: &str = "serve.lock";
/// The version of workerd that used the folder last. An older one may not read
/// its files.
const USED: &str = "workerd.version";
/// The files of the server. Each start writes them again.
const SERVER: &str = "server";
/// The pause before workerd starts again.
const PAUSE: Duration = Duration::from_secs(1);
const LONGEST: Duration = Duration::from_secs(60);
/// After this time, the next end is a new problem.
const STEADY: Duration = Duration::from_secs(60);
/// How long the requests that run can take after a stop. An open WebSocket keeps
/// workerd until the end of it, and each Connect has one.
const DRAIN: Duration = Duration::from_secs(5);
/// How long a program that lost its `ph-rs` can still have the folder.
const HANDOVER: Duration = Duration::from_secs(5);

#[derive(clap::Args)]
#[command(args = uses(shared::FOLDER))]
pub struct Serve {
    /// The folder of the deployment.
    #[arg(default_value = ".")]
    folder: PathBuf,
    /// The port on 127.0.0.1. A proxy on this computer leads the public address
    /// here.
    #[arg(long, default_value_t = 4001)]
    port: u16,
    /// The address for the clients, in place of the one in the project.
    #[arg(long, value_name = "URL")]
    public_url: Option<String>,
    /// The program workerd, in place of the one in the project.
    #[arg(long, value_name = "FILE")]
    workerd: Option<PathBuf>,
    /// The header in which your proxy writes the address of a client, such as
    /// X-Forwarded-For. The last address in it counts. Without it, all clients
    /// share their limits.
    #[arg(long, value_name = "NAME")]
    client_address_header: Option<String>,
    /// Let the server reach private addresses and this computer, for example a
    /// database. A package can then reach them too, through a public name.
    #[arg(long)]
    allow_private_network: bool,
    /// The address of a running `ph-extension-host` for code that needs Node,
    /// such as 127.0.0.1:4100. PH_COMPANION_TOKEN has its token.
    #[arg(long, value_name = "HOST:PORT")]
    companion: Option<String>,
}
const TOKEN: &str = "PH_COMPANION_TOKEN";

impl Serve {
    pub async fn run(&self, options: &Options) -> Result<Value> {
        let data = options.shared.data_dir.as_deref();
        let data = data.context("name the folder for the documents with --data-dir")?;
        let mut project = Project::open(&self.folder)?;
        // Its address is an argument here, and never a container.
        let binding = "COMPANION".into();
        project.worker.services.push(super::Service { binding });
        let settings = project.settings(|name| {
            let own = self.public_url.as_ref().filter(|_| name == super::ADDRESS);
            own.cloned()
        })?;
        let address = self.check(&project, &settings)?;
        if settings.authorization.policy == AuthorizationPolicy::Open {
            // The server has no listener whose address could permit this.
            let own = project.worker.vars.entry("PH_CONFIG".into());
            own.or_insert_with(|| json!({}))["server"]["allowPublicOpen"] = json!(true);
        }
        let (package, _) = project.installed()?;
        let (program, version) = self.program(&project).await?;
        // Nothing before this line changes a file.
        let lock = lock(data).await?;
        let data = dunce::canonicalize(data)?;
        let used = data.join(USED);
        if used.exists() {
            let used = fs::read_to_string(&used)?;
            ensure!(
                version.as_str() >= used.trim(),
                "{} has the version {version}, and {} was used with {used}. An older version may not read its files. Name workerd {used} or later with --workerd",
                program.display(),
                data.display()
            );
        }
        let needed = project.needed(&settings);
        let companion = self.companion.as_ref().map(|_| TOKEN);
        let names = needed.iter().map(String::as_str).chain(companion);
        let mut secrets = project.secrets(names.clone(), &settings)?;
        let vars = &project.worker.vars;
        for name in names.filter(|name| *name != KEY && !vars.contains_key(*name)) {
            ensure!(
                secrets.contains_key(name),
                "the server needs a value for {name}. Write it into {SECRETS}, or set the variable"
            );
        }
        for name in settings.database_bindings() {
            ensure!(
                secrets.contains_key(name),
                "the settings name {name} as the database for the tables of packages. The pool of the platform is not here, so write {name} with the URL of the database into {SECRETS}"
            );
        }
        if !secrets.contains_key(KEY) {
            // With a new key, the server would be another signer.
            ensure!(
                !data.join("objects").exists(),
                "{} has the documents of a server, and its signing key is missing. Write the {KEY} of this server into {SECRETS}, or set the variable",
                data.display()
            );
            let key = deploy::keep_key(&project.folder)?;
            eprintln!("Made the signing key of the server in {SECRETS}. Keep a copy of this file");
            secrets.insert(KEY.into(), (key, SECRETS));
        }
        ensure!(
            AppKey::from_key_pair(&secrets[KEY].0).is_ok(),
            "the value of {KEY} is not a key pair. The command makes one if there is none"
        );
        project.site(&settings)?;
        collect(&project.folder, &package).await?;

        let port = self.free_port()?;
        let server = data.join(SERVER);
        if server.exists() {
            fs::remove_dir_all(&server)?;
        }
        private::create_folder(&server)?;
        for name in ["worker.js", "ph_worker.wasm", "quickjs.wasm"] {
            let from = package.join(name);
            fs::copy(&from, server.join(name))
                .with_context(|| format!("could not copy {}", from.display()))?;
        }
        copy_folder(
            &project.folder.join(super::site::FILES),
            &server.join("assets"),
        )?;
        for name in ["objects", "files"] {
            if !data.join(name).exists() {
                private::create_folder(&data.join(name))?;
            }
        }
        if let Some(header) = &self.client_address_header {
            fs::write(server.join("front.js"), front(header))?;
        }
        let config = server.join("config.capnp");
        fs::write(&config, self.config(&project, &data, port, &secrets)?)?;

        fs::write(&used, &version)?;

        let url = format!("http://127.0.0.1:{port}");
        if !is_local(&address) {
            eprintln!("Clients need a proxy with TLS that leads {address} to {url}");
        }
        let running = Running {
            command: || {
                let mut command = Process::new(&program);
                command
                    .args(["serve", "--experimental"])
                    .arg(&config)
                    .current_dir(&server)
                    .envs(secrets.iter().map(|(name, (value, _))| (name, value)))
                    // The output of this command is JSON.
                    .stdout(Stdio::from(std::io::stderr()))
                    .kill_on_drop(true);
                command
            },
            lock,
            url,
            address,
        };
        running.run().await
    }

    /// What this server cannot do is refused here. Gives the public address.
    fn check(&self, project: &Project, settings: &Config) -> Result<Url> {
        let worker = &project.worker;
        let access = &settings.authorization;
        let open = access.policy == AuthorizationPolicy::Open;
        ensure!(
            open || !access.admins.is_empty(),
            "the server has no administrator. Name an account in ADMINS of {CONFIG}"
        );
        let address = settings.server.public_url.as_deref().unwrap_or_default();
        let address = Url::parse(address).context("the address of the server")?;
        let accepted = settings.server.allow_public_open
            || dotenv::variable("PH_ALLOW_PUBLIC_OPEN").as_deref() == Some("true");
        ensure!(
            !open || accepted || is_local(&address),
            "an OPEN server with the address {address} lets everybody read and write. Set another authorization.policy, or accept this with PH_ALLOW_PUBLIC_OPEN=true or server.allowPublicOpen"
        );
        ensure!(
            worker.has_object("SWITCHBOARD", "Switchboard"),
            "{CONFIG} needs the Durable Object SWITCHBOARD with the class Switchboard"
        );
        project.check_files()?;
        ensure!(
            worker.main.trim_start_matches("./") == ENTRY,
            "\"main\" of {CONFIG} is not {ENTRY}. This command does not run code of your own, only the server of the package"
        );
        check_entry(&project.folder)?;
        ensure!(
            !settings.extensions.companion.on() || self.companion.is_some(),
            "extensions.companion is on, and there are no containers here. Start `ph-extension-host` on this computer, and name its address with --companion"
        );
        if let Some(name) = &self.client_address_header {
            let good = |c: u8| c.is_ascii_alphanumeric() || c == b'-';
            ensure!(
                !name.is_empty() && name.bytes().all(good),
                "\"{name}\" is not the name of a header"
            );
        }
        Ok(address)
    }

    /// The program of this computer, if its version is new enough. The command
    /// never installs it.
    async fn program(&self, project: &Project) -> Result<(PathBuf, String)> {
        let system = match std::env::consts::OS {
            "macos" => "darwin",
            other => other,
        };
        let processor = match std::env::consts::ARCH {
            "aarch64" => "arm64",
            _ => "64",
        };
        let name = format!("workerd{}", std::env::consts::EXE_SUFFIX);
        let own = format!("node_modules/@cloudflare/workerd-{system}-{processor}/bin/{name}");
        let path = self.workerd.clone();
        let path = path.unwrap_or_else(|| project.folder.join(own));
        let install = "Run `npm ci` in the project, which installs it with wrangler, or name another one with --workerd";
        ensure!(
            path.is_file(),
            "there is no workerd at {}. {install}",
            path.display()
        );
        let path = dunce::canonicalize(path)?;
        let asked = Process::new(&path)
            .arg("--version")
            .kill_on_drop(true)
            .output();
        let answer = timeout(Duration::from_secs(20), asked)
            .await
            .context("workerd did not tell its version")?
            .with_context(|| format!("{} did not start", path.display()))?;
        let text = String::from_utf8_lossy(&answer.stdout);
        let version = text.split_whitespace().nth(1).unwrap_or_default();
        ensure!(
            text.starts_with("workerd ") && is_date(version),
            "{} is not workerd",
            path.display()
        );
        let needed = LEAST.max(&project.worker.compatibility_date);
        ensure!(
            version >= needed,
            "{} has the version {version}, and this server needs {needed} or later. {install}",
            path.display()
        );
        Ok((path, version.to_owned()))
    }

    fn free_port(&self) -> Result<u16> {
        let own = TcpListener::bind((Ipv4Addr::LOCALHOST, self.port));
        let own = own.with_context(|| {
            format!(
                "the port {} is not free. Name another one with --port",
                self.port
            )
        })?;
        Ok(own.local_addr()?.port())
    }

    /// The configuration of workerd. It has no secret: workerd reads them from
    /// its environment.
    fn config(
        &self,
        project: &Project,
        data: &Path,
        port: u16,
        secrets: &BTreeMap<String, (String, &'static str)>,
    ) -> Result<String> {
        let server = data.join(SERVER);
        let place = |path: PathBuf| -> Result<String> {
            let path = path.to_str().context("the data folder has no UTF-8 name")?;
            Ok(text(path))
        };
        let headers = fs::read_to_string(server.join("assets/_headers"))?;
        let assets = json!({
            "run_worker_first": project.worker.assets.run_worker_first,
            "headers": headers,
        });
        let mut bindings = vec![
            r#"(name = "ASSETS", service = (name = "assets", entrypoint = "AssetWorker"))"#.into(),
            r#"(name = "SWITCHBOARD", durableObjectNamespace = "Switchboard")"#.into(),
            r#"(name = "LOADER", workerLoader = (id = "packages"))"#.into(),
            format!(
                r#"(name = "PH_ATTACHMENTS", r2Bucket = (name = "bucket", props = (json = {})))"#,
                text(r#"{"bucket":"files"}"#)
            ),
        ];
        let mut vars = project.worker.vars.clone();
        if let Some(own) = &self.public_url {
            vars.insert(super::ADDRESS.into(), json!(own));
        }
        for (name, value) in &vars {
            let (kind, value) = match value {
                Value::String(value) => ("text", text(value)),
                value => ("json", text(&value.to_string())),
            };
            bindings.push(format!("(name = {}, {kind} = {value})", text(name)));
        }
        for name in secrets.keys() {
            let name = text(name);
            bindings.push(format!("(name = {name}, fromEnvironment = {name})"));
        }
        let mut services = String::new();
        if let Some(address) = &self.companion {
            bindings.push(r#"(name = "COMPANION", service = "companion")"#.into());
            write!(
                services,
                "\n    (name = \"companion\", external = (address = {}, http = ())),",
                text(address)
            )?;
        }
        // No client can choose its own address. Either the server in front takes
        // it from the proxy, or all of them have this one.
        let (front, inject) = match self.client_address_header {
            Some(_) => (
                "\n    (name = \"front.js\", esModule = embed \"front.js\"),",
                "",
            ),
            None => ("", r#"(name = "CF-Connecting-IP", value = "127.0.0.1")"#),
        };
        let flags = project.worker.compatibility_flags.iter();
        let flags: Vec<_> = flags.map(|flag| text(flag)).collect();
        let private = match self.allow_private_network {
            true => r#", "private""#,
            false => "",
        };
        Ok(format!(
            r#"# `ph-rs cloud serve` writes this file at each start.
using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = .main),
    (name = "bucket", worker = .bucket),
    (name = "blobs", bucket = (path = "r2", localDisk = "files")),
    (name = "assets", assets = (path = {assets_path}, config = {assets}, userWorker = "main")),
    (name = "objects", disk = (path = {objects}, writable = true)),
    (name = "files", disk = (path = {files}, writable = true)),
    (name = "internet", network = (allow = ["public"{private}], tlsOptions = (trustBrowserCas = true))),{services}
  ],
  sockets = [(name = "http", address = "127.0.0.1:{port}", service = "assets",
    http = (injectRequestHeaders = [{inject}]))],
);
const main :Workerd.Worker = (
  compatibilityDate = {date},
  compatibilityFlags = [{flags}],
  modules = [{front}
    (name = "worker.js", esModule = embed "worker.js"),
    (name = "ph_worker.wasm", wasm = embed "ph_worker.wasm"),
    (name = "quickjs.wasm", wasm = embed "quickjs.wasm"),
  ],
  durableObjectNamespaces = [
    (className = "Switchboard", uniqueKey = "{OBJECTS}", enableSql = true),
  ],
  durableObjectStorage = (localDisk = "objects"),
  bindings = [
    {bindings},
  ],
);
const bucket :Workerd.Worker = (
  compatibilityDate = {date},
  modules = [(name = "r2.js", bundled = "/workerd/r2.js")],
  bindings = [(name = "BLOBS", service = "blobs")],
);
"#,
            assets_path = place(server.join("assets"))?,
            assets = text(&assets.to_string()),
            objects = place(data.join("objects"))?,
            files = place(data.join("files"))?,
            date = text(&project.worker.compatibility_date),
            flags = flags.join(", "),
            bindings = bindings.join(",\n    "),
        ))
    }
}

/// The server until somebody stops it.
struct Running<F> {
    command: F,
    /// workerd gets it as its input. So the folder stays taken until both
    /// programs ended, whichever ends first.
    lock: File,
    url: String,
    address: Url,
}
impl<F: Fn() -> Process> Running<F> {
    async fn run(self) -> Result<Value> {
        let mut guard = Guard::strict()?;
        let stop = shutdown_signal();
        tokio::pin!(stop);
        let ready = self.ready();
        tokio::pin!(ready);
        let mut told = false;
        let mut pause = PAUSE;
        loop {
            let mut command = (self.command)();
            command.stdin(Stdio::from(self.lock.try_clone()?));
            // Ctrl+C reaches every program of a terminal, and workerd would not
            // finish its requests.
            #[cfg(unix)]
            command.process_group(0);
            #[cfg(windows)]
            command.creation_flags(0x200);
            let began = Instant::now();
            let mut child = guard.spawn(command).context("workerd did not start")?;
            let status = loop {
                tokio::select! {
                    status = child.wait() => break status?,
                    stopped = &mut stop => {
                        stopped?;
                        end(&mut child).await?;
                        return Ok(Value::Null);
                    }
                    answer = &mut ready, if !told => {
                        if let Err(error) = answer {
                            end(&mut child).await?;
                            return Err(error);
                        }
                        told = true;
                        println!("{}", json!({"url": self.url, "address": self.address}));
                    }
                }
            };
            ensure!(
                told,
                "workerd ended with {status} before the server was ready. The lines above have the reason"
            );
            if began.elapsed() > STEADY {
                pause = PAUSE;
            }
            eprintln!(
                "workerd ended with {status}, and starts again in {} s",
                pause.as_secs()
            );
            tokio::select! {
                () = sleep(pause) => (),
                stopped = &mut stop => {
                    stopped?;
                    return Ok(Value::Null);
                }
            }
            pause = (pause * 2).min(LONGEST);
        }
    }
    /// Ends when the server is ready. A server that lacks something says what,
    /// and one that cannot start is an error.
    async fn ready(&self) -> Result<()> {
        let client = deploy::client()?;
        let mut last = String::new();
        let host = match (self.address.host_str(), self.address.port()) {
            (Some(host), Some(port)) => format!("{host}:{port}"),
            (host, _) => host.unwrap_or_default().into(),
        };
        loop {
            // The server only answers to its own name.
            let asked = client.get(format!("{}/ready", self.url));
            if let Ok(answer) = asked.header("host", &host).send().await {
                if answer.status().is_success() {
                    return Ok(());
                }
                let status = answer.status();
                let text = deploy::reason(&answer.text().await.unwrap_or_default());
                ensure!(
                    !text.contains("SERVER_NOT_STARTED"),
                    "the server did not start. The lines above have the reason: {text}"
                );
                let text = format!("The server is not ready. HTTP {status}: {text}");
                if text != last {
                    eprintln!("{text}");
                    last = text;
                }
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
}
/// Let the requests that run finish. The store needs no goodbye.
async fn end(child: &mut Child) -> Result<()> {
    if child.id().is_some_and(terminate) && timeout(DRAIN, child.wait()).await.is_ok() {
        return Ok(());
    }
    child.kill().await?;
    Ok(())
}

/// The folder for one server. Two of them would both write its databases.
async fn lock(data: &Path) -> Result<File> {
    if !data.exists() {
        private::create_folder(data)?;
    }
    let path = data.join(LOCK);
    ensure!(
        path.exists() || fs::read_dir(data)?.next().is_none(),
        "{} has other files. Name a new folder with --data-dir. `ph-rs cloud move` brings the documents of another server",
        data.display()
    );
    let end = Instant::now() + HANDOVER;
    loop {
        if let Some(lock) = take(&path)? {
            return Ok(lock);
        }
        if Instant::now() >= end {
            bail!(
                "another server uses {}. Two servers cannot share the folder, because both would write its databases. Stop the other one first",
                data.display()
            );
        }
        sleep(Duration::from_millis(100)).await;
    }
}
#[cfg(not(windows))]
fn take(path: &Path) -> Result<Option<File>> {
    let mut options = fs::OpenOptions::new();
    let lock = options
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    match lock.try_lock() {
        Ok(()) => Ok(Some(lock)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(error)) => Err(error.into()),
    }
}
/// A lock of Windows ends with the program that took it. A file that nobody else
/// may open stays taken as long as any program has it.
#[cfg(windows)]
fn take(path: &Path) -> Result<Option<File>> {
    use std::os::windows::fs::OpenOptionsExt;
    const SHARING_VIOLATION: i32 = 32;
    let mut options = fs::OpenOptions::new();
    let options = options.create(true).truncate(false).read(true).write(true);
    match options.share_mode(0).open(path) {
        Ok(lock) => Ok(Some(lock)),
        Err(error) if error.raw_os_error() == Some(SHARING_VIOLATION) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The files that need no server, in one folder of the project.
async fn collect(project: &Path, package: &Path) -> Result<()> {
    let mut node = Process::new("node");
    node.arg(package.join("assets.mjs")).current_dir(project);
    node.stdout(Stdio::from(std::io::stderr()))
        .kill_on_drop(true);
    let status = node.status().await.context("this command needs Node")?;
    ensure!(status.success(), "the static files could not be collected");
    Ok(())
}
/// Code in the project would not run here, because only `wrangler` puts it
/// together with the server.
fn check_entry(project: &Path) -> Result<()> {
    let source = fs::read_to_string(project.join(ENTRY));
    let source = source.with_context(|| format!("could not read {ENTRY}"))?;
    let lines = source.lines().map(str::trim);
    let lines: Vec<_> = lines
        .filter(|l| !l.is_empty() && !l.starts_with("//"))
        .collect();
    let code = lines.join(" ");
    let from = format!("}} from \"{}\"", Package::read()?.name);
    let names = code.strip_prefix("export {").and_then(|rest| {
        let rest = rest.trim_end_matches(';').trim_end();
        rest.strip_suffix(&from)
    });
    let plain = |c: char| c.is_ascii_alphanumeric() || " ,_".contains(c);
    ensure!(
        names.is_some_and(|names| names.chars().all(plain)),
        "{ENTRY} has code of its own, which this command does not run. It only runs the server of the package"
    );
    Ok(())
}

/// The module in front of the server, which takes the address from the proxy.
fn front(header: &str) -> String {
    format!(
        r#"import server from "worker.js";
export * from "worker.js";
export default {{
  fetch(request, env, ctx) {{
    const headers = new Headers(request.headers);
    const last = (headers.get({name}) ?? "").split(",").pop().trim();
    headers.set("cf-connecting-ip", last || "127.0.0.1");
    return server.fetch(new Request(request, {{ headers }}), env, ctx);
  }},
}};
"#,
        name = json!(header)
    )
}
/// A text in a file of Cap'n Proto.
fn text(value: &str) -> String {
    let mut all = String::from('"');
    for c in value.chars() {
        match c {
            '"' | '\\' => all.extend(['\\', c]),
            '\n' => all += "\\n",
            c if c.is_ascii_control() => {
                let _ = write!(all, "\\x{:02x}", u32::from(c));
            }
            c => all.push(c),
        }
    }
    all + "\""
}
fn is_date(text: &str) -> bool {
    text.len() == 10 && chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok()
}
fn is_local(address: &Url) -> bool {
    match address.host() {
        Some(url::Host::Domain(name)) => name == "localhost",
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}
fn copy_folder(from: &Path, to: &Path) -> Result<()> {
    fs::create_dir_all(to)?;
    let entries = fs::read_dir(from).with_context(|| format!("could not read {}", from.display()));
    for entry in entries? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        match entry.file_type()?.is_dir() {
            true => copy_folder(&entry.path(), &target)?,
            false => drop(fs::copy(entry.path(), target)?),
        }
    }
    Ok(())
}
