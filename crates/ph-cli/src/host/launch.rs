//! Run a deployed host or explicitly export a trusted project by name.
//! Keep project control files separate from the Reactor storage profile.
use super::*;
use crate::watch::Watch;
use ph_host::Live;
use ph_host::runs::{Lease, Producers, Records};
use ph_sdk::CancellationToken;
use ph_switchboard::{Builder, Connect, Switchboard, shutdown_signal, unless_stopped};
use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use tempfile::TempDir;
mod desktop;
use desktop::Package;
use desktop::WindowLaunch;
pub(crate) use desktop::wait;
pub use desktop::{Dev, PACKAGING};

#[derive(Args)]
pub struct Control {
    /// Folder of the project. For the apps of a Rust project, it can also be a
    /// folder inside.
    #[arg(long, default_value = ".")]
    project: PathBuf,
    /// Parent directory for .ph/run and local profiles.
    #[arg(long, env = "PH_USER_DATA_DIR")]
    user_data: Option<PathBuf>,
    /// Explicit project name for exports deployed without a package.json.
    #[arg(long)]
    project_name: Option<String>,
}
impl Control {
    pub fn root(&self) -> Result<PathBuf> {
        project_path(&self.project)
    }
    fn base(&self) -> Result<PathBuf> {
        Ok(self.user_data.clone().unwrap_or(self.root()?))
    }
    /// The folder that contains the apps of a Rust project. A command can start
    /// below it.
    pub fn apps(&self) -> Result<Option<PathBuf>> {
        let root = self.root()?;
        Ok(crate::project::enclosing(&root).map(Path::to_owned))
    }
    /// The folder of --user-data, or else the one of its variable.
    pub fn user_data(&self) -> Result<Option<PathBuf>> {
        let path = self.user_data.as_ref();
        Ok(path.map(std::path::absolute).transpose()?)
    }
    pub fn records(&self) -> Result<Records> {
        let apps = self.apps()?;
        let project = apps.clone().map_or_else(|| self.root(), Ok)?;
        let package = project.join("package.json");
        let name = if let Some(name) = &self.project_name {
            name.clone()
        } else if package.try_exists()? {
            let value: Value = serde_json::from_slice(&fs::read(package)?)?;
            value["name"]
                .as_str()
                .context("missing project name")?
                .to_string()
        } else if apps.is_some() {
            crate::project::name(&project)?
        } else {
            project
                .file_name()
                .context("missing project name")?
                .to_string_lossy()
                .into_owned()
        };
        Ok(Records::new(&self.place()?, &name))
    }
    /// The parent folder of the records. All folders of a Rust project share it.
    fn place(&self) -> Result<PathBuf> {
        if let Some(folder) = &self.user_data {
            return Ok(folder.clone());
        }
        self.apps()?.map_or_else(|| self.root(), Ok)
    }
}

/// `ph-rs run HOST [VERB]`. `crate::app` takes the lines with an app.
#[derive(Args)]
pub struct Launch {
    #[command(flatten)]
    run: Run,
    /// `run` and `serve` start the app or the host. `build` packages a desktop
    /// app, or a desktop or Connect host, as an app to install.
    #[arg(default_value = "run", hide_default_value = true)]
    pub verb: Verb,
    #[command(flatten)]
    package: Package,
}
impl Launch {
    /// The name of the host and where it is.
    pub fn target(&self) -> (&str, &Control) {
        let name = self.run.host.as_deref().unwrap_or_default();
        (name, &self.run.control)
    }
    /// The project whose settings a started host uses.
    pub fn served(&self) -> Option<&Path> {
        (self.verb != Verb::Build).then(|| self.run.project())
    }
    pub async fn start(&self, options: &crate::Options) -> Result<()> {
        if self.verb == Verb::Build {
            return crate::print(&self.package.build(&self.run, options)?);
        }
        self.run.start_mode(options, self.verb, None).await
    }
}

#[derive(Args)]
pub struct Run {
    /// An app that the Cargo.toml of a Rust project declares, a portable .json
    /// export, or a host folder name in a trusted project.
    #[arg(required = true, value_name = "NAME")]
    host: Option<String>,
    #[command(flatten)]
    control: Control,
    /// Prepared TypeScript checkout for Connect compilation. It also runs
    /// host.js, in place of the host-core package of the project.
    #[arg(long, env = "PH_TS_SOURCE")]
    source: Option<PathBuf>,
    #[arg(long)]
    variables: Option<PathBuf>,
    #[arg(long)]
    outputs: Option<PathBuf>,
    /// Override the host's loopback port. Zero selects an available port.
    #[arg(long)]
    port: Option<u16>,
    /// Use a precompiled Connect site matching this host.
    #[arg(long, conflicts_with = "app")]
    connect: Option<PathBuf>,
    #[arg(long, requires = "connect")]
    connect_sha256: Option<String>,
    /// Compile Connect from the selected application's code and this host's settings.
    #[arg(long)]
    app: Option<PathBuf>,
    #[arg(long, env = "PH_CONNECT_SHELL")]
    shell: Option<PathBuf>,
    #[arg(long, requires = "shell", env = "PH_CONNECT_SHELL_SHA256")]
    shell_sha256: Option<String>,
    #[arg(long)]
    sdk: Option<PathBuf>,
    #[arg(long, conflicts_with = "connect")]
    no_build: bool,
    /// Prepare services and validate package schemas without listening.
    #[arg(long)]
    check: bool,
    /// Start without the local models and the configured packages that have no
    /// approved manifest.
    #[arg(long)]
    allow_missing_packages: bool,
}

impl Run {
    pub fn project(&self) -> &Path {
        &self.control.project
    }
    /// With `running`, the host can read the outputs of the hosts that run now.
    fn load(&self, verb: Verb, running: bool) -> Result<(Export, Deployment, Hidden)> {
        let root = self.control.root()?;
        let host = self.host.as_deref().context("missing host")?;
        let export = if host.ends_with(".json") {
            Export::read(&fs::read(host)?)?
        } else {
            export_host(host, &root, self.source.as_deref())?
        };
        if let Some(name) = &self.control.project_name {
            ensure!(*name == export.project.name, "foreign project export");
        }
        let input = Input {
            file: PathBuf::from(host),
            project_root: Some(root.clone()),
            user_data: self.control.user_data.clone(),
            variables: self.variables.clone(),
            outputs: self.outputs.clone(),
        };
        let running = running.then(|| self.running(&export, root)).transpose()?;
        let (deployment, hidden) = input.deploy(&export, verb, running)?;
        Ok((export, deployment, hidden))
    }

    /// Finds the hosts of this project that run now. A token names a host by its
    /// folder, and a record has the name inside the host file.
    fn running(&self, export: &Export, root: PathBuf) -> Result<Running> {
        let others = std::env::var_os("PH_OUTPUT_DATA_DIRS").unwrap_or_default();
        let others = std::env::split_paths(&others).filter(|path| !path.as_os_str().is_empty());
        let producers = Producers::new(&self.control.place()?, &export.project.name, others)?;
        let source = self.source.clone();
        let folder = self
            .host
            .as_ref()
            .is_some_and(|host| !host.ends_with(".json"));
        Ok(Box::new(move |host, member| {
            let name = if folder && member.is_none() {
                let export = export_host(host, &root, source.as_deref());
                export
                    .with_context(|| format!("this host reads the outputs of the host {host:?}"))?
                    .host
                    .name
            } else {
                host.to_owned()
            };
            Ok(producers.find(host, &name, member)?.into())
        }))
    }

    /// A server without the models of its project looks healthy, and then does
    /// not know the documents. Only a check goes on without them.
    fn supplied(&self, deployment: &mut Deployment, supplied: &Supplied) -> Result<()> {
        let Some(server) = &deployment.switchboard else {
            return Ok(());
        };
        let found = missing(server, &self.control.project, supplied)?;
        ensure!(
            found.is_empty() || self.check || self.allow_missing_packages,
            "{}\nUse --allow-missing-packages to go on without them",
            found.join("\n")
        );
        deployment.notices.extend(found);
        Ok(())
    }

    fn site(
        &self,
        settings: &Value,
        work: &TempDir,
        packages: &[PathBuf],
    ) -> Result<(PathBuf, ph_connect::Bundle)> {
        let bundle = if let Some(p) = &self.connect {
            p.clone()
        } else {
            let config = work.path().join("public.json");
            save(&config, settings)?;
            let output = work.path().join("site.zip");
            let project = if let Some(app) = &self.app {
                app.clone()
            } else {
                let empty = work.path().join("client");
                fs::create_dir(&empty)?;
                empty
            };
            crate::connect::Command::Build {
                project,
                settings: Some(config),
                source: self.source.clone(),
                shell: self.shell.clone(),
                shell_sha256: self.shell_sha256.clone(),
                sdk: self.sdk.clone(),
                no_build: self.no_build,
                wasm: vec![],
                output: output.clone(),
            }
            .run(packages)?;
            output
        };
        let site = ph_connect::Bundle::open(&bundle, self.connect_sha256.as_deref())?;
        let public = site
            .configuration()
            .context("missing public Connect configuration")?;
        for field in [
            "/connect/instance/namespace",
            "/connect/instance/reactorClient",
            "/connect/reactor/featureFlags",
        ] {
            ensure!(
                public.pointer(field) == settings.pointer(field),
                "Connect bundle does not match the host at {field}"
            );
        }
        Ok((bundle, site))
    }

    /// Compare a finished site with the host. `changes` are the settings of this
    /// deployment, which both get.
    fn same_servers(
        &self,
        site: &ph_connect::Bundle,
        host: Option<&Value>,
        changes: &Value,
    ) -> Result<()> {
        if self.connect.is_none() {
            return Ok(());
        }
        let site = site.configuration().unwrap_or_default();
        same_servers(site, host.cloned().unwrap_or_default(), changes)
    }

    async fn start_mode(
        &self,
        options: &crate::Options,
        verb: Verb,
        dev: Option<&Dev>,
    ) -> Result<()> {
        let (export, deployment, hidden) = self.load(verb, true)?;
        let launch = Box::pin(self.launch(options, verb, dev, export, deployment, &hidden));
        launch.await.map_err(|error| hidden.error(error))
    }
    async fn launch(
        &self,
        options: &crate::Options,
        verb: Verb,
        dev: Option<&Dev>,
        export: Export,
        mut deployment: Deployment,
        hidden: &Hidden,
    ) -> Result<()> {
        let mut supplied = Supplied::with_project(&self.control.project, &options.shared.package)?;
        if let Some(source) = dev.and_then(|dev| dev.watch.as_ref()) {
            supplied.edited(source)?;
        }
        self.supplied(&mut deployment, &supplied)?;
        let records = Records::new(&self.control.place()?, &export.project.name);
        let mut lease = if self.check {
            None
        } else {
            Some(records.claim(&export.host.name)?)
        };
        let work = tempfile::tempdir()?;
        let window = dev
            .map(|dev| dev.prepare(&export, &deployment, &work))
            .transpose()?;
        let site = match &deployment.connect {
            Some(cfg) => Some(self.site(cfg, &work, &options.shared.package)?),
            None => {
                ensure!(
                    self.app.is_none() && self.connect.is_none(),
                    "this host has no Connect member"
                );
                None
            }
        };
        let config = if let Some(server) = &deployment.switchboard {
            let mut cfg = config(server, &[])?;
            // The launch record owns the listening address, site and data root.
            // Apply the same policy and service settings as a standalone server.
            // The host file wins over `.env`, and both win over the project file.
            let environment = |key: &str| {
                server.variable(key, &|key: &str| match key {
                    "PORT"
                    | "PH_SWITCHBOARD_PORT"
                    | "PH_USER_DATA_DIR"
                    | "PH_SWITCHBOARD_HOST"
                    | "PH_CONNECT_BUNDLE"
                    | "PH_CONNECT_SHA256" => None,
                    // As in TypeScript, only PH_REACTOR_DATABASE_URL replaces the
                    // storage that a host file names.
                    "PH_SWITCHBOARD_DATABASE_URL" if server.own_variables.contains(&key) => None,
                    _ if server.own_variables.contains(&key)
                        && options.dotenv.iter().any(|name| name == key) =>
                    {
                        None
                    }
                    _ => ph_switchboard::dotenv::variable(key),
                })
            };
            let renown = cfg.node.renown.is_some();
            let workflows = cfg.workflow_runtime.is_some() || cfg.host_plugins.is_some();
            let set = |pointer: &str| match pointer {
                "/server/port" => true,
                "/node/renown" => renown,
                "/workflowRuntime" => workflows,
                // The notices of the host name the missing ones.
                "/packages" => true,
                _ => false,
            };
            cfg.apply_layers(&self.control.root()?, &set, &environment)?;
            ensure!(
                site.is_none() || cfg.node.protocol.resolve()? == server.node.protocol.resolve()?,
                "environment protocol overrides would make the bundled Connect site and Switchboard disagree"
            );
            cfg.server.port = self.port.unwrap_or(cfg.server.port);
            if window.is_some() {
                ensure!(
                    cfg.server.host.is_loopback() && cfg.server.prefix.is_empty(),
                    "desktop windows require a local, unprefixed server"
                );
                cfg.server.host = Ipv4Addr::LOCALHOST.into();
            }
            match &site {
                Some((path, bundle)) => cfg
                    .server
                    .select_site(path.clone(), Some(bundle.inventory.sha256.clone())),
                None => cfg.server.connect = None,
            }
            if let (Some((_, bundle)), Some(connect)) = (&site, &cfg.server.connect) {
                self.same_servers(bundle, deployment.connect.as_ref(), &connect.settings)?;
            }
            // Before the check of a standalone server, which offers a variable
            // that does not change this.
            signed_in(&cfg, " or AUTH_ENABLED=true")?;
            options.override_config(&mut cfg)?;
            let open = cfg.authorization.policy == AuthorizationPolicy::Open;
            if open
                && server
                    .environment
                    .get("AUTH_ENABLED")
                    .is_some_and(|v| v == "true")
            {
                eprintln!(
                    "Warning: every caller can read and write on this server. The host file sets config.switchboard.auth.enabled, but the environment selects the OPEN policy"
                );
            }
            Some(cfg)
        } else {
            None
        };
        // A host with only a site serves it without Switchboard.
        let alone = match &site {
            Some((path, found)) if config.is_none() => {
                let mut connect = Connect {
                    bundle: path.clone(),
                    sha256: Some(found.inventory.sha256.clone()),
                    ..Default::default()
                };
                connect.environment(&ph_switchboard::dotenv::variable)?;
                self.same_servers(found, deployment.connect.as_ref(), &connect.settings)?;
                Some(connect.open()?.with_drives(&Default::default())?)
            }
            _ => None,
        };
        let inventory = site.as_ref().map(|(_, site)| site.inventory.clone());
        let base = site.as_ref().map(|(_, site)| site.base().to_owned());
        if self.check {
            let mut status = None;
            if let Some(config) = config {
                let app = Builder::new(config).prepare().await?;
                status = Some(app.status());
                app.close().await?;
            }
            return crate::print(
                &json!({"project":export.project.name,"host":export.host.name,"switchboard":status.map(|v| hidden.json(&v)),"connect":inventory,"notices":hidden.json(&json!(deployment.notices))}),
            );
        }
        let lease = lease.as_mut().context("missing launch reservation")?;
        if let Some(config) = config {
            // The start can wait for another server, so it also obeys a stop.
            let mut signal = std::pin::pin!(shutdown_signal());
            let opened = Box::pin(open(dev, config));
            let started = unless_stopped(opened, signal.as_mut());
            let Some((server, watch)) = started.await? else {
                return Ok(());
            };
            let session = Session {
                export: &export,
                verb,
                base,
                deployment: &deployment,
                window: window.as_ref(),
                hidden,
            };
            let prepared = session.publish(lease, &server);
            return attend(server, watch, |lost| async {
                let page = prepared?;
                wait(lease, &page, session.window, Some(lost), signal).await
            })
            .await;
        }
        ensure!(
            dev.is_none_or(|dev| dev.watch.is_none()),
            "--watch needs a host with a Switchboard"
        );
        let site = alone.context("empty host")?;
        let port = self
            .port
            .or_else(|| {
                export.host.runner["port"]
                    .as_u64()
                    .and_then(|n| u16::try_from(n).ok())
            })
            .unwrap_or(3000);
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let home = site.base().to_owned();
        let router = ph_connect::mount(Default::default(), site);
        let server = ph_api::serve_router(router, address).await?;
        let origin = format!("http://{}", server.address);
        let result=async {
            let record=lease.publish_host(&export,None,Some(&connect_outputs(&origin,&home)),verb,window.is_some())?;
            ready(json!({"url":origin,"record":hidden.json(&json!(record)),"connect":inventory,"notices":hidden.json(&json!(deployment.notices))}))?;
            wait(lease,&format!("{origin}{home}"),window.as_ref(),None,shutdown_signal()).await
        }.await;
        result.and(server.stop().await)
    }
}

/// A finished site has the addresses of its own build. The host can read others
/// from a server that runs now, and the site would not use them.
fn same_servers(site: Value, host: Value, changes: &Value) -> Result<()> {
    let addresses = |mut settings: Value| -> BTreeSet<String> {
        ph_connect::merge(&mut settings, changes);
        let connect = &settings["connect"];
        let lists = [
            &connect["drives"]["defaultDrives"],
            &connect["instance"]["remoteBackends"],
        ];
        let entries = lists.into_iter().filter_map(Value::as_array).flatten();
        let renown = &connect["renown"]["switchboardUrl"];
        let all = entries.map(|entry| &entry["url"]).chain([renown]);
        all.filter_map(Value::as_str).map(String::from).collect()
    };
    let site = addresses(site);
    let missing: Vec<_> = addresses(host).difference(&site).cloned().collect();
    ensure!(
        missing.is_empty(),
        "the site of --connect was built for other addresses. This host needs {}. Build the site again with these settings, or use --shell to build it at each start",
        missing.join(", ")
    );
    Ok(())
}
/// No program can connect to the address that stands for all interfaces.
fn reachable(mut address: SocketAddr) -> SocketAddr {
    address.set_ip(match address.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => Ipv4Addr::LOCALHOST.into(),
        IpAddr::V6(ip) if ip.is_unspecified() => Ipv6Addr::LOCALHOST.into(),
        ip => ip,
    });
    address
}
pub(crate) fn connect_outputs(origin: &str, base: &str) -> Value {
    json!({"origin":origin,"endpoints":{"connect":format!("{origin}{base}")}})
}
pub(crate) fn ready(data: Value) -> Result<()> {
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, &data)?;
    writeln!(stdout)?;
    stdout.flush()?;
    Ok(())
}
struct Session<'a> {
    export: &'a Export,
    verb: Verb,
    base: Option<String>,
    deployment: &'a Deployment,
    window: Option<&'a WindowLaunch>,
    hidden: &'a Hidden,
}
impl Session<'_> {
    /// Tell other programs where the server is. Returns the page to open.
    fn publish(&self, lease: &mut Lease, server: &Switchboard) -> Result<String> {
        let (runtime, config) = (&server.app.runtime, &server.app.config);
        let prefix = config.server.prefix.as_str();
        let origin = format!("http://{}", reachable(server.address()));
        let outputs = self
            .deployment
            .switchboard
            .as_ref()
            .context("missing Switchboard")?
            .live_outputs(&Live {
                origin: &origin,
                prefix,
                node: &config.node,
                ids: &runtime.drives.ids,
                mcp: config.mcp.is_some(),
            })?;
        let base = self.base.as_ref().map(|base| format!("{prefix}{base}"));
        let browser = base.as_ref().map(|base| connect_outputs(&origin, base));
        let window = self.window.is_some();
        let record = lease.publish_host(
            self.export,
            Some(&outputs),
            browser.as_ref(),
            self.verb,
            window,
        )?;
        ready(
            json!({"url":server.url(),"record":self.hidden.json(&json!(record)),"status":self.hidden.json(&server.app.status()),"notices":self.hidden.json(&json!(self.deployment.notices))}),
        )?;
        let page = base.unwrap_or_else(|| format!("{prefix}/"));
        Ok(format!("{origin}{page}"))
    }
}
/// Start the server, with the package that somebody edits if there is one.
async fn open(
    dev: Option<&Dev>,
    config: ph_switchboard::Config,
) -> Result<(Switchboard, Option<Watch>)> {
    let Some((dev, source)) = dev.and_then(|dev| Some((dev, dev.watch.as_ref()?))) else {
        return Ok((Box::pin(Builder::new(config).start()).await?, None));
    };
    let watch = Watch::open(source, dev.run.sdk.clone(), &config).await?;
    Ok((watch.start().await?, Some(watch)))
}
/// Keep the server until the session ends, and then stop it.
async fn attend<F: Future<Output = Result<()>>>(
    server: Switchboard,
    watch: Option<Watch>,
    session: impl FnOnce(CancellationToken) -> F,
) -> Result<()> {
    let Some(watch) = watch else {
        let result = session(server.lost()).await;
        return result.and(server.stop().await);
    };
    // The server of the start can be replaced, so its own token is not enough.
    let (stop, lost) = (CancellationToken::new(), CancellationToken::new());
    let session = async {
        let result = session(lost.clone()).await;
        stop.cancel();
        result
    };
    let follow = Box::pin(watch.follow(server, stop.clone(), lost.clone()));
    let (session, followed) = tokio::join!(session, follow);
    // A server that did not start again is the reason of a lost session.
    followed.and(session)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_outputs_have_an_address_to_connect_to() {
        for (listening, reached) in [
            ("0.0.0.0:80", "127.0.0.1:80"),
            ("[::]:80", "[::1]:80"),
            ("192.0.2.1:80", "192.0.2.1:80"),
        ] {
            let address = reachable(listening.parse().unwrap());
            assert_eq!(address.to_string(), reached);
        }
    }

    #[test]
    fn a_finished_site_has_every_address_of_its_host() {
        let drives = |url: &str| json!({"connect": {"drives": {"defaultDrives": [{"url": url}]}}});
        let backends =
            |url: &str| json!({"connect": {"instance": {"remoteBackends": [{"url": url}]}}});
        let renown = |url: &str| json!({"connect": {"renown": {"switchboardUrl": url}}});
        let settings: [&dyn Fn(&str) -> Value; 3] = [&drives, &backends, &renown];
        let (old, new) = ("http://localhost:1/d/team", "http://localhost:2/d/team");
        for of in settings {
            let none = Value::Null;
            same_servers(of(old), of(old), &none).unwrap();
            let error = same_servers(of(old), of(new), &none).unwrap_err();
            assert!(error.to_string().contains(new), "{error}");
            // The operator chose an address for this deployment.
            same_servers(of(old), of(new), &of("https://example.org/d/team")).unwrap();
        }
        // Settings for something else do not hide an old address.
        same_servers(drives(old), drives(new), &renown("https://example.org")).unwrap_err();
    }
}
