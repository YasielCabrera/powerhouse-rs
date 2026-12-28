//! Native desktop verbs share host resolution, package approval, the
//! service lifetime and installer tooling with the headless commands.
use super::*;
use ph_host::window::{Application, FileAssociation, TAURI, Window};
use ph_sdk::CancellationToken;
use std::{process::Stdio, time::Duration};
use tokio::process::Command;

struct Metadata {
    name: Option<String>,
    identifier: Option<String>,
    icon: Option<PathBuf>,
    window: Window,
    files: Vec<FileAssociation>,
}
impl Metadata {
    fn read(root: &Path, export: &Export, path: Option<&Path>, tauri: bool) -> Result<Self> {
        let key = &export.host.name;
        ensure!(
            !key.is_empty() && key != "." && key != ".." && !key.contains(['/', '\\', ':']),
            "invalid desktop host name"
        );
        let runner = &export.host.runner["shell"];
        ensure!(
            tauri || runner["tray"] != true,
            "this window host has no tray icon. {TAURI} for an app with a tray"
        );
        let profile = &export.host.profile;
        let mut out = Self {
            name: profile["name"].as_str().map(String::from),
            identifier: profile["appId"].as_str().map(String::from),
            icon: None,
            window: Window::default(),
            files: vec![],
        };
        let default_path = root.join("hosts").join(key).join("app.json");
        if let Some(path) =
            path.or_else(|| default_path.is_file().then_some(default_path.as_path()))
        {
            let settings: Application =
                serde_json::from_slice(&fs::read(path).context("read desktop app.json")?)?;
            if !tauri {
                settings.validate()?;
                out.files = settings.associations()?;
            }
            let directory = dunce::canonicalize(path)?
                .parent()
                .context("missing app.json directory")?
                .to_owned();
            let icon =
                dunce::canonicalize(directory.join(settings.icon)).context("desktop app icon")?;
            ensure!(icon.is_file(), "expected a desktop icon file");
            out.icon = Some(icon);
            out.name = Some(settings.product_name);
            out.identifier = Some(settings.identifier);
            out.window = settings.window.unwrap_or_default();
        }
        // The profile of a host names the extensions alone, with a dot.
        if !tauri
            && out.files.is_empty()
            && let Some(names) = runner["fileAssociations"].as_array()
            && !names.is_empty()
        {
            let ext = names.iter().filter_map(Value::as_str);
            out.files = vec![FileAssociation {
                ext: ext.map(|e| e.trim_start_matches('.').into()).collect(),
                name: "Powerhouse Document".into(),
                description: None,
                mime_type: None,
            }];
            FileAssociation::validate(&out.files)?;
        }
        if let Some(overlay) = runner["window"].as_object() {
            let mut current = serde_json::to_value(&out.window)?;
            current
                .as_object_mut()
                .context("invalid window")?
                .extend(overlay.clone());
            out.window = serde_json::from_value(current)?;
        }
        out.window.validate()?;
        Ok(out)
    }
}

#[derive(Args)]
pub struct Dev {
    #[command(flatten)]
    pub(super) run: Run,
    /// Serve the package in this folder from its source, and replace it in the
    /// running server after each change. Without a HOST this starts the server
    /// of the project folder. It works only with a loopback address.
    #[arg(long, value_name = "SOURCE", conflicts_with = "check")]
    pub(super) watch: Option<PathBuf>,
    /// Override hosts/<host>/app.json.
    #[arg(long)]
    app_json: Option<PathBuf>,
    /// Location of the Rust ph-window executable.
    #[arg(long, env = "PH_DESKTOP_SHELL")]
    desktop_shell: Option<PathBuf>,
    /// Close after verifying that the real Connect client initializes.
    #[arg(long)]
    probe: bool,
    #[arg(long, requires = "probe")]
    capture: Option<PathBuf>,
}

pub(crate) struct WindowLaunch {
    program: PathBuf,
    settings: PathBuf,
    profile: PathBuf,
    probe: bool,
    capture: Option<PathBuf>,
}
impl Dev {
    pub fn project(&self) -> &Path {
        self.run.project()
    }
    /// The server has the settings of the project folder and not of a host.
    pub fn serves_project(&self) -> bool {
        self.run.host.is_none()
    }
    pub async fn start(&self, options: &crate::Options) -> Result<()> {
        if self.serves_project() {
            return self.serve(options.config()?).await;
        }
        self.run.start_mode(options, Verb::Run, Some(self)).await
    }
    async fn serve(&self, mut config: ph_switchboard::Config) -> Result<()> {
        if let Some(port) = self.run.port {
            config.server.port = port;
        }
        if let Some(bundle) = &self.run.connect {
            let sha256 = self.run.connect_sha256.clone();
            config.server.select_site(bundle.clone(), sha256);
        }
        let mut signal = std::pin::pin!(shutdown_signal());
        let opened = Box::pin(open(Some(self), config));
        let started = unless_stopped(opened, signal.as_mut());
        let Some((server, watch)) = started.await? else {
            return Ok(());
        };
        let said = ready(json!({"url":server.url(),"status":server.app.status()}));
        attend(server, watch, |lost| async move {
            said?;
            tokio::select! {
                _ = lost.cancelled() => anyhow::bail!(ph_runtime::LOST),
                stop = signal => stop,
            }
        })
        .await
    }
    pub(super) fn prepare(
        &self,
        export: &Export,
        deployment: &Deployment,
        work: &TempDir,
    ) -> Result<WindowLaunch> {
        ensure!(
            deployment.connect.is_some(),
            "ph-rs dev needs a Connect or desktop host"
        );
        let mut meta = Metadata::read(
            &self.run.control.root()?,
            export,
            self.app_json.as_deref(),
            false,
        )?;
        meta.window.title = meta.window.title.or(meta.name);
        let settings = work.path().join("window.json");
        save(&settings, &serde_json::to_value(&meta.window)?)?;
        let program = self.desktop_shell.clone().unwrap_or(
            std::env::current_exe()?
                .with_file_name(format!("ph-window{}", std::env::consts::EXE_SUFFIX)),
        );
        ensure!(
            self.run.check || program.is_file(),
            "build ph-window beside ph-rs or set --desktop-shell to its path"
        );
        let profile = self
            .run
            .control
            .base()?
            .join(".ph/window")
            .join(&export.host.name);
        Ok(WindowLaunch {
            program,
            settings,
            profile,
            probe: self.probe,
            capture: self.capture.clone(),
        })
    }
}

pub(crate) async fn wait(
    lease: &Lease,
    page: &str,
    window: Option<&WindowLaunch>,
    lost: Option<CancellationToken>,
    signal: impl Future<Output = Result<()>>,
) -> Result<()> {
    let lost = lost.unwrap_or_default();
    let stop = async {
        tokio::select! {
            _=lost.cancelled()=>anyhow::bail!(ph_runtime::LOST),
            result=signal=>result,
            _=lease.requested()=>Ok(())
        }
    };
    let Some(window) = window else {
        return stop.await;
    };
    let mut command = Command::new(&window.program);
    command
        .args(["--url", page, "--parent", "--window"])
        .arg(&window.settings)
        .arg("--data-dir")
        .arg(&window.profile)
        .stdin(Stdio::piped())
        .kill_on_drop(true);
    if window.probe {
        command.arg("--probe");
    }
    if let Some(path) = &window.capture {
        command.arg("--capture").arg(path);
    }
    let mut child = command.spawn().context("launch desktop window")?;
    // Child::wait normally closes stdin. Only close it when the host exits
    // so an abrupt parent death terminates the view as well.
    let input = child.stdin.take().context("missing parent channel")?;
    tokio::select! {
        result=child.wait()=>{
            let status=result?;
            ensure!(status.success(),"desktop shell exited with {status}");
            Ok(())
        },
        result=stop=>{
            drop(input);
            if tokio::time::timeout(Duration::from_secs(7),child.wait()).await.is_err(){
                child.kill().await?;
            }
            result
        }
    }
}

/// Only `build` uses the options under this heading.
pub const PACKAGING: &str = "Options for the verb build";

#[derive(Args)]
#[command(next_help_heading = PACKAGING)]
pub(super) struct Package {
    #[command(flatten)]
    platform: crate::bundle::Platform,
    /// Override hosts/<host>/app.json.
    #[arg(long)]
    app_json: Option<PathBuf>,
    /// Use Powerhouse's published Tauri shell and its complete app.json.
    #[arg(long)]
    tauri: bool,
    /// Pin a project-specific Tauri shell graph instead of the SDK lock.
    #[arg(long, requires = "tauri")]
    shell_lock: Option<PathBuf>,
    /// Sign updater artifacts from the configured Tauri environment.
    #[arg(long, requires = "tauri")]
    sign_updates: bool,
}
impl Package {
    pub fn build(&self, run: &Run, options: &crate::Options) -> Result<Value> {
        ensure!(
            !run.check && (run.port.is_none() || self.tauri),
            "--port needs --tauri for packaging. Check a host with ph-rs run HOST --check"
        );
        // The installed app starts with this verb, so it has those plugins.
        let (export, deployment, hidden) = run.load(Verb::Run, false)?;
        let built = self.package(run, options, export, deployment);
        built.map_err(|error| hidden.error(error))
    }
    fn package(
        &self,
        run: &Run,
        options: &crate::Options,
        export: Export,
        mut deployment: Deployment,
    ) -> Result<Value> {
        // An installer has only the packages of its options.
        let supplied = Supplied::read(options.shared.package.iter().cloned())?;
        run.supplied(&mut deployment, &supplied)?;
        let mut platform = self.platform.clone();
        ensure!(
            !self.sign_updates || platform.format.as_deref() != Some("wix"),
            "the updates of the Powerhouse shell have no MSI. Use --format nsis"
        );
        let root = run.control.root()?;
        let meta = Metadata::read(&root, &export, self.app_json.as_deref(), self.tauri)?;
        platform.name = platform.name.or(meta.name);
        platform.identifier = platform.identifier.or(meta.identifier);
        ensure!(
            platform.name.is_some() && platform.identifier.is_some(),
            "supply --name and --identifier or an app.json"
        );
        platform.icon = platform.icon.or(meta.icon);
        platform
            .output
            .get_or_insert(root.join("dist").join(&export.host.name));
        let work = tempfile::tempdir()?;
        let window = work.path().join("window.json");
        save(&window, &serde_json::to_value(&meta.window)?)?;
        let mut config = deployment
            .connect
            .as_ref()
            .context("expected a desktop or Connect host")?
            .clone();
        let sdk = crate::sdk::root(run.sdk.as_deref())?;
        let shell = if self.tauri {
            let file = self
                .app_json
                .clone()
                .unwrap_or_else(|| root.join("hosts").join(&export.host.name).join("app.json"));
            let shell = crate::bundle::Shell::read(
                &file,
                &root,
                &export,
                run.port,
                self.shell_lock.as_deref(),
                self.sign_updates,
            )?;
            ensure!(
                !shell.sign_in || deployment.switchboard.is_some(),
                "app.json signIn requires a desktop host with a local Switchboard"
            );
            config["rustDesktop"] = shell.policy();
            Some(shell)
        } else {
            None
        };
        let (site, bundle) = run.site(&config, &work, &options.shared.package)?;
        // An installed app has no settings of a deployment.
        run.same_servers(&bundle, Some(&config), &Value::Null)?;
        if let Some(shell) = &shell {
            shell.check_site(&bundle)?;
        }
        let services = deployment
            .switchboard
            .as_ref()
            .map(|server| -> Result<_> {
                let (settings, notices) = super::super::settled(server, &[])?;
                deployment.notices.extend(notices);
                let settings = settings.desktop_distribution()?;
                let path = work.path().join("services.json");
                save(&path, &serde_json::to_value(&settings)?)?;
                Ok(path)
            })
            .transpose()?;
        let packages = if services.is_some() {
            options.shared.package.as_slice()
        } else {
            &[]
        };
        let project = sdk.join("crates/ph-window");
        let files = work.path().join("files.json");
        save(&files, &serde_json::to_value(&meta.files)?)?;
        let installer = crate::bundle::Options {
            project,
            platform,
            connect: Some(site),
            window: Some(window),
            services,
            file_associations: Some(files),
        };
        let mut result =
            installer.build_with_shell(packages, options.shared.no_examples, shell.as_ref())?;
        result["notices"] = json!(deployment.notices);
        Ok(result)
    }
}
