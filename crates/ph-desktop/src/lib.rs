//! Embedded Powerhouse desktop with a native editor API.
pub use eframe::{self, egui};
pub use ph_sdk as sdk;
pub use smoke::capture as save_frame;
pub use smoke::drive_test_input;
#[doc(hidden)]
pub use smoke::{Step, Still};
pub mod account;
mod accounts;
mod catalog;
mod dialogs;
mod downloads;
mod editor;
/// The names that the editor of a new project uses. A test runs that editor.
#[cfg(all(test, feature = "embedded"))]
extern crate self as ph_desktop;
#[cfg(all(test, feature = "embedded"))]
mod models {
    pub mod note {
        pub const TYPE: &str = "test/note";
    }
}
mod editor_bridge;
mod editor_files;
mod external;
mod unused;
pub mod uploads;
#[doc(hidden)]
pub use editor_bridge::EditorQuery;
pub mod icons;
mod launch;
mod measure;
mod network;
mod online;
pub mod packages;
mod save;
pub use launch::{launch, resource_directory};
#[doc(hidden)]
pub use measure::Fill;
mod packet;
#[cfg(feature = "embedded")]
mod services;
mod session;
#[cfg(feature = "webview")]
pub mod window;
#[cfg(feature = "embedded")]
pub use {ph_switchboard as switchboard, services::GraphClient};
pub mod sharing;
mod shell;
mod smoke;
pub mod start;
mod switchboard_link;
pub mod theme;
#[cfg(test)]
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
mod web;
mod work;
pub mod workspace;
use anyhow::{Context, Result, ensure};
pub use editor::{Draft, Editor, EditorContext};
pub use ph_runtime::{self as runtime, Config};
use ph_sdk::CancellationToken;
pub use session::{Commands, Job, ModelInfo, Session, Ticket, Update};
use start::{Arrival, Instance};
use std::{collections::BTreeMap, path::PathBuf, sync::mpsc, time::Duration};
pub use workspace::{Command, Workspace};

/// What `interop/look.mjs` compares with Connect.
#[doc(hidden)]
pub struct Picture {
    pub file: PathBuf,
    pub look: theme::Look,
    /// The names of the drives in a new workspace.
    pub drives: Vec<String>,
    /// The folders and documents in them. `Drive/Folder/` is a folder, and
    /// `Drive/Folder/Name|lab/sprint` is a document of this model. A file
    /// `*.phd` in the place of the model is imported.
    pub entries: Vec<String>,
    /// The place to show: `settings`, or the name of a drive with the folders
    /// and the document below it, such as `Drive/Folder`. The start screen
    /// without it.
    pub page: Option<String>,
    /// What the person does before the picture.
    pub steps: Vec<Step>,
    pub pretend: Pretend,
}
/// States of a window that need a certain package, server or other program.
#[doc(hidden)]
#[derive(Clone, Debug, Default)]
pub struct Pretend {
    /// The installed version of a document type, or no model for it.
    pub models: Vec<(String, Option<u32>)>,
    pub without_editors: bool,
    /// The tabs for developers are on.
    pub developer: bool,
    /// The message of an editor that stopped.
    pub broken: Option<String>,
    /// The reactor is `lost`, or its store is `held` or `unusable`.
    pub connection: Option<String>,
    /// Open `drive-settings` or `delete-drive` for the open drive, or
    /// `no-access` or `newer`, which need a certain server or file, or
    /// `inspector`. `refused-drive`, `erased` and `newer-package` are the
    /// page, the message and the mark for what other programs did.
    pub dialog: Option<String>,
    /// The name and the address of a person who signed in.
    pub person: Option<(String, String)>,
}

type EditorFactory = Box<dyn Fn() -> Box<dyn Editor>>;

/// Native application composition. Construction and registration are
/// synchronous. The event loop must be started on the process main thread.
pub struct Desktop {
    #[cfg(feature = "embedded")]
    services: Option<services::Configure>,
    pub runtime: runtime::Builder,
    title: String,
    editors: BTreeMap<String, EditorFactory>,
    demo: bool,
    smoke: Option<PathBuf>,
    smoke_sharing: bool,
    smoke_export: Option<PathBuf>,
    measure: Option<Duration>,
    picture: Option<Picture>,
    hidden: bool,
    initial_size: [f32; 2],
    min_size: [f32; 2],
    /// The window asks where the documents go that the system opens.
    picks: bool,
    /// Each account has its own documents.
    accounts: bool,
    renown: String,
    files: Vec<PathBuf>,
}
impl Desktop {
    pub fn new(config: Config) -> Self {
        let mut runtime = runtime::Builder::new(config);
        // A person looks at one document for a long time, and each package has
        // a process with tens of megabytes.
        if let Some(node) = &mut runtime.loader.node {
            node.idle = Some(std::time::Duration::from_secs(60));
        }
        Self {
            #[cfg(feature = "embedded")]
            services: None,
            runtime,
            title: "Powerhouse".into(),
            editors: BTreeMap::new(),
            demo: false,
            smoke: None,
            smoke_sharing: false,
            smoke_export: None,
            measure: None,
            picture: None,
            hidden: false,
            initial_size: [1200., 780.],
            min_size: [720., 520.],
            picks: false,
            accounts: false,
            renown: ph_identity::RENOWN.into(),
            files: vec![],
        }
        .editor(editor::SprintEditor::default)
        .editor(editor::LedgerEditor::default)
        .editor(|| editor::FileEditor)
    }
    pub fn title(mut self, title: impl Into<String>) -> Self {
        self.title = title.into();
        self
    }
    /// The address of the Renown service for the sign-in with the browser. It
    /// needs `https`, except on this computer.
    pub fn renown(mut self, address: impl Into<String>) -> Self {
        self.renown = address.into();
        self
    }
    pub fn window_size(mut self, width: f32, height: f32) -> Self {
        self.initial_size = [width, height];
        self
    }
    /// Import these documents when the window is ready. The system starts an
    /// app with them for its file associations.
    pub fn open(mut self, files: impl IntoIterator<Item = PathBuf>) -> Self {
        self.files.extend(files);
        self
    }
    pub fn demo(mut self, enabled: bool) -> Self {
        self.demo = enabled;
        self
    }
    /// Add a Switchboard on the desktop's existing Reactor. The factory
    /// runs on open and whenever the user changes the active account.
    #[cfg(feature = "embedded")]
    pub fn embedded(
        mut self,
        configure: impl Fn(&runtime::Runtime) -> Result<switchboard::Builder> + Send + Sync + 'static,
    ) -> Self {
        self.services = Some(std::sync::Arc::new(configure));
        self
    }
    pub fn model(mut self, model: ph_model::Model) -> Result<Self> {
        self.runtime.registry.register(model)?;
        Ok(self)
    }
    pub fn editor<E: Editor>(mut self, create: impl Fn() -> E + 'static) -> Self {
        let name = create().document_type().to_owned();
        self.editors
            .insert(name, Box::new(move || Box::new(create())));
        self
    }
    pub fn smoke_test(mut self, path: PathBuf) -> Self {
        self.runtime.config = Config {
            packages: self.runtime.config.packages,
            ..Config::in_memory()
        };
        self.demo = true;
        self.smoke = Some(path);
        self
    }
    pub fn smoke_sharing(mut self) -> Self {
        self.smoke_sharing = true;
        self
    }
    pub fn smoke_export(mut self, folder: PathBuf) -> Self {
        self.smoke_export = Some(folder);
        self
    }
    /// Print the memory, the use of the processor and the times of the frames,
    /// with this time without input. Then close the window.
    #[doc(hidden)]
    pub fn measure(mut self, idle: Duration) -> Self {
        self.measure = Some(idle);
        self
    }
    /// Draw the start screen, store it as a PNG file and close the window.
    #[doc(hidden)]
    pub fn picture(mut self, picture: Picture) -> Self {
        self.picture = Some(picture);
        self
    }
    /// Keep the window outside of the screen, for a picture.
    #[doc(hidden)]
    pub fn hidden(mut self) -> Self {
        self.hidden = true;
        self
    }
    /// Store this without a window. The profile must be new.
    #[doc(hidden)]
    pub fn fill(mut self, fill: Fill) -> Result<()> {
        // A file waits for the disk after each document, and memory does not.
        let quick = std::sync::Arc::new(ph_store::MemoryStore::default());
        self.runtime = self.runtime.store(quick.clone());
        let config = self.runtime.config.clone();
        tokio::runtime::Runtime::new()?.block_on(async {
            let mut ws = Workspace::open(self.runtime.open().await?).await?;
            let filled = match fill {
                Fill::Drive(documents) => measure::fill(&mut ws, documents).await,
                Fill::History(operations) => measure::fill_history(&mut ws, operations).await,
            };
            filled.and(ws.close().await)?;
            let snapshot = ph_store::Store::export(&*quick).await?;
            Ok(config.database().await?.restore(snapshot).await?)
        })
    }
    #[cfg(feature = "embedded")]
    fn has_services(&self) -> bool {
        self.services.is_some()
    }
    #[cfg(not(feature = "embedded"))]
    fn has_services(&self) -> bool {
        false
    }
    pub fn run(mut self) -> Result<()> {
        let editors = std::mem::take(&mut self.editors);
        let smoke = self.smoke.take();
        let testing = smoke.is_some();
        let account = testing && !self.runtime.config.memory;
        let sharing = self.smoke_sharing;
        let export = self.smoke_export.take();
        let measure = self.measure.map(measure::Measure::new);
        let (tx, rx) = mpsc::channel();
        let config = &self.runtime.config;
        let temporary = config.memory.then(tempfile::tempdir).transpose()?;
        let folder = temporary.as_ref().map_or(&*config.data_dir, |t| t.path());
        let folder = std::path::absolute(folder)?.join("webview");
        let picture = self.picture.take();
        let still = picture
            .as_ref()
            .map(|picture| smoke::Still::new(picture.file.clone()).steps(picture.steps.clone()));
        let page = picture.as_ref().and_then(|picture| picture.page.clone());
        let pretend = picture.as_ref().map(|picture| picture.pretend.clone());
        let settings = page.as_deref() == Some("settings");
        self.min_size = [360., 480.];
        self.picks = true;
        // The data of the services belongs to the only store of their app.
        self.accounts = !self.has_services() && self.runtime.backend.is_none();
        self.run_window(
            async |ws| {
                // The page of the history reads what it shows.
                ws.include_history(false);
                let Some(picture) = picture else {
                    return Ok(());
                };
                ws.prefs.look = picture.look;
                ws.prefs.developer = picture.pretend.developer;
                let folders = fill(ws, &picture).await?;
                let place = picture.page.and_then(|page| folders.get(&page).cloned());
                if let Some(place) = place {
                    ws.prefs.drive = Some(place.drive);
                    ws.prefs.folder = place.folder;
                    ws.prefs.selected = place.document;
                }
                Ok(())
            },
            move |_, session| {
                let web = web::Editors::new(web::approved(&session.packages)?, folder);
                let mut shell = shell::Shell::new(
                    session,
                    editors,
                    web,
                    smoke.map(|p| smoke::Smoke::new(p, tx, account, sharing).export(export)),
                    measure,
                    still,
                );
                if settings {
                    shell.open_settings();
                }
                if let Some(pretend) = pretend {
                    shell.pretend(pretend);
                }
                Ok(Box::new(shell))
            },
        )?;
        if let Some(folder) = temporary {
            // The processes of WebView2 end a moment after the window.
            let gone = || std::fs::remove_dir_all(folder.path()).is_ok();
            let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !gone() && std::time::Instant::now() < end {
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        }
        if testing {
            rx.try_recv()
                .context("the native smoke test was interrupted")??;
        }
        Ok(())
    }
    /// Replace the entire Connect shell with an application-owned native UI.
    /// The same service owns SQLite, saved navigation, network retries and
    /// clean shutdown. Startup runs on Tokio while the system makes the window,
    /// which stays hidden until the first egui frame.
    /// If the profile already has a window, this shows it and returns.
    pub fn run_window(
        mut self,
        prepare: impl AsyncFnOnce(&mut Workspace) -> Result<()>,
        create: impl FnOnce(&eframe::CreationContext<'_>, Session) -> Result<Box<dyn eframe::App>>,
    ) -> Result<()> {
        if !self.has_services() {
            // One person reads and edits, and the store is a local file.
            let size = &mut self.runtime.config.record_cache_mb;
            size.get_or_insert(4);
        }
        let config = &self.runtime.config;
        ensure!(
            !config.stores_identity(),
            "node.identityStore \"store\" is for servers. The desktop app keeps its identity in files, so remove the setting"
        );
        let picks = self.picks;
        let opened = self.files.clone();
        let mut instance = if config.memory {
            Instance::alone(self.files)
        } else {
            config.directory()?;
            match Instance::claim(&config.data_dir, self.files)? {
                Some(instance) => instance,
                None => return Ok(()),
            }
        };
        let accounts = self.accounts && accounts::separate(&self.runtime.config);
        if accounts {
            accounts::follow(&mut self.runtime.config)?;
        }
        let mut profile = self.runtime.config.clone();
        start::open::watch();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(3)
            .enable_all()
            .build()?;
        let (runtime, renown) = (self.runtime, self.renown);
        let opening = Opening(rt.spawn(async move {
            let mut ws = Workspace::open(runtime.open().await?).await?;
            ws.accounts = accounts;
            ws.portal.address = renown;
            match session::Listed::read(&ws).await {
                Ok(listed) => Ok((ws, listed)),
                Err(error) => {
                    let _ = ws.close().await;
                    Err(error)
                }
            }
        }));
        // GTK needs to know before the window whether a package has an editor.
        #[cfg(all(feature = "webview", target_os = "linux"))]
        let ready = rt.block_on(opening.end())?;
        let viewport = egui::ViewportBuilder::default()
            .with_inner_size(self.initial_size)
            .with_min_inner_size(self.min_size)
            .with_title(&self.title);
        // The logo of egui would take the place of the icon in the bundle, and
        // macOS keeps it in memory with 8 MB.
        #[cfg(target_os = "macos")]
        let viewport = viewport.with_icon(egui::IconData::default());
        #[cfg(not(target_os = "macos"))]
        let viewport = viewport.with_icon(shell::icon());
        // Nobody looks at it, and the person at this computer can go on.
        let viewport = if self.hidden {
            let place = viewport.with_position([-20_000., 0.]);
            place.with_decorations(false).with_active(false)
        } else {
            viewport
        };
        let native = eframe::NativeOptions {
            viewport,
            #[cfg(all(feature = "webview", target_os = "macos"))]
            event_loop_builder: (self.hidden || self.measure.is_some()).then(web::in_background),
            ..Default::default()
        };
        #[cfg(all(feature = "webview", target_os = "linux"))]
        let native = match web::linux_options(native, &ready.0.runtime.manager) {
            Ok(options) => options,
            Err(error) => {
                let _ = rt.block_on(ready.0.close());
                return Err(error);
            }
        };
        #[cfg(all(feature = "webview", target_os = "linux"))]
        let opening = Opening(rt.spawn(async { Ok(ready) }));
        let mut opening = Some(opening);
        let mut failed = None;
        let mut actor = None;
        let closed = CancellationToken::new();
        let result = eframe::run_native(
            &self.title,
            native,
            Box::new(|cc| {
                theme::configure(&cc.egui_ctx);
                let started = rt.block_on(async {
                    let opening = opening.take().context("the window came twice")?;
                    let (mut ws, listed) = opening.end().await?;
                    let start = async {
                        #[cfg(feature = "embedded")]
                        if let Some(services) = self.services {
                            ws.host.configure = Some(services);
                            ws.mount_services().await?;
                        }
                        if self.demo {
                            ws.demo().await?;
                        }
                        prepare(&mut ws).await?;
                        listed.start(&ws).await
                    }
                    .await;
                    match start {
                        Ok(initial) => Ok((ws, initial)),
                        Err(error) => {
                            let _ = ws.close().await;
                            Err(error)
                        }
                    }
                });
                let (workspace, initial) = match started {
                    Ok(started) => started,
                    Err(error) => {
                        failed = Some(error);
                        return Err("the start failed".into());
                    }
                };
                initial.look().apply(&cc.egui_ctx);
                rt.spawn_blocking(launch::clean);
                let stop = ph_runtime::shutdown_signal();
                rt.spawn(close_on_request(stop, cc.egui_ctx.clone(), closed.clone()));
                let (mut session, task) =
                    session::launch(rt.handle(), workspace, initial, cc.egui_ctx.clone());
                actor = Some((task, session.commands.clone()));
                let commands = session.commands.clone();
                let (offer, offers) = mpsc::channel();
                session.offers = offers;
                let window = cc.egui_ctx.clone();
                instance.show(cc.egui_ctx.clone(), move |arrival| {
                    let Arrival::Files(files) = arrival else {
                        return;
                    };
                    for path in files.take() {
                        if picks {
                            let _ = offer.send(path);
                        } else {
                            commands.send(Command::Import(path));
                        }
                    }
                    window.request_repaint();
                });
                create(cc, session).map_err(Into::into)
            }),
        );
        // Nobody waited for the store if the system made no window.
        if let Some(opening) = opening {
            match rt.block_on(opening.end()) {
                Ok((workspace, _)) => drop(rt.block_on(workspace.close())),
                Err(error) => failed = Some(error),
            }
        }
        closed.cancel();
        instance.close();
        let mut commands = None;
        let ended = match actor {
            Some((task, last)) => {
                last.send(Command::Close);
                commands = Some(last);
                rt.block_on(task).map_err(Into::into).flatten()
            }
            None => Ok(()),
        };
        let is_now = |shown| commands.is_none_or(|commands| commands.is_now(shown));
        // The person can have changed the account since the start.
        let followed = if accounts {
            accounts::follow(&mut profile)
        } else {
            Ok(())
        };
        let cleared = followed.and_then(|()| rt.block_on(start::clear(&profile, is_now)));
        // A thread that waits for a name server or a file cannot be stopped.
        rt.shutdown_timeout(Duration::from_millis(200));
        drop(instance);
        if let Some(error) = failed {
            return Err(error);
        }
        cleared?;
        // The person asked for a new start, also after a store that was lost.
        if start::reload(&opened)? {
            return Ok(());
        }
        ended?;
        result.map_err(|e| anyhow::anyhow!("desktop event loop: {e}"))
    }
}

/// The store opens while the main thread makes the window.
struct Opening(tokio::task::JoinHandle<Result<(Workspace, session::Listed)>>);
impl Opening {
    async fn end(self) -> Result<(Workspace, session::Listed)> {
        self.0.await?
    }
}

#[derive(Clone)]
struct Place {
    drive: ph_sdk::DocumentKey,
    folder: Option<String>,
    document: Option<ph_sdk::DocumentKey>,
}
/// What is at each path of a picture.
type Places = std::collections::BTreeMap<String, Place>;
async fn add(ws: &Workspace, places: &mut Places, entry: &str) -> Result<()> {
    let client = &ws.runtime.client;
    let (path, model) = match entry.split_once('|') {
        Some((path, model)) => (path, Some(model)),
        None => (entry.trim_end_matches('/'), None),
    };
    let (above, name) = path.rsplit_once('/').context("an entry needs a drive")?;
    let place = places.get(above);
    let mut place = place.with_context(|| format!("no {above}"))?.clone();
    let space = client.drive(&place.drive);
    let folder = place.folder.as_deref();
    match model {
        Some(file) if file.ends_with(".phd") => {
            let doc = client.import_bytes(&std::fs::read(file)?).await?.document;
            space.put(&doc, folder).await?;
            place.document = Some(doc.key());
        }
        Some(model) => {
            let doc = space.create(model, name, folder).await?;
            place.document = Some(doc.key());
        }
        None => place.folder = Some(space.mkdir(name, folder).await?.id),
    }
    places.insert(path.into(), place);
    Ok(())
}
/// Create what a picture shows.
async fn fill(ws: &Workspace, picture: &Picture) -> Result<Places> {
    let client = &ws.runtime.client;
    let mut places = Places::new();
    for name in &picture.drives {
        let drive = client.create_named(ph_drive::DRIVE, name).await?;
        let place = Place {
            drive: drive.key(),
            folder: None,
            document: None,
        };
        places.insert(name.clone(), place);
        // The drives are in the order of their last changes, so each one gets
        // its content before the next one is there.
        let own = |entry: &&String| {
            let rest = entry.strip_prefix(name.as_str());
            rest.is_some_and(|rest| rest.starts_with('/')) && !entry.ends_with(".phd")
        };
        for entry in picture.entries.iter().filter(own) {
            add(ws, &mut places, entry).await?;
        }
    }
    // In Connect somebody drops the files on a drive that is there.
    for entry in picture.entries.iter().filter(|e| e.ends_with(".phd")) {
        add(ws, &mut places, entry).await?;
    }
    Ok(places)
}

/// Ctrl+C and `ph-rs stop` close the window as a person does, so that the
/// session saves its state. A minimized or covered window draws no frame, but
/// it takes this command.
async fn close_on_request(
    stop: impl Future<Output = Result<()>>,
    window: egui::Context,
    closed: CancellationToken,
) {
    if stop.await.is_err() {
        return;
    }
    window.send_viewport_cmd_to(egui::ViewportId::ROOT, egui::ViewportCommand::Close);
    window.request_repaint();
    tokio::select! {
        () = closed.cancelled() => (),
        () = tokio::time::sleep(Duration::from_secs(10)) => {
            eprintln!("The window did not close in 10 seconds, so the app ends now");
            tracing::error!("the window did not close in 10 seconds");
            std::process::exit(1);
        }
    }
}
