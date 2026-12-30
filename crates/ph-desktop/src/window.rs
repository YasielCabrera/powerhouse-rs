//! Host a locally served Connect site in the OS browser engine.
//!
//! The page gets the same network, storage, worker and credential interfaces
//! that it uses in a browser. The only native command is
//! `phDesktop.openExternal`, which opens a web page in the system browser.
use crate::{
    egui, external,
    start::{self, Arrival, Instance, Offer, Raised},
    theme,
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use ph_sdk::CancellationToken;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    cell::{OnceCell, RefCell},
    collections::VecDeque,
    path::{Path, PathBuf},
    rc::{Rc, Weak},
    sync::mpsc,
    time::{Duration, Instant},
};
use url::Url;
use wry::{
    NewWindowResponse, Rect, WebContext, WebView, WebViewBuilder,
    dpi::{LogicalPosition, LogicalSize},
};

pub use ph_host::window::Window;

mod download;
use download::Downloads;

/// Optional acceptance run. Invoked explicitly against an isolated profile.
/// A normal session has no probe script. A run never opens the browser or a
/// dialog of the system. It prints each such request to stdout as JSON, and
/// the page receives it as a `ph-probe` event.
#[derive(Default, Debug)]
pub struct Probe {
    pub create: Option<String>,
    pub read: Option<String>,
    pub capture: Option<PathBuf>,
    /// The body of an async function that uses Connect. The report has its
    /// result.
    pub script: Option<String>,
    /// The folder that the user selects in each save dialog. Without it, the
    /// user cancels.
    pub save: Option<PathBuf>,
}

/// What the window reports about the browser and the files of the user.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Opened(String),
    Saved(PathBuf),
    Cancelled(String),
    /// A message for the user.
    Failed(String),
    /// Another start asked for this window.
    Raised(Raised),
    /// The number of frames until now, for a test.
    Frames(u64),
    /// The page can take documents now.
    Ready,
    /// A document for the page, or why the page does not get it.
    Document(Result<Document, String>),
}
impl Event {
    /// What a test sees of the event.
    fn to_json(&self) -> Option<Value> {
        Some(match self {
            Self::Opened(url) => json!({"opened":url}),
            Self::Saved(path) => json!({"saved":path}),
            Self::Cancelled(name) => json!({"cancelled":name}),
            Self::Failed(message) => json!({"message":message}),
            Self::Raised(Raised { focused, minimized }) => {
                json!({"raised":{"focused":focused,"minimized":minimized}})
            }
            Self::Frames(count) => json!({"frames":count}),
            Self::Document(Ok(document)) => json!({"document":document.name}),
            Self::Document(Err(message)) => json!({"message":message}),
            Self::Ready => return None,
        })
    }
}
#[derive(Clone)]
struct Events {
    context: egui::Context,
    sender: mpsc::Sender<Event>,
}
impl Events {
    fn new(context: egui::Context) -> (Self, mpsc::Receiver<Event>) {
        let (sender, events) = mpsc::channel();
        (Self { context, sender }, events)
    }
    fn send(&self, event: Event) {
        let _ = self.sender.send(event);
        self.wake();
    }
    fn wake(&self) {
        self.context.request_repaint();
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Document {
    name: String,
    /// Milliseconds since 1970. Connect compares it to find a file that the
    /// person opens two times.
    modified: u128,
    parts: Vec<String>,
}
impl Document {
    fn read(path: &Path) -> Result<Self> {
        start::open::check(path)?;
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let bytes = std::fs::read(path).with_context(|| format!("cannot read {name}"))?;
        let modified = std::fs::metadata(path)?.modified()?;
        // An empty file has one part too.
        let mut parts: Vec<_> = bytes.chunks(3 << 20).map(|b| BASE64.encode(b)).collect();
        if parts.is_empty() {
            parts.push(String::new());
        }
        Ok(Self {
            name: name.into(),
            modified: modified
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
            parts,
        })
    }
    fn send(&self, view: &WebView) -> Result<()> {
        let last = self.parts.len() - 1;
        for (number, part) in self.parts.iter().enumerate() {
            let end = if number == last {
                format!(",{},{}", json!(self.name), self.modified)
            } else {
                String::new()
            };
            view.evaluate_script(&format!("__phDesktopFile(\"{part}\"{end})"))?;
        }
        Ok(())
    }
}

/// The messages of `bridge.js`. The host acts on no other one.
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Call {
    Open {
        token: String,
        id: String,
        open: String,
    },
    Files {
        token: String,
        #[serde(rename = "files")]
        _files: bool,
    },
}
impl Call {
    fn token(&self) -> &str {
        match self {
            Self::Open { token, .. } | Self::Files { token, .. } => token,
        }
    }
}
fn open_external(address: &str, probe: bool, events: &Events) -> Result<()> {
    let result = external::permit(address).and_then(|url| {
        if probe {
            events.send(Event::Opened(url.into()));
            return Ok(());
        }
        let events = events.clone();
        external::browse(&url, move || {
            let message = "The system browser did not open the page";
            events.send(Event::Failed(message.into()));
        })
    });
    if let Err(error) = &result {
        let shown: String = address.chars().take(120).collect();
        events.send(Event::Failed(format!("{error:#}: {shown}")));
    }
    result
}

pub struct WebWindow {
    /// The first page. The files of the site are next to it.
    pub url: String,
    pub profile: PathBuf,
    pub settings: Window,
    pub probe: Option<Probe>,
}

fn origin(address: &str) -> Result<url::Origin> {
    let url = Url::parse(address)?;
    ensure!(
        url.scheme() == "http"
            && url.username().is_empty()
            && url.password().is_none()
            && url.host_str() == Some("127.0.0.1")
            && url.port_or_known_default().is_some_and(|p| p > 0),
        "expected a local Connect server on http://127.0.0.1"
    );
    Ok(url.origin())
}

/// Whether the window follows this address. WebKitGTK also asks about each
/// download, without saying that it is one, and Connect exports from `blob:`.
/// It refuses by itself to show a page from `data:`.
fn stays(address: &str, site: &url::Origin) -> bool {
    let inside = |address: &str| origin(address).is_ok_and(|o| o == *site);
    let made_by_page = |address: &str| {
        address.starts_with("data:") || address.strip_prefix("blob:").is_some_and(inside)
    };
    inside(address) || cfg!(target_os = "linux") && made_by_page(address)
}

impl WebWindow {
    // The WKWebView storage partition holds the encrypted signing key. A
    // private file holds its wrapping key. The origin, including the port,
    // is part of the profile so an unrelated application cannot reuse it.
    #[cfg(target_os = "macos")]
    fn native_worker(&self) -> Result<String> {
        use zeroize::Zeroizing;
        let local = origin(&self.url)?.ascii_serialization();
        let name = format!("{}.key", ph_packages::sha256(local.as_bytes()));
        let path = self.profile.join(name);
        let file = ph_identity::LockedFile::acquire(&path)?;
        let bytes = match file.read(32)? {
            Some(bytes) => {
                ensure!(bytes.len() == 32, "invalid profile wrapping key");
                bytes
            }
            None => {
                let mut bytes = Zeroizing::new(vec![0u8; 32]);
                getrandom::fill(&mut bytes)
                    .map_err(|e| anyhow::anyhow!("create profile key: {e}"))?;
                file.write(&bytes)?;
                bytes
            }
        };
        let worker = Url::parse(&self.url)?.join("__reactor_worker__/key-worker.js")?;
        let literal = Zeroizing::new(serde_json::to_string(bytes.as_slice())?);
        Ok(include_str!("window/profile.js")
            .replace("__PH_ORIGIN__", &serde_json::to_string(&local)?)
            .replace("__PH_WORKER__", &serde_json::to_string(worker.as_str())?)
            .replace("__PH_PROFILE__", &literal))
    }
    /// Run on the main thread. Cancelling `stop` closes the window, also when
    /// it is minimized, and returns control to the caller so the embedded
    /// services can drain. A task on `runtime` waits for that. A later start of
    /// the same `instance` brings the window to the front.
    pub fn run(
        mut self,
        runtime: &tokio::runtime::Handle,
        stop: CancellationToken,
        instance: Option<&Instance>,
    ) -> Result<Option<Value>> {
        self.settings.validate()?;
        origin(&self.url)?;
        if let Some(probe) = &self.probe {
            ensure!(
                probe.create.is_none() || probe.read.is_none(),
                "choose one probe action"
            );
            #[cfg(not(target_os = "macos"))]
            ensure!(probe.capture.is_none(), "webview capture requires macOS");
        }
        ph_identity::private::create_folder(&self.profile)?;
        self.profile = dunce::canonicalize(&self.profile)?;
        let settings = &self.settings;
        let title = settings
            .title
            .clone()
            .unwrap_or_else(|| "Powerhouse Connect".into());
        let options = eframe::NativeOptions {
            viewport: egui::ViewportBuilder::default()
                .with_title(&title)
                .with_inner_size([settings.width as f32, settings.height as f32])
                .with_min_inner_size([
                    settings.min_width.unwrap_or(1) as f32,
                    settings.min_height.unwrap_or(1) as f32,
                ])
                .with_resizable(settings.resizable),
            ..Default::default()
        };
        #[cfg(target_os = "linux")]
        let options = crate::web::linux_webview(options)?;
        let checking = self.probe.is_some();
        start::open::watch();
        // The stop came while the services started.
        if stop.is_cancelled() {
            return Ok(None);
        }
        let (tx, rx) = mpsc::channel();
        let closed = CancellationToken::new();
        let _closed = closed.clone().drop_guard();
        let (request, exits) = (stop.clone(), closed.clone());
        eframe::run_native(
            &title,
            options,
            Box::new(move |cc| {
                let (events, received) = Events::new(cc.egui_ctx.clone());
                let request = async move {
                    request.cancelled().await;
                    Ok(())
                };
                runtime.spawn(crate::close_on_request(
                    request,
                    cc.egui_ctx.clone(),
                    closed,
                ));
                let (offer, offers) = mpsc::channel();
                if let Some(instance) = instance {
                    let events = events.clone();
                    instance.show(cc.egui_ctx.clone(), move |arrival| match arrival {
                        Arrival::Files(files) => {
                            let _ = offer.send(files);
                            events.wake();
                        }
                        Arrival::Raised(raised) => events.send(Event::Raised(raised)),
                    });
                }
                Ok(Box::new(Shell {
                    downloads: Rc::new(RefCell::new(Downloads::new(events.clone())?)),
                    events,
                    received,
                    offers,
                    notice: None,
                    ready: false,
                    files: VecDeque::new(),
                    reading: false,
                    config: self,
                    result: Some(tx),
                    closed: exits,
                    minimized: false,
                    child: None,
                    started: Instant::now(),
                    reply: None,
                    #[cfg(target_os = "macos")]
                    capture: None,
                }))
            }),
        )
        .map_err(|e| anyhow::anyhow!("desktop window: {e}"))?;
        match rx.try_recv() {
            Ok(result) => result,
            // The missing report shows that somebody stopped the test.
            Err(_) if checking && !stop.is_cancelled() => {
                bail!("window closed before Connect became ready")
            }
            Err(_) => Ok(None),
        }
    }
}

// Drop the child before its owning web context.
struct Child {
    view: Rc<WebView>,
    _context: WebContext,
    bounds: Rect,
    replies: mpsc::Receiver<String>,
}
struct Shell {
    config: WebWindow,
    result: Option<mpsc::Sender<Result<Option<Value>>>>,
    closed: CancellationToken,
    minimized: bool,
    child: Option<Child>,
    downloads: Rc<RefCell<Downloads>>,
    events: Events,
    received: mpsc::Receiver<Event>,
    offers: mpsc::Receiver<Offer>,
    /// A failure that the user has not closed yet.
    notice: Option<String>,
    /// The page takes documents. Until then they wait here.
    ready: bool,
    files: VecDeque<PathBuf>,
    reading: bool,
    started: Instant,
    reply: Option<(Instant, Value)>,
    #[cfg(target_os = "macos")]
    capture: Option<mpsc::Receiver<Result<crate::smoke::Overlay>>>,
}
impl Shell {
    fn open(&self, frame: &eframe::Frame, bounds: Rect) -> Result<Child> {
        #[cfg(target_os = "linux")]
        crate::web::init_gtk()?;
        let allowed = origin(&self.config.url)?;
        let site = allowed.clone();
        let started = self.downloads.clone();
        let ended = self.downloads.clone();
        let mut context = WebContext::new(Some(self.config.profile.clone()));
        let builder = WebViewBuilder::new_with_web_context(&mut context)
            .with_url(&self.config.url)
            // A shared worker may be serving other windows and document
            // synchronization must continue when this window is occluded.
            .with_background_throttling(wry::BackgroundThrottlingPolicy::Disabled)
            .with_devtools(false)
            .with_bounds(bounds)
            .with_navigation_handler(move |address| stays(&address, &allowed))
            .with_new_window_req_handler(|_, _| NewWindowResponse::Deny)
            .with_download_started_handler(move |address, path| {
                started.borrow_mut().start(address, path);
                true
            })
            .with_download_completed_handler(move |address, _, success| {
                ended.borrow_mut().end(&address, success);
            });
        #[cfg(target_os = "macos")]
        let builder = {
            use wry::WebViewBuilderExtDarwin;
            let key = ph_packages::sha256(self.config.profile.as_os_str().as_encoded_bytes());
            builder
                .with_data_store_identifier(uuid::Uuid::parse_str(&key[..32])?.into_bytes())
                .with_initialization_script_for_main_only(self.config.native_worker()?, true)
                .with_on_web_content_process_terminate_handler(|| {
                    eprintln!("WebKit content process stopped");
                    tracing::error!("the WebKit content process stopped");
                })
        };
        // Some systems report the address of the window for a message from a
        // frame. Only the script in the top frame knows the token.
        let token = uuid::Uuid::new_v4().to_string();
        let bridge = include_str!("window/bridge.js")
            .replace(
                "__PH_ORIGIN__",
                &serde_json::to_string(&site.ascii_serialization())?,
            )
            .replace("__PH_TOKEN__", &serde_json::to_string(&token)?);
        let (tx, replies) = mpsc::sync_channel(1);
        let probe = self.config.probe.is_some();
        let events = self.events.clone();
        let page = Rc::new(OnceCell::<Weak<WebView>>::new());
        let caller = page.clone();
        let builder = builder
            .with_initialization_script_for_main_only(bridge, true)
            .with_ipc_handler(move |message| {
                // The longest address, with each character escaped, fits.
                if message.body().len() > 65536
                    || !origin(&message.uri().to_string()).is_ok_and(|o| o == site)
                {
                    return;
                }
                let call = serde_json::from_str::<Call>(message.body());
                let Some(call) = call.ok().filter(|call| call.token() == token) else {
                    let report = serde_json::from_str::<Value>(message.body());
                    let Some(report) = report.ok().filter(|_| probe) else {
                        return;
                    };
                    if report["ready"].is_boolean() {
                        let _ = tx.try_send(message.into_body());
                        events.wake();
                    } else if report["frames"] == true {
                        let frames = events.context.cumulative_frame_nr();
                        events.send(Event::Frames(frames));
                    } else if report["minimize"] == true {
                        let minimize = egui::ViewportCommand::Minimized(true);
                        events.context.send_viewport_cmd(minimize);
                    }
                    #[cfg(target_os = "macos")]
                    if let Some(path) = report["finder"].as_str()
                        && let Err(error) = start::open::send(&[path.into()])
                    {
                        events.send(Event::Failed(format!("{error:#}")));
                    }
                    return;
                };
                let Call::Open { id, open, .. } = call else {
                    events.send(Event::Ready);
                    return;
                };
                // Answer now. A window behind the browser gets no new frames.
                let error = open_external(&open, probe, &events)
                    .err()
                    .map(|e| format!("{e:#}"));
                if let Some(view) = caller.get().and_then(Weak::upgrade) {
                    let _ = view.evaluate_script(&format!(
                        "__phDesktopReply({},{})",
                        json!(id),
                        json!(error)
                    ));
                }
            });
        let builder = if let Some(probe) = self.config.probe.as_ref() {
            let args = json!({"create":probe.create,"read":probe.read});
            let script = include_str!("window/probe.js")
                .replace("__PH_WINDOW_OPTIONS__", &args.to_string())
                .replace("__PH_SCRIPT__", probe.script.as_deref().unwrap_or_default());
            builder.with_initialization_script_for_main_only(script, true)
        } else {
            builder
        };
        let view = Rc::new(builder.build_as_child(frame)?);
        let _ = page.set(Rc::downgrade(&view));
        view.set_visible(true)?;
        view.focus()?;
        Ok(Child {
            view,
            bounds,
            _context: context,
            replies,
        })
    }

    /// The browser child covers the window, so keep a strip free for a message.
    /// This needs no dialog, which a system can fail to show.
    fn show_notice(&mut self, ui: &mut egui::Ui) -> f32 {
        const HEIGHT: f32 = 58.;
        let Some(message) = &self.notice else {
            return 0.;
        };
        let mut close = false;
        egui::Panel::bottom("notice")
            .exact_size(HEIGHT)
            .resizable(false)
            .frame(
                egui::Frame::new()
                    .fill(theme::WHITE)
                    .inner_margin(egui::Margin::symmetric(16, 10)),
            )
            .show(ui, |ui| {
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    close = theme::secondary(ui, "Close").clicked();
                    ui.with_layout(egui::Layout::left_to_right(egui::Align::Center), |ui| {
                        let message = theme::text(message, 14., theme::Tokens::of(ui).destructive);
                        ui.add(egui::Label::new(message).wrap());
                    });
                });
            });
        if close {
            self.notice = None;
            ui.ctx().request_repaint();
        }
        HEIGHT
    }

    fn tick(&mut self, ui: &mut egui::Ui, frame: &eframe::Frame) -> Result<Option<Value>> {
        let ctx = &ui.ctx().clone();
        let rect = ctx.viewport_rect();
        let notice = self.show_notice(ui);
        let zoom = ctx.zoom_factor() as f64;
        let bounds = Rect {
            position: LogicalPosition::new(0., 0.).into(),
            size: LogicalSize::new(
                rect.width().max(1.) as f64 * zoom,
                (rect.height() - notice).max(1.) as f64 * zoom,
            )
            .into(),
        };
        if self.child.is_none() {
            // eframe displays its parent window after the first frame.
            if ctx.cumulative_frame_nr() == 0 {
                ctx.request_repaint();
                return Ok(None);
            }
            self.child = Some(self.open(frame, bounds)?);
            ctx.request_repaint();
        }
        let child = self.child.as_mut().context("missing browser child")?;
        if child.bounds != bounds {
            child.view.set_bounds(bounds)?;
            child.bounds = bounds;
            // GTK does this in its next turn.
            ctx.request_repaint();
        }
        self.downloads
            .borrow_mut()
            .step(|name| match &self.config.probe {
                Some(probe) => {
                    let answer = probe.save.as_ref().map(|folder| folder.join(name));
                    Box::pin(std::future::ready(Ok(answer)))
                }
                None => download::dialog(name, frame),
            });
        while let Ok(event) = self.received.try_recv() {
            if self.config.probe.is_some()
                && let Some(report) = event.to_json()
            {
                println!("{report}");
                child.view.evaluate_script(&format!(
                    "dispatchEvent(new CustomEvent('ph-probe',{{detail:{report}}}))"
                ))?;
            }
            match &event {
                Event::Ready => self.ready = true,
                Event::Document(document) => {
                    self.reading = false;
                    if let Ok(document) = document {
                        document.send(&child.view)?;
                    }
                }
                _ => {}
            }
            if let Event::Failed(message) | Event::Document(Err(message)) = event {
                eprintln!("{message}");
                // The message can have the name of a document.
                tracing::warn!("the window shows a message about a page or a file");
                self.notice = Some(message);
                ctx.request_repaint();
            }
        }
        if self.ready
            && !self.reading
            && let Some(path) = self.files.pop_front()
        {
            // One at a time, because each of them can have 64 MiB.
            self.reading = true;
            let events = self.events.clone();
            std::thread::spawn(move || {
                let document = Document::read(&path).map_err(|e| format!("{e:#}"));
                events.send(Event::Document(document));
            });
        }
        // Whoever has something for the window wakes it, so it needs no timer.
        let Some(probe) = &self.config.probe else {
            return Ok(None);
        };
        let left = Duration::from_secs(90).saturating_sub(self.started.elapsed());
        ensure!(
            !left.is_zero(),
            "Connect did not become ready within 90 seconds"
        );
        ctx.request_repaint_after(left);
        if self.reply.is_none()
            && let Ok(message) = child.replies.try_recv()
        {
            let report: Value = serde_json::from_str(&message)?;
            ensure!(
                report["ready"] == true,
                "Connect probe failed: {}",
                report["error"]
            );
            if probe.read.is_some() || probe.create.is_some() {
                ensure!(
                    report["id"].as_str().is_some_and(|s| !s.is_empty()),
                    "no document id"
                );
            }
            self.reply = Some((Instant::now(), report));
        }
        let Some((at, report)) = &self.reply else {
            return Ok(None);
        };
        let left = Duration::from_millis(850).saturating_sub(at.elapsed());
        if !left.is_zero() {
            ctx.request_repaint_after(left);
            return Ok(None);
        }
        #[cfg(target_os = "macos")]
        if let Some(path) = &probe.capture {
            let receiver = match &self.capture {
                Some(r) => r,
                None => self.capture.insert(crate::smoke::snapshot(
                    &child.view,
                    rect,
                    ctx.pixels_per_point(),
                )?),
            };
            match receiver.try_recv() {
                Ok(result) => result?.save(path)?,
                Err(mpsc::TryRecvError::Empty) => {
                    ctx.request_repaint_after(Duration::from_millis(40));
                    return Ok(None);
                }
                Err(mpsc::TryRecvError::Disconnected) => bail!("webview capture failed"),
            }
        }
        Ok(Some(report.clone()))
    }
}
impl eframe::App for Shell {
    /// This also runs for a window that shows no frames.
    fn logic(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        // The page of a minimized window goes on with its messages.
        #[cfg(target_os = "linux")]
        if self.child.is_some() {
            crate::web::pump_gtk(ctx);
        }
        if self.config.probe.is_some() {
            let minimized = ctx.input(|i| i.viewport().minimized == Some(true));
            // A minimized window draws no frame that prints events.
            if minimized && !self.minimized {
                println!("{}", json!({"minimized":true}));
            }
            self.minimized = minimized;
        }
        // A window that closes leaves each offer to the program that made it.
        if self.result.is_some() && !ctx.input(|i| i.viewport().close_requested()) {
            self.files
                .extend(self.offers.try_iter().flat_map(Offer::take));
        }
    }
    fn ui(&mut self, ui: &mut egui::Ui, frame: &mut eframe::Frame) {
        // eframe draws once more before it closes the window. That frame must
        // not open a page or a dialog.
        if ui.input(|i| i.viewport().close_requested()) {
            return;
        }
        if self.result.is_some() {
            let result = match self.tick(ui, frame) {
                Ok(None) => return,
                result => result,
            };
            if let Some(tx) = self.result.take() {
                let _ = tx.send(result);
            }
        }
        self.child.take();
        ui.ctx().send_viewport_cmd(egui::ViewportCommand::Close);
    }
    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        // The copy to a slow disk can need longer than a stop waits for a window.
        self.closed.cancel();
        self.downloads.borrow_mut().close();
        while let Ok(event) = self.received.try_recv() {
            if let Event::Failed(message) = event {
                eprintln!("{message}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn web_window_only_admits_its_own_loopback_origin() {
        let base = origin("http://127.0.0.1:3211").unwrap();
        assert_eq!(base, origin("http://127.0.0.1:3211/d/doc").unwrap());
        assert_ne!(base, origin("http://127.0.0.1:3212").unwrap());
        for invalid in [
            "data:text/html,lol",
            "file:///tmp/site",
            "https://powerhouse.io",
            "http://localhost:3211",
            "http://x@127.0.0.1:3211",
            "http://127.0.0.1:0",
        ] {
            assert!(origin(invalid).is_err());
        }
    }
}
