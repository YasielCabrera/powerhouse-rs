//! Trusted editor bundles run in a child webview. Everything crossing the
//! bridge is scoped to the document displayed when the view was created.
use crate::{Commands, egui, workspace::Snapshot};
use anyhow::{Context, Result, ensure};
use ph_runtime::Packages;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
pub(crate) struct Source {
    id: String,
    label: String,
    script: Arc<str>,
}
/// What a page asks of the app, mostly with a button of the toolbar that a
/// package editor draws itself. The app does the work, because the page has no
/// files, no network and no other pages.
#[derive(Clone, Debug, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Request {
    Undo(String),
    Redo(String),
    /// The document has a new name, and its drive gets it too.
    Rename,
    /// Only the document that the page shows.
    Download(String),
    History,
    Switchboard,
    Upgrade,
    Close,
    Toast {
        text: String,
        error: bool,
    },
    /// The keys for undo or redo, when the editor does not use them itself.
    Keys {
        redo: bool,
    },
}
type Sources = BTreeMap<String, Vec<Source>>;

// Wry embeds a Gtk widget into the X11 child window. GTK and winit must
// select the same display backend. Native-only workspaces can use Wayland.
#[cfg(all(feature = "webview", target_os = "linux"))]
pub(crate) fn linux_options(
    mut native: eframe::NativeOptions,
    manager: &ph_runtime::PackageManager,
) -> Result<eframe::NativeOptions> {
    let edits = |package: &ph_packages::VerifiedPackage| {
        let mut parts = package.extensions.iter();
        parts.any(|item| item.kind == "editor")
    };
    // The person can install these while the window is open.
    let offered = manager.offered().into_iter();
    let mut offered = offered.filter_map(|item| manager.approved(&item.package.name));
    let runs = manager.packages().iter().any(|package| edits(package));
    if runs || x11() && offered.any(|package| edits(&package)) {
        native = linux_webview(native)?;
    }
    Ok(native)
}

/// Do not take the keyboard from the app that the person uses.
#[cfg(all(feature = "webview", target_os = "macos"))]
pub(crate) fn in_background() -> eframe::EventLoopBuilderHook {
    use winit::platform::macos::{ActivationPolicy, EventLoopBuilderExtMacOS as _};
    Box::new(|builder| {
        builder
            .with_activation_policy(ActivationPolicy::Accessory)
            .with_activate_ignoring_other_apps(false);
    })
}
#[cfg(all(feature = "webview", target_os = "linux"))]
fn x11() -> bool {
    std::env::var_os("DISPLAY").is_some_and(|display| !display.is_empty())
}
#[cfg(all(feature = "webview", target_os = "linux"))]
pub(crate) fn linux_webview(mut native: eframe::NativeOptions) -> Result<eframe::NativeOptions> {
    use winit::platform::x11::EventLoopBuilderExtX11;
    ensure!(x11(), "WebKit editors require an X11 or XWayland display");
    native.event_loop_builder = Some(Box::new(|builder| {
        builder.with_x11();
    }));
    Ok(native)
}

#[cfg(all(feature = "webview", target_os = "linux"))]
pub(crate) fn init_gtk() -> Result<()> {
    // Wait for the parent GL window before initializing GTK. The
    // reverse order lets winit intercept GDK's X11 error traps.
    use gtk::prelude::DisplayExtManual;
    if !gtk::is_initialized() {
        gtk::gdk::set_allowed_backends("x11");
        gtk::init().context("initialize GTK for the package editor")?;
    }
    ensure!(
        gtk::is_initialized_main_thread()
            && gtk::gdk::Display::default().is_some_and(|display| display.backend().is_x11()),
        "initialize GTK on the main thread using X11 or XWayland"
    );
    Ok(())
}
#[cfg(all(feature = "webview", target_os = "linux"))]
pub(crate) fn pump_gtk(ctx: &egui::Context) {
    use std::{
        cell::Cell,
        time::{Duration, Instant},
    };
    thread_local! {
        static WORKED: Cell<Option<Instant>> = const { Cell::new(None) };
    }
    // Keep WebKit's IPC and input responsive while egui is idle.
    // Bound each turn so a busy page cannot starve the shell.
    for _ in 0..64 {
        if !gtk::events_pending() {
            break;
        }
        gtk::main_iteration_do(false);
        WORKED.set(Some(Instant::now()));
    }
    // Each turn also draws the window, so a page that does nothing gets fewer.
    // The first key, click or scroll after a pause can then wait for 100 ms.
    let works = |at: Instant| at.elapsed() < Duration::from_millis(250);
    let pause = if WORKED.get().is_some_and(works) {
        16
    } else {
        100
    };
    ctx.request_repaint_after(Duration::from_millis(pause));
}
/// The version of the web view, if this build uses one and it is there.
pub(crate) fn version() -> Option<&'static str> {
    #[cfg(feature = "webview")]
    {
        static VERSION: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
        VERSION
            .get_or_init(|| wry::webview_version().ok())
            .as_deref()
    }
    #[cfg(not(feature = "webview"))]
    None
}
pub(crate) fn approved(packages: &Packages) -> Result<Sources> {
    let mut sources = Sources::new();
    for package in packages {
        for item in package
            .extensions
            .iter()
            .filter(|item| item.kind == "editor")
        {
            ensure!(
                cfg!(all(
                    feature = "webview",
                    any(
                        target_os = "macos",
                        target_os = "windows",
                        target_os = "linux"
                    )
                )),
                "This build requires a native editor. Enable webview on macOS, Windows or Linux with X11 to use a React editor."
            );
            let types = item.options["documentTypes"]
                .as_array()
                .filter(|v| !v.is_empty())
                .context("editor needs documentTypes")?;
            let path = item
                .path
                .strip_prefix(package.directory())?
                .to_str()
                .context("non UTF-8 editor path")?
                .replace('\\', "/");
            let source: Arc<str> = std::str::from_utf8(&package.bytes(&path)?)?.into();
            ensure!(!source.trim().is_empty(), "editor script is empty");
            for ty in types {
                let id = ty
                    .as_str()
                    .filter(|t| !t.trim().is_empty())
                    .context("invalid document type")?;
                let entry = sources.entry(id.into()).or_default();
                let selector = crate::editor_bridge::id(&package.name, item);
                ensure!(
                    !entry.iter().any(|s| s.id == selector),
                    "duplicate web editor for {id}"
                );
                let name = item.options["editorId"].as_str().unwrap_or(&item.export);
                entry.push(Source {
                    id: selector,
                    label: format!("{name} · {}", package.name),
                    script: source.clone(),
                });
            }
        }
    }
    Ok(sources)
}
pub(crate) struct Editors {
    sources: Sources,
    pub rect: Option<egui::Rect>,
    /// The editor that stopped, and why. It starts again with the next
    /// document or the next choice of an editor.
    failed: Option<(ph_sdk::DocumentKey, u64, String)>,
    pub(crate) requests: Vec<Request>,
    #[cfg(all(
        feature = "webview",
        any(target_os = "macos", target_os = "windows", target_os = "linux")
    ))]
    current: Option<native::Child>,
    #[cfg_attr(not(all(windows, feature = "webview")), expect(dead_code))]
    folder: PathBuf,
}
impl Editors {
    /// A package with an editor for this type, for a window without a display.
    #[cfg(test)]
    pub(crate) fn add_for_test(&mut self, ty: &str) {
        let source = Source {
            id: "test".into(),
            label: "Test".into(),
            script: "0".into(),
        };
        self.sources.insert(ty.into(), vec![source]);
    }
    /// WebView2 writes to FOLDER, an absolute path. Its own choice is a folder
    /// next to the program, where a user of an app for all users cannot write.
    /// Otherwise, that folder also stays there after a removal of the app.
    pub fn new(sources: Sources, folder: PathBuf) -> Self {
        Self {
            sources,
            folder,
            rect: None,
            failed: None,
            requests: vec![],
            #[cfg(all(
                feature = "webview",
                any(target_os = "macos", target_os = "windows", target_os = "linux")
            ))]
            current: None,
        }
    }
    /// Use the editors of other packages from now on. An open one stays when its
    /// script is the same.
    pub fn replace(&mut self, sources: Sources) {
        self.sources = sources;
        self.failed = None;
    }
    pub fn handles(&self, id: &str) -> bool {
        self.sources.contains_key(id)
    }
    fn active(&self, ty: &str, prefs: &crate::workspace::Preferences) -> Option<&Source> {
        let entries = self.sources.get(ty)?;
        let id = |source: &Source| source.id.clone();
        let place = crate::editor_bridge::choice(entries.iter().map(id), prefs.editors.get(ty))?;
        entries.get(place)
    }
    /// Whether an editor of a package shows this document.
    pub fn shows(&self, doc: &ph_sdk::Document, prefs: &crate::workspace::Preferences) -> bool {
        let source = self.active(&doc.header.document_type, prefs);
        source.is_some_and(|source| !source.script.is_empty())
    }
    /// The document types with an editor of a package.
    pub fn types(&self) -> impl Iterator<Item = &String> {
        self.sources.keys()
    }
    /// The editors of packages for a type, and the one that shows it.
    pub fn choices(
        &self,
        ty: &str,
        prefs: &crate::workspace::Preferences,
    ) -> (Option<String>, Vec<(Option<String>, String)>) {
        let sources = self.sources.get(ty).into_iter().flatten();
        let items = sources.map(|source| (Some(source.id.clone()), source.label.clone()));
        let active = self.active(ty, prefs).map(|source| source.id.clone());
        (active, items.collect())
    }
    /// Show the message instead of the editor of this document.
    pub fn fail(&mut self, data: &Snapshot, message: String) {
        let key = data.selected.as_ref().map(ph_sdk::Document::key);
        self.failed = key.map(|key| (key, data.prefs.editor_epoch, message));
        #[cfg(all(
            feature = "webview",
            any(target_os = "macos", target_os = "windows", target_os = "linux")
        ))]
        {
            self.current = None;
        }
    }
    /// What the person did since the last frame in the toolbar of an editor.
    pub fn requests(&mut self) -> Vec<Request> {
        std::mem::take(&mut self.requests)
    }
    pub fn failure(&self) -> Option<&str> {
        self.failed.as_ref().map(|(.., message)| message.as_str())
    }
    /// Forget an editor that stopped when another one can start.
    pub fn follow(&mut self, data: &Snapshot) {
        let key = data.selected.as_ref().map(ph_sdk::Document::key);
        let epoch = data.prefs.editor_epoch;
        self.failed
            .take_if(|(failed, then, _)| Some(&*failed) != key.as_ref() || *then != epoch);
    }
    #[cfg(not(all(
        feature = "webview",
        any(target_os = "macos", target_os = "windows", target_os = "linux")
    )))]
    pub fn present(
        &mut self,
        _: &eframe::Frame,
        _: &egui::Context,
        _: &Arc<Snapshot>,
        _: &Commands,
        _: bool,
    ) -> Result<()> {
        Ok(())
    }
    #[cfg(not(all(
        feature = "webview",
        any(target_os = "macos", target_os = "windows", target_os = "linux")
    )))]
    pub(crate) fn press(&self, _: bool) -> Result<()> {
        Ok(())
    }
}
#[cfg(all(
    feature = "webview",
    any(target_os = "macos", target_os = "windows", target_os = "linux")
))]
mod native {
    use super::*;
    use crate::Command;
    use base64::{Engine, engine::general_purpose::STANDARD};
    use ph_sdk::{Action, DocumentKey};
    use serde::Deserialize;
    use serde_json::{Value, json};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    use wry::{
        NewWindowResponse, Rect, WebView, WebViewBuilder,
        dpi::{LogicalPosition, LogicalSize},
    };

    const BOOT: &str = concat!(
        r#"<!doctype html><html><head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; base-uri 'none'; form-action 'none'; frame-src 'none'; object-src 'none'; connect-src 'none'">
<style>body{margin:0;background:#fcfcfc;color:#404446;font:15px system-ui}*{box-sizing:border-box}input,button{font:inherit}</style>
</head><body><div id="root"></div><script>
"#,
        include_str!("../js/page.js"),
        "</script></body></html>"
    );

    #[derive(Deserialize)]
    #[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
    enum Message {
        Boot,
        Ready,
        Error { message: String },
        Dispatch { id: u32, actions: Vec<Value> },
        Query { id: u32, query: crate::EditorQuery },
        Host { request: Request },
    }
    /// The address of the page above, and no other. WebView2 loads a text as an
    /// address with the whole text in it.
    fn starts(url: &str) -> bool {
        let text = url.strip_prefix("data:text/html;charset=utf-8;base64,");
        url.is_empty()
            || url == "about:blank"
            || text.is_some_and(|text| STANDARD.decode(text).is_ok_and(|t| t == BOOT.as_bytes()))
    }
    fn action(value: Value) -> Result<Action> {
        let kind = value["type"].as_str().context("missing action type")?;
        let scope = value["scope"].as_str().unwrap_or(ph_sdk::GLOBAL);
        // The bridge cannot delegate identity, permissions or ownership. Document
        // management and access changes use the host's explicit controls.
        ensure!(!crate::editor_bridge::reserved(scope), "reserved scope");
        let mut action = Action::scoped(scope, kind, value["input"].clone());
        if let Some(id) = value["id"].as_str() {
            action.id = id.into();
        }
        if let Some(t) = value["timestampUtcMs"].as_str() {
            action.timestamp_utc_ms = t.into();
        }
        action.validate()?;
        Ok(action)
    }
    pub(super) struct Child {
        key: DocumentKey,
        epoch: u64,
        view: WebView,
        inbox: mpsc::Receiver<String>,
        pending: BTreeMap<u32, mpsc::Receiver<Value>>,
        rect: Rect,
        ready: bool,
        booted: bool,
        started: Instant,
        visible: bool,
        sent: Option<std::sync::Weak<Snapshot>>,
        requests: Vec<Request>,
    }
    impl Child {
        fn open(
            frame: &eframe::Frame,
            ctx: &egui::Context,
            key: DocumentKey,
            epoch: u64,
            rect: Rect,
            #[cfg(windows)] folder: PathBuf,
        ) -> Result<Self> {
            #[cfg(target_os = "linux")]
            super::init_gtk()?;
            let (tx, inbox) = mpsc::sync_channel(64);
            let ctx = ctx.clone();
            #[cfg(windows)]
            let mut context = wry::WebContext::new(Some(folder));
            #[cfg(windows)]
            let builder = WebViewBuilder::new_with_web_context(&mut context);
            #[cfg(not(windows))]
            let builder = WebViewBuilder::new();
            let view = builder
                .with_incognito(true)
                .with_devtools(false)
                .with_navigation_handler(|url| starts(&url))
                .with_new_window_req_handler(|_, _| NewWindowResponse::Deny)
                .with_ipc_handler(move |request| {
                    let body = request.into_body();
                    if body.len() <= 1024 * 1024 {
                        let _ = tx.try_send(body);
                        ctx.request_repaint();
                    }
                })
                .with_bounds(rect)
                .with_html(BOOT)
                .build_as_child(frame)?;
            Ok(Self {
                key,
                epoch,
                view,
                inbox,
                pending: BTreeMap::new(),
                rect,
                ready: false,
                booted: false,
                started: Instant::now(),
                visible: true,
                sent: None,
                requests: vec![],
            })
        }
        fn tick(
            &mut self,
            source: &str,
            ctx: &egui::Context,
            commands: &Commands,
            snapshot: &Arc<Snapshot>,
        ) -> Result<()> {
            while let Ok(input) = self.inbox.try_recv() {
                match serde_json::from_str(&input)? {
                    Message::Boot if !self.booted => {
                        self.booted = true;
                        let source = serde_json::to_string(source)?;
                        self.run(&format!(
                            "let s=document.createElement('script');s.textContent={source};document.head.append(s)"
                        ))?;
                    }
                    Message::Ready if self.booted => {
                        self.ready = true;
                    }
                    Message::Error { message } => anyhow::bail!("{message}"),
                    Message::Host { request }
                        if self.ready && self.visible && self.requests.len() < 64 =>
                    {
                        self.requests.push(request);
                    }
                    msg @ (Message::Dispatch { id, .. } | Message::Query { id, .. }) => {
                        let send = || -> Result<_> {
                            ensure!(self.ready && self.visible, "editor not active");
                            ensure!(
                                !self.pending.contains_key(&id) && self.pending.len() < 64,
                                "too many pending edits"
                            );
                            let (tx, rx) = mpsc::channel();
                            let command = match msg {
                                Message::Query { query, .. } => {
                                    Command::EditorRead(self.key.clone(), self.epoch, query, tx)
                                }
                                Message::Dispatch { actions, .. } => {
                                    ensure!(
                                        (1..=256).contains(&actions.len()),
                                        "invalid edit group"
                                    );
                                    let actions =
                                        actions.into_iter().map(action).collect::<Result<_>>()?;
                                    Command::Dispatch(self.key.clone(), self.epoch, actions, tx)
                                }
                                _ => unreachable!(),
                            };
                            ensure!(commands.send(command), "workspace closed");
                            Ok(rx)
                        };
                        match send() {
                            Ok(rx) => {
                                self.pending.insert(id, rx);
                            }
                            Err(error) => self.reply(id, json!({"error":error.to_string()}))?,
                        }
                    }
                    _ => {}
                }
            }
            let mut replies = vec![];
            self.pending.retain(|&id, rx| match rx.try_recv() {
                Ok(v) => {
                    replies.push((id, v));
                    false
                }
                Err(mpsc::TryRecvError::Empty) => true,
                Err(_) => {
                    replies.push((id, json!({"error":"Workspace closed"})));
                    false
                }
            });
            for (id, v) in replies {
                self.reply(id, v)?;
            }
            if self.ready {
                let view = Arc::downgrade(snapshot);
                if self.sent.as_ref().is_none_or(|sent| !sent.ptr_eq(&view)) {
                    let packet = snapshot
                        .editor_context
                        .as_ref()
                        .context("editor permission disappeared")?;
                    let encoded = serde_json::to_string(&packet.to_string())?;
                    self.run(&format!("window.powerhouse.render(JSON.parse({encoded}))"))?;
                    self.sent = Some(view);
                }
            } else {
                ensure!(
                    self.started.elapsed() < Duration::from_secs(20),
                    "web editor startup timed out"
                );
            }
            if !self.ready || !self.pending.is_empty() {
                ctx.request_repaint_after(Duration::from_millis(40));
            }
            Ok(())
        }
        fn reply(&self, id: u32, result: Value) -> Result<()> {
            self.run(&format!(
                "window.powerhouse.reply({id},JSON.parse({}))",
                serde_json::to_string(&result.to_string())?
            ))
        }
        /// Run CODE with the rules of the page. WebView2 permits `eval` during
        /// a direct call. Zod sees that, and its later `eval` is refused.
        fn run(&self, code: &str) -> Result<()> {
            let code = format!("setTimeout(()=>{{{code}}})");
            Ok(self.view.evaluate_script(&code)?)
        }
    }
    impl Editors {
        /// Press the keys for undo or redo in the page, for a test of the app.
        pub(crate) fn press(&self, redo: bool) -> Result<()> {
            let child = self.current.as_ref().context("no editor is open")?;
            child.run(&format!(
                "let mac=navigator.userAgent.includes('Mac');document.body.dispatchEvent(new KeyboardEvent('keydown',{{key:'z',code:'KeyZ',metaKey:mac,ctrlKey:!mac,shiftKey:{redo},bubbles:true,cancelable:true}}))"
            ))
        }
        #[cfg(target_os = "macos")]
        pub(crate) fn capture_child(
            &self,
            scale: f32,
        ) -> Result<mpsc::Receiver<Result<crate::smoke::Overlay>>> {
            let child = self
                .current
                .as_ref()
                .filter(|c| c.visible && c.ready)
                .context("editor is not visible")?;
            crate::smoke::snapshot(
                &child.view,
                self.rect.context("missing editor rect")?,
                scale,
            )
        }
        pub fn present(
            &mut self,
            frame: &eframe::Frame,
            ctx: &egui::Context,
            snapshot: &Arc<Snapshot>,
            commands: &Commands,
            modal: bool,
        ) -> Result<()> {
            if self.failed.is_some() {
                return Ok(());
            }
            let Some(doc) = snapshot.selected.as_ref() else {
                self.current = None;
                return Ok(());
            };
            let key = doc.key();
            let epoch = snapshot.prefs.editor_epoch;
            if self
                .current
                .as_ref()
                .is_some_and(|c| c.key != key || c.epoch != epoch)
            {
                self.current = None;
            }
            let Some(source) = self
                .active(&doc.header.document_type, &snapshot.prefs)
                .map(|s| s.script.clone())
            else {
                self.current = None;
                return Ok(());
            };
            let visible = self
                .rect
                .filter(|r| !modal && r.width() > 8. && r.height() > 8.);
            if let Some(rect) = visible {
                let zoom = ctx.zoom_factor() as f64;
                let bounds = Rect {
                    position: LogicalPosition::new(
                        rect.left() as f64 * zoom,
                        rect.top() as f64 * zoom,
                    )
                    .into(),
                    size: LogicalSize::new(rect.width() as f64 * zoom, rect.height() as f64 * zoom)
                        .into(),
                };
                let child = match self.current.as_mut() {
                    Some(c) => c,
                    None => self.current.insert(Child::open(
                        frame,
                        ctx,
                        key,
                        epoch,
                        bounds,
                        #[cfg(windows)]
                        self.folder.clone(),
                    )?),
                };
                if child.rect != bounds {
                    child.view.set_bounds(bounds)?;
                    child.rect = bounds;
                }
                if !child.visible {
                    child.view.set_visible(true)?;
                    child.visible = true;
                }
            } else if let Some(child) = self.current.as_mut()
                && child.visible
            {
                child.view.set_visible(false)?;
                child.visible = false;
            }
            if let Some(child) = &mut self.current {
                #[cfg(target_os = "linux")]
                super::pump_gtk(ctx);
                child.tick(&source, ctx, commands, snapshot)?;
                self.requests.append(&mut child.requests);
            }
            Ok(())
        }
    }
    #[cfg(test)]
    mod tests {
        use super::*;
        #[test]
        fn editor_opens_its_own_page_only() {
            let page = |text| {
                format!(
                    "data:text/html;charset=utf-8;base64,{}",
                    STANDARD.encode(text)
                )
            };
            assert!(starts("about:blank") && starts(&page(BOOT)));
            let other = page("<script>location='https://example.org'</script>");
            for url in [
                "https://example.org",
                "data:text/html,",
                "file:///C:/",
                &other,
            ] {
                assert!(!starts(url), "{url}");
            }
        }
        #[test]
        fn the_page_and_the_app_agree_on_the_keys() {
            let message = r#"{"type":"host","request":{"keys":{"redo":true}}}"#;
            let request = Request::Keys { redo: true };
            let read = serde_json::from_str(message);
            assert!(matches!(read, Ok(Message::Host { request: r }) if r == request));
        }
        #[test]
        fn editor_cannot_send_ownership_or_signer() {
            assert!(action(json!({"scope":"auth","type":"GRANT","input":{}})).is_err());
            let a=action(json!({"type":"SET_GOAL","input":{"goal":"Test"},"context":{"signer":{"app":{"key":"other"}}}})).unwrap();
            assert!(a.context.is_none());
        }
    }
}
