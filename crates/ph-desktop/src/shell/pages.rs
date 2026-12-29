//! The window without a display: what a person can reach in it, and with
//! which names for assistive technology.
use super::*;
use crate::egui::{
    accesskit::{self, Role as Kind},
    text::LayoutJob,
};
use crate::{
    Config, Workspace,
    session::Start,
    uploads::{Change, Stage},
};
use anyhow::{Context as _, Result};
use serde_json::json;

mod account;
mod connection;
mod dialogs;
mod document;
mod gate;
mod inspector;
mod settings;

struct Window {
    runtime: tokio::runtime::Runtime,
    ctx: Context,
    shell: Shell,
    end: tokio::task::JoinHandle<Result<()>>,
    size: Vec2,
    /// The last text for the clipboard.
    copied: Option<String>,
    unheard: Option<std::sync::mpsc::Receiver<Update>>,
}
#[derive(Clone, Debug)]
struct Widget {
    id: accesskit::NodeId,
    name: String,
    rect: accesskit::Rect,
    focused: bool,
}
impl Widget {
    fn center(&self) -> Pos2 {
        let accesskit::Rect { x0, y0, x1, y1 } = self.rect;
        pos2((x0 + x1) as f32 / 2., (y0 + y1) as f32 / 2.)
    }
}
impl Window {
    fn open(size: Vec2, prepare: impl AsyncFnOnce(&mut Workspace) -> Result<()>) -> Result<Self> {
        Self::with(size, ph_runtime::Builder::new(Config::in_memory()), prepare)
    }
    fn with(
        size: Vec2,
        builder: ph_runtime::Builder,
        prepare: impl AsyncFnOnce(&mut Workspace) -> Result<()>,
    ) -> Result<Self> {
        let runtime = tokio::runtime::Runtime::new()?;
        let (ws, start) = runtime.block_on(async {
            let mut ws = Workspace::open(builder.open().await?).await?;
            prepare(&mut ws).await?;
            let start = Start::read(&ws).await?;
            anyhow::Ok((ws, start))
        })?;
        let ctx = Context::default();
        crate::theme::configure(&ctx);
        ctx.enable_accesskit();
        let (session, end) = crate::session::launch(runtime.handle(), ws, start, ctx.clone());
        let folder = std::env::temp_dir();
        let web = crate::web::Editors::new(crate::web::approved(&session.packages)?, folder);
        Ok(Self {
            shell: Shell::new(session, BTreeMap::new(), web, None, None, None),
            runtime,
            ctx,
            end,
            size,
            copied: None,
            unheard: None,
        })
    }
    /// Show this in place of the real data, which can still be on its way.
    fn show(&mut self, data: Snapshot) {
        let updates = &mut self.shell.session.updates;
        let real = std::mem::replace(updates, std::sync::mpsc::channel().1);
        // Without a listener, the session would end.
        self.unheard.get_or_insert(real);
        self.shell.data = Arc::new(data);
    }
    /// Send this in place of the session, after [`Self::show`].
    fn tell(&mut self, update: Update) -> Result<()> {
        let (sender, updates) = std::sync::mpsc::channel();
        sender.send(update)?;
        self.shell.session.updates = updates;
        self.frame(vec![]);
        Ok(())
    }
    /// Draw one frame. The answer has all controls in the order of the window.
    fn frame(&mut self, events: Vec<Event>) -> Vec<Widget> {
        let input = RawInput {
            screen_rect: Some(Rect::from_min_size(Pos2::ZERO, self.size)),
            events,
            focused: true,
            ..Default::default()
        };
        let shell = &mut self.shell;
        let mut output = self.ctx.run_ui(input, |ui| {
            shell.updates();
            shell.shortcuts(ui.ctx());
            shell.window(ui);
            shell.above(ui.ctx());
        });
        output.textures_delta.clear();
        for command in &output.platform_output.commands {
            if let OutputCommand::CopyText(text) = command {
                self.copied = Some(text.clone());
            }
        }
        let update = output.platform_output.accesskit_update.unwrap();
        let control = |kind| {
            matches!(
                kind,
                Kind::Button
                    | Kind::RadioButton
                    | Kind::TextInput
                    | Kind::MenuItem
                    | Kind::ComboBox
                    | Kind::Tab
                    | Kind::Switch
                    | Kind::CheckBox
            )
        };
        let nodes: BTreeMap<_, _> = update.nodes.iter().map(|(id, node)| (*id, node)).collect();
        let mut widgets = vec![];
        let mut rest: Vec<_> = update.tree.iter().map(|tree| tree.root).collect();
        while let Some(id) = rest.pop() {
            let Some(node) = nodes.get(&id) else { continue };
            rest.extend(node.children().iter().rev());
            if control(node.role()) {
                widgets.push(Widget {
                    id,
                    name: node.label().unwrap_or_default().to_owned(),
                    rect: node.bounds().unwrap_or_default(),
                    focused: id == update.focus,
                });
            }
        }
        widgets
    }
    fn press(&mut self, key: Key) -> Vec<Widget> {
        self.press_with(Modifiers::NONE, key)
    }
    fn press_with(&mut self, modifiers: Modifiers, key: Key) -> Vec<Widget> {
        let event = |pressed| Event::Key {
            key,
            physical_key: None,
            pressed,
            repeat: false,
            modifiers,
        };
        self.frame(vec![event(true), event(false)]);
        self.frame(vec![])
    }
    /// Go to a control with only the keyboard and use it.
    fn choose(&mut self, name: &str) -> Result<()> {
        for _ in 0..100 {
            let widgets = self.press(Key::Tab);
            if widgets.iter().any(|w| w.focused && w.name == name) {
                self.press(Key::Enter);
                return Ok(());
            }
        }
        anyhow::bail!("no way to {name} with the keyboard")
    }
    /// Click the control with this name.
    fn click(&mut self, name: &str) -> Result<()> {
        // What the control belongs to can still be on its way.
        let end = Instant::now() + Duration::from_secs(20);
        while !self.click_now(name) {
            let widgets = self.frame(vec![]);
            anyhow::ensure!(Instant::now() < end, "no {name}: {:?}", names(&widgets));
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
    /// The same, but false if the window does not have it now.
    fn click_now(&mut self, name: &str) -> bool {
        let widgets = self.frame(vec![]);
        let Some(found) = widgets.iter().rev().find(|w| w.name == name) else {
            return false;
        };
        let at = found.center();
        self.point(at, Some(true));
        self.point(at, Some(false));
        self.frame(vec![]);
        true
    }
    /// Use a control as a screen reader does it.
    fn activate(&mut self, target: &Widget) {
        let request = accesskit::ActionRequest {
            action: accesskit::Action::Click,
            target_tree: accesskit::TreeId::ROOT,
            target_node: target.id,
            data: None,
        };
        self.frame(vec![Event::AccessKitActionRequest(request)]);
        self.frame(vec![]);
    }
    /// Move the pointer, and press or let go its button.
    fn point(&mut self, pos: Pos2, pressed: Option<bool>) -> Vec<Widget> {
        let button = pressed.map(|pressed| Event::PointerButton {
            pos,
            button: PointerButton::Primary,
            pressed,
            modifiers: Modifiers::NONE,
        });
        let events = [Some(Event::PointerMoved(pos)), button];
        self.frame(events.into_iter().flatten().collect())
    }
    fn place(&mut self, name: &str) -> Pos2 {
        let widgets = self.frame(vec![]);
        // The strip can have the same name before the page.
        widgets.iter().rfind(|w| w.name == name).unwrap().center()
    }
    fn write(&mut self, text: &str) {
        self.frame(vec![Event::Text(text.into())]);
    }
    fn until(&mut self, what: &str, is: impl Fn(&Shell) -> bool) -> Result<Vec<Widget>> {
        let end = Instant::now() + Duration::from_secs(20);
        while Instant::now() < end {
            let widgets = self.frame(vec![]);
            if is(&self.shell) {
                return Ok(widgets);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        anyhow::bail!("{what} did not happen")
    }
    fn close(self) -> Result<()> {
        self.shell.send(Command::Close);
        self.runtime.block_on(self.end)?
    }
}
fn names(widgets: &[Widget]) -> Vec<&str> {
    widgets.iter().map(|w| w.name.as_str()).collect()
}
/// The words that are drawn on the page.
fn words(window: &mut Window) -> String {
    let input = RawInput {
        screen_rect: Some(Rect::from_min_size(Pos2::ZERO, window.size)),
        focused: true,
        ..Default::default()
    };
    let shell = &mut window.shell;
    let mut output = window.ctx.run_ui(input, |ui| {
        shell.updates();
        shell.window(ui);
        shell.above(ui.ctx());
    });
    output.textures_delta.clear();
    let mut words = vec![];
    fn collect(shape: &Shape, words: &mut Vec<String>) {
        match shape {
            Shape::Text(text) => {
                let job: &LayoutJob = &text.galley.job;
                words.push(job.text.clone());
            }
            Shape::Vec(shapes) => shapes.iter().for_each(|shape| collect(shape, words)),
            _ => (),
        }
    }
    for shape in &output.shapes {
        collect(&shape.shape, &mut words);
    }
    words.join("\n")
}
fn wait_for(window: &mut Window, what: &str) -> Result<String> {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let words = words(window);
        if words.contains(what) {
            return Ok(words);
        }
        anyhow::ensure!(Instant::now() < end, "no {what}: {words}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

const WIDE: Vec2 = vec2(1200., 780.);

async fn two_drives(ws: &mut Workspace) -> Result<()> {
    let client = ws.runtime.client.clone();
    // The newest drive is the first one, and this is not the order of the names.
    for name in ["Archive", "Studio"] {
        client.create_named(ph_drive::DRIVE, name).await?;
    }
    let loose = client.create_named(ph_examples::SPRINT, "Loose plan");
    loose.await.map(drop)
}

#[test]
fn the_start_screen_works_with_the_keyboard_and_has_names() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    let widgets = window.frame(vec![]);
    let drives = ["Studio", "Archive", "Create New Drive"];
    let footer = ["Home", "Open Account", "Settings"];
    assert_eq!(names(&widgets), [drives, footer, drives].concat());
    window.choose("Archive")?;
    window.until("the drive", |shell| shell.page() == Page::Drive)?;
    let drive = window.shell.data.prefs.drive.clone();
    assert_eq!(drive, Some(window.shell.data.drives[1].key.clone()));
    window.choose("Home")?;
    window.until("the start screen", |shell| shell.page() == Page::Home)?;
    window.choose("Create New Drive")?;
    assert!(window.shell.dialog.is_some());
    window.close()
}

/// The search and the documents outside of a drive had a place in the wide
/// sidebar of earlier versions.
#[test]
fn a_tooltip_opens_at_the_keyboard_focus_until_the_person_uses_the_control() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    let tip = |window: &mut Window| words(window).matches("Studio").count();
    let before = tip(&mut window);
    let focused = |widgets: &[Widget]| widgets.iter().any(|w| w.focused && w.name == "Studio");
    while !focused(&window.press(Key::Tab)) {}
    assert_eq!(tip(&mut window), before + 1);
    window.press(Key::Enter);
    window.until("the drive", |shell| shell.page() == Page::Drive)?;
    assert_eq!(tip(&mut window), 1, "only the path has the name");
    window.close()
}
#[test]
fn a_click_on_the_edge_of_a_field_starts_to_write() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    window.click("Create New Drive")?;
    let widgets = window.frame(vec![]);
    let field = widgets.iter().find(|w| w.name == "Drive name");
    let field = field.context("no field")?;
    // The text of the field starts after an edge of 16 pixels.
    let edge = pos2(field.rect.x0 as f32 - 8., field.center().y);
    window.point(pos2(600., 700.), None);
    let writes = |widgets: &[Widget]| {
        let mut fields = widgets.iter().filter(|w| w.name == "Drive name");
        fields.any(|w| w.focused)
    };
    assert!(!writes(&window.press(Key::Tab)));
    window.point(edge, None);
    window.point(edge, Some(true));
    window.point(edge, Some(false));
    assert!(writes(&window.frame(vec![])));
    window.close()
}
#[test]
fn the_settings_have_all_documents_and_the_theme() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    window.choose("Settings")?;
    assert_eq!(window.shell.page(), Page::Settings);
    window.choose("All documents")?;
    let widgets = window.frame(vec![]);
    let all = names(&widgets);
    for name in ["All documents", "Sync", "Light", "Dark", "System"] {
        assert!(all.contains(&name), "{name}: {all:?}");
    }
    window.shell.search = "loose".into();
    let widgets = window.frame(vec![]);
    let list = names(&widgets);
    assert!(!list.contains(&"Actions for Studio"), "{list:?}");
    window.choose("Loose plan")?;
    window.until("the document", |shell| shell.page() == Page::Document)?;
    // The settings close to the place below them.
    window.choose("Settings")?;
    window.press(Key::Escape);
    assert_eq!(window.shell.page(), Page::Document);
    window.close()
}

#[test]
fn the_rail_is_below_the_page_in_a_narrow_window() -> Result<()> {
    let mut window = Window::open(vec2(480., 700.), two_drives)?;
    let widgets = window.frame(vec![]);
    let rail = &widgets[..6];
    let place = |w: &Widget| (w.rect.x0, w.rect.y0, w.rect.x1, w.rect.y1);
    assert_eq!(place(&rail[1]), (56., 636., 112., 700.));
    // Connect has the same places.
    assert_eq!(place(&rail[3]), (358., 656., 382., 680.));
    assert_eq!(place(&rail[4]), (394., 644., 436., 686.));
    assert_eq!(place(&rail[5]), (448., 656., 472., 680.));
    window.size = WIDE;
    window.frame(vec![]);
    let widgets = window.frame(vec![]);
    assert_eq!(place(&widgets[1]), (0., 64., 58., 128.));
    assert_eq!(place(&widgets[3]), (17., 632., 41., 656.));
    assert_eq!(place(&widgets[4]), (8., 680., 50., 722.));
    assert_eq!(place(&widgets[5]), (17., 740., 41., 764.));
    window.close()
}

/// A quiet window must not draw, and the gradient is calculated only once.
#[test]
fn the_start_screen_asks_for_no_frame() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    for _ in 0..5 {
        window.frame(vec![]);
    }
    let input = RawInput {
        screen_rect: Some(Rect::from_min_size(Pos2::ZERO, WIDE)),
        ..Default::default()
    };
    let shell = &mut window.shell;
    let mut output = window.ctx.run_ui(input, |ui| shell.window(ui));
    output.textures_delta.clear();
    let viewport = output
        .viewport_output
        .values()
        .next()
        .context("no window")?;
    assert_eq!(viewport.repaint_delay, Duration::MAX);
    window.close()
}

async fn a_drive(ws: &mut Workspace) -> Result<()> {
    let client = ws.runtime.client.clone();
    let drive = client.create_named(ph_drive::DRIVE, "Studio").await?;
    let space = client.drive(&drive.key());
    let reports = space.mkdir("Reports", None).await?;
    space.mkdir("Archive", None).await?;
    for (name, folder) in [("Plan", None), ("Budget", None), ("Old", Some(&reports.id))] {
        let folder = folder.map(String::as_str);
        space.create(ph_examples::SPRINT, name, folder).await?;
    }
    ws.prefs.drive = Some(drive.key());
    Ok(())
}
/// The folders and the documents on the page.
fn shown(shell: &Shell) -> (Vec<&str>, Vec<&str>) {
    let data = &shell.data;
    let folders = data.inside.iter().map(|folder| folder.name.as_str());
    let files = data.visible.iter().map(|item| item.title.as_str());
    (folders.collect(), files.collect())
}

#[test]
fn a_drive_has_the_order_and_the_menus_of_connect() -> Result<()> {
    let mut window = Window::open(WIDE, a_drive)?;
    let widgets = window.frame(vec![]);
    let page = &names(&widgets)[5..];
    let path = ["Back to home", "Studio", "Add new"];
    let folders = [
        "Archive",
        "Actions for Archive",
        "Reports",
        "Actions for Reports",
    ];
    let files = [
        "Create New Document",
        "Budget lab/sprint",
        "Actions for Budget",
        "Plan lab/sprint",
        "Actions for Plan",
    ];
    assert_eq!(page, [&path[..], &folders, &files].concat());
    // The places of Connect, from the browser.
    let place = |name: &str| {
        let accesskit::Rect { x0, y0, x1, y1 } =
            widgets.iter().find(|w| w.name == name).unwrap().rect;
        [x0, y0, x1, y1].map(|v| v.round())
    };
    assert_eq!(place("Back to home"), [82., 13., 104., 35.]);
    assert_eq!(place("Archive"), [84., 98., 340., 146.]);
    assert_eq!(place("Reports"), [348., 98., 604., 146.]);
    assert_eq!(place("Create New Document"), [1006., 162., 1174., 194.]);
    assert_eq!(place("Budget lab/sprint"), [84., 210., 340., 258.]);
    for (name, download) in [("Reports", "Download as zip"), ("Plan", "Download")] {
        window.click(&format!("Actions for {name}"))?;
        window.frame(vec![]);
        let widgets = window.frame(vec![]);
        let menu = names(&widgets);
        let first = menu.iter().position(|name| *name == download).unwrap();
        assert_eq!(
            menu[first..first + 4],
            [download, "Duplicate", "Rename", "Delete"]
        );
        window.press(Key::Escape);
    }
    window.close()
}

#[test]
fn the_keyboard_renames_copies_moves_and_deletes_in_a_drive() -> Result<()> {
    let mut window = Window::open(WIDE, a_drive)?;
    let reach = |window: &mut Window, name: &str| {
        for _ in 0..50 {
            if window
                .press(Key::Tab)
                .iter()
                .any(|w| w.focused && w.name == name)
            {
                return;
            }
        }
        panic!("no way to {name}");
    };
    // The field has the whole name selected, so that typing replaces it.
    reach(&mut window, "Plan lab/sprint");
    window.press(Key::F2);
    window.write("Agenda");
    window.press(Key::Enter);
    let files = |shell: &Shell, all: &[&str]| shown(shell).1 == all;
    window.until("the new name", |shell| files(shell, &["Agenda", "Budget"]))?;
    // Escape leaves the name.
    reach(&mut window, "Agenda lab/sprint");
    window.press(Key::F2);
    window.write("Other");
    window.press(Key::Escape);
    assert!(window.shell.explorer.is_idle());
    // A copy goes to the open folder, and gets a name of its own.
    reach(&mut window, "Agenda lab/sprint");
    window.frame(vec![Event::Copy]);
    window.frame(vec![Event::Paste("Agenda".into())]);
    let copied = ["Agenda", "Agenda (copy) 1", "Budget"];
    window.until("the copy", |shell| files(shell, &copied))?;
    window.frame(vec![Event::Paste("Agenda".into())]);
    let copied = ["Agenda", "Agenda (copy) 1", "Agenda (copy) 2", "Budget"];
    window.until("another copy", |shell| files(shell, &copied))?;
    reach(&mut window, "Budget lab/sprint");
    window.frame(vec![Event::Cut]);
    window.choose("Archive")?;
    window.until("the folder", |shell| shell.data.prefs.folder.is_some())?;
    assert!(window.shell.data.visible.is_empty());
    window.frame(vec![Event::Paste("Budget".into())]);
    window.until("the move", |shell| files(shell, &["Budget"]))?;
    // The question for a document and for a folder.
    reach(&mut window, "Budget lab/sprint");
    window.press(Key::Delete);
    assert!(window.shell.dialog.is_some());
    window.click("Cancel")?;
    assert!(window.shell.dialog.is_none());
    window.choose("Studio")?;
    window.until("the drive", |shell| shell.data.prefs.folder.is_none())?;
    reach(&mut window, "Archive");
    window.press(Key::Delete);
    window.click("Delete")?;
    window.until("the end of the folder", |shell| {
        shown(shell).0 == ["Reports"] && !shell.told.is_empty()
    })?;
    let budget = |item: &Arc<Item>| item.title == "Budget";
    assert!(!window.shell.data.documents.iter().any(budget));
    assert_eq!(window.shell.told[0].1, "Folder deleted");
    window.close()
}

#[test]
fn a_name_stays_when_its_field_scrolls_out_of_the_window() -> Result<()> {
    let mut window = Window::open(vec2(1200., 700.), async |ws| {
        a_drive(ws).await?;
        let drive = ws.runtime.client.drive(ws.prefs.drive.as_ref().unwrap());
        for n in 0..60 {
            drive.mkdir(&format!("Folder {n}"), None).await?;
        }
        Ok(())
    })?;
    for _ in 0..50 {
        let widgets = window.press(Key::Tab);
        if widgets.iter().any(|w| w.focused && w.name == "Archive") {
            break;
        }
    }
    window.press(Key::F2);
    window.write("Old things");
    window.point(pos2(600., 400.), None);
    for _ in 0..60 {
        window.frame(vec![Event::MouseWheel {
            unit: MouseWheelUnit::Point,
            source: MouseWheelSource::Unknown,
            delta: vec2(0., -100_000.),
            phase: TouchPhase::Move,
            modifiers: Modifiers::NONE,
        }]);
    }
    window.until("the new name", |shell| {
        shown(shell).0.contains(&"Old things") && shell.explorer.is_idle()
    })?;
    window.close()
}

#[test]
fn a_drag_moves_a_tile_to_a_folder_and_to_the_path() -> Result<()> {
    let mut window = Window::open(WIDE, a_drive)?;
    let drag = |window: &mut Window, from: &str, to: &str| {
        let (from, to) = (window.place(from), window.place(to));
        window.point(from, Some(true));
        window.point(from + vec2(20., 0.), None);
        window.point(to, None);
        window.point(to, Some(false));
    };
    drag(&mut window, "Plan lab/sprint", "Reports");
    window.until("the move", |shell| shown(shell).1 == ["Budget"])?;
    drag(&mut window, "Archive", "Reports");
    window.until("the move of a folder", |shell| {
        shown(shell).0 == ["Reports"]
    })?;
    // Nothing goes into itself or into a document.
    drag(&mut window, "Reports", "Reports");
    drag(&mut window, "Reports", "Budget lab/sprint");
    window.choose("Reports")?;
    window.until("the folder", |shell| shown(shell).1 == ["Old", "Plan"])?;
    drag(&mut window, "Old lab/sprint", "Studio");
    window.until("the move to the drive", |shell| shown(shell).1 == ["Plan"])?;
    assert_eq!(shown(&window.shell).0, ["Archive"]);
    window.close()
}

#[test]
fn a_new_folder_opens_and_a_new_document_asks_for_its_type() -> Result<()> {
    let mut window = Window::open(WIDE, a_drive)?;
    window.click("Add new")?;
    window.write("Drafts");
    window.press(Key::Enter);
    window.until("the folder", |shell| {
        shell
            .data
            .path
            .last()
            .is_some_and(|folder| folder.name == "Drafts")
    })?;
    window.click("Create New Document")?;
    let dialog = window.frame(vec![]);
    let dialog = names(&dialog);
    assert_eq!(dialog[dialog.len() - 2..], ["Cancel", "Create"]);
    window.write("Notes");
    window.press(Key::Enter);
    assert!(window.shell.dialog.is_some(), "it has no type yet");
    window.close()
}

/// A click on a tile that is not there would open the wrong document.
#[test]
fn a_page_with_10_000_items_adds_only_the_ones_in_the_window() -> Result<()> {
    let mut window = Window::open(WIDE, a_drive)?;
    let mut data = (*window.shell.data).clone();
    let one = data.visible[0].clone();
    let many = (0..10_000).map(|i| {
        let mut item = (*one).clone();
        item.key.document_id = format!("document-{i}");
        item.title = format!("Document {i:05}");
        Arc::new(item)
    });
    data.visible = Arc::new(many.collect());
    let one = data.inside[0].clone();
    let many = (0..10_000).map(|i| {
        let mut folder = (*one).clone();
        folder.node.id = format!("folder-{i}");
        folder.node.name = format!("Folder {i:05}");
        Arc::new(folder)
    });
    data.inside = Arc::new(many.collect());
    window.show(data);
    let count = |widgets: &[Widget], kind: &str| {
        let actions = format!("Actions for {kind}");
        let all = names(widgets).into_iter();
        all.filter(|name| name.starts_with(&actions)).count()
    };
    let start = Instant::now();
    let top = window.frame(vec![]);
    assert!(start.elapsed() < Duration::from_secs(5));
    // 4 folders are next to each other, and 13 rows are in the window.
    assert!(
        (40..=64).contains(&count(&top, "Folder")),
        "{}",
        count(&top, "Folder")
    );
    assert_eq!(count(&top, "Document"), 0);
    window.point(pos2(600., 400.), None);
    let wheel = |y: f32| Event::MouseWheel {
        unit: MouseWheelUnit::Point,
        source: MouseWheelSource::Unknown,
        delta: vec2(0., y),
        phase: TouchPhase::Move,
        modifiers: Modifiers::NONE,
    };
    let mut last = vec![];
    for _ in 0..60 {
        last = window.frame(vec![wheel(-1_000_000.)]);
    }
    assert_eq!(count(&last, "Folder"), 0);
    // 2 documents are next to each other.
    assert!(
        (20..=34).contains(&count(&last, "Document")),
        "{}",
        count(&last, "Document")
    );
    assert!(names(&last).contains(&"Document 09999 lab/sprint"));
    window.close()
}

#[test]
fn an_error_stays_after_a_success_and_each_command_is_counted() -> Result<()> {
    let mut window = Window::open(WIDE, a_drive)?;
    let drive = window.shell.data.prefs.drive.clone();
    window.shell.send(Command::Move {
        id: "missing".into(),
        folder: None,
    });
    window.until("the error", |shell| shell.errors.is_some())?;
    window.shell.saved = None;
    window
        .shell
        .send(Command::Rename(drive.unwrap(), "Office".into()));
    window.until("the success", |shell| shell.saved.is_some())?;
    assert!(window.shell.errors.is_some());
    window.click("Close")?;
    assert!(window.shell.errors.is_none());
    let since = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
    let job = |id| {
        (
            Job {
                id,
                name: format!("Work {id}"),
            },
            since,
        )
    };
    window.shell.jobs = (0..5).map(job).collect();
    let widgets = window.frame(vec![]);
    let cancel = names(&widgets).into_iter().filter(|name| *name == "Cancel");
    assert_eq!(cancel.count(), 3);
    window.close()
}

#[test]
fn the_list_of_uploads_asks_and_draws_only_what_it_shows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("Plan.sprint.phd");
    let mut window = Window::open(WIDE, async |ws: &mut Workspace| {
        a_drive(ws).await?;
        let client = &ws.runtime.client;
        let found = client.read().find(&Default::default()).await?;
        let plan = found.iter().find(|doc| doc.header.name == "Plan").unwrap();
        std::fs::write(&path, client.export(&plan.key()).await?.encode()?)?;
        Ok(())
    })?;
    window.shell.dropped(vec![path]);
    let ends = |shell: &Shell| {
        shell
            .uploads
            .first()
            .is_some_and(|file| file.stage == Stage::Exists)
    };
    window.until("the question", ends)?;
    window.click("Find resolution")?;
    window.click("Create Copy")?;
    let copied = ["Budget", "Plan", "Plan (2)"];
    window.until("the copy", |shell| {
        shown(shell).1 == copied && !shell.uploads.is_empty()
    })?;
    window.until("the end", |shell| {
        matches!(shell.uploads[0].stage, Stage::Done(_))
    })?;
    window.click("Collapse")?;
    let widgets = window.frame(vec![]);
    assert!(!names(&widgets).contains(&"Open Document"));
    window.click("Expand")?;

    let one = window.shell.uploads[0].clone();
    let many = (0..10_000).map(|id| {
        let mut upload = (*one).clone();
        upload.id = id;
        upload.name = format!("{id}.phd");
        Arc::new(upload)
    });
    window.shell.uploads = many.collect();
    let widgets = window.frame(vec![]);
    let files = names(&widgets)
        .into_iter()
        .filter(|name| name.ends_with(".phd"));
    assert!((4..=8).contains(&files.count()));
    // The list belongs to its drive.
    window.choose("Home")?;
    let widgets = window.until("the start screen", |shell| shell.page() == Page::Home)?;
    assert!(!names(&widgets).contains(&"Open Document"));
    window.close()
}

#[test]
fn the_list_of_uploads_stays_beside_an_editor_of_a_package() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("Plan.sprint.phd");
    let mut window = Window::open(WIDE, async |ws: &mut Workspace| {
        a_drive(ws).await?;
        let client = &ws.runtime.client;
        let found = client.read().find(&Default::default()).await?;
        let plan = found.iter().find(|doc| doc.header.name == "Plan").unwrap();
        std::fs::write(&path, client.export(&plan.key()).await?.encode()?)?;
        ws.prefs.selected = Some(plan.key());
        Ok(())
    })?;
    window.shell.web.add_for_test(ph_examples::SPRINT);
    window.until("the editor", |shell| shell.web.rect.is_some())?;
    fn bottom(window: &Window) -> f32 {
        window.shell.web.rect.unwrap().bottom()
    }
    let full = bottom(&window);
    window.shell.dropped(vec![path]);
    window.until("the question", |shell| {
        let mut uploads = shell.uploads.iter();
        uploads.any(|file| file.stage == Stage::Exists)
    })?;
    fn above(window: &mut Window, name: &str) -> f32 {
        let widgets = window.frame(vec![]);
        let list = widgets.iter().find(|widget| widget.name.contains(name));
        let top = list.expect("the list of uploads").rect.y0 as f32;
        assert!(bottom(window) < top, "{} is below {top}", bottom(window));
        bottom(window)
    }
    let open = above(&mut window, "Collapse list");
    assert!(names(&window.frame(vec![])).contains(&"Find resolution"));

    // Many files scroll, and most of the window stays for the editor.
    let one = window.shell.uploads[0].clone();
    let many = (0..100).map(|id| {
        let mut upload = (*one).clone();
        upload.id = id;
        Arc::new(upload)
    });
    window.shell.uploads = many.collect();
    assert!(above(&mut window, "Collapse list") > WIDE.y * 0.6);
    window.shell.uploads = vec![one];
    window.click("Collapse")?;
    assert!(above(&mut window, "Expand list") > open);

    // The question hides the web view, as each dialog does.
    window.click("Expand")?;
    assert!(!window.shell.blocked());
    window.click("Find resolution")?;
    assert!(window.shell.blocked());
    window.click("Create Copy")?;
    assert!(!window.shell.blocked());

    window.until("the copy", |shell| {
        matches!(shell.uploads[0].stage, Stage::Done(_))
    })?;
    let drive = window.shell.data.prefs.drive.clone().unwrap();
    window.shell.send(Command::Upload(Change::Clear(drive)));
    window.until("the end of the list", |shell| shell.uploads.is_empty())?;
    assert_eq!(bottom(&window), full);
    window.close()
}

#[test]
fn a_document_shows_whether_the_server_has_it() -> Result<()> {
    use ph_api::{Api, Host, serve};
    let host = tokio::runtime::Runtime::new()?;
    let (drive, server) = host.block_on(async {
        let reactor = ph_sdk::Reactor::memory(ph_examples::registry()?)?;
        let client = ph_sdk::Client::new(reactor.clone());
        let drive = client.create_named(ph_examples::DRIVE, "Live").await?;
        let space = client.drive(&drive.key());
        space.create(ph_examples::SPRINT, "Plan", None).await?;
        let server = serve(Api::new(Host::open(reactor))?, "127.0.0.1:0".parse()?).await?;
        anyhow::Ok((drive.key(), server))
    })?;
    let url = format!("http://{}/graphql/r", server.address);
    let mut window = Window::open(vec2(1200., 800.), async |ws| {
        ws.prefs.peers = vec![ph_runtime::Peer {
            interval_ms: 100,
            ..ph_runtime::Peer::new("live", &url, &drive.document_id)
        }];
        let client = &ws.runtime.client;
        let local = client.create_named(ph_examples::DRIVE, "Local").await?;
        ws.prefs.drive = Some(local.key());
        let space = client.drive(&local.key());
        space.create(ph_examples::SPRINT, "Mine", None).await?;
        Ok(())
    })?;
    let tile = |window: &mut Window, name: &str| {
        for _ in 0..1000 {
            let widgets = window.frame(vec![]);
            if widgets.iter().any(|widget| widget.name == name) {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let widgets = window.frame(vec![]);
        anyhow::bail!("no {name}: {:?}", names(&widgets))
    };
    // No server has this one.
    tile(&mut window, "Mine lab/sprint")?;
    let key = drive.clone();
    window.until("the drive of the server", |shell| {
        shell.data.drives.iter().any(|item| item.key == key)
    })?;
    window.shell.go(Some(drive), None);
    tile(&mut window, "Plan lab/sprint, in sync")?;
    host.block_on(server.stop())?;
    let plan = window.shell.data.visible[0].key.clone();
    let client = window.shell.session.client.clone();
    let action = ph_sdk::Action::new("SET_GOAL", json!({"goal": "Offline"}));
    window.runtime.block_on(client.apply(&plan, action))?;
    tile(&mut window, "Plan lab/sprint, syncing")?;
    window.close()
}

#[test]
fn a_drive_shows_its_own_picture() -> Result<()> {
    let mut window = Window::open(WIDE, async |ws| {
        let client = &ws.runtime.client;
        let drive = client
            .create_named(ph_sdk::system_models::DRIVE, "Studio")
            .await?;
        let icon = json!({"icon": pictures::tests::address()});
        let action = ph_sdk::Action::new("SET_DRIVE_ICON", icon);
        client.apply(&drive.key(), action).await?;
        Ok(())
    })?;
    // One texture is on the start screen and in the strip.
    window.until("the picture", |shell| shell.pictures.ready() == 1)?;
    window.close()
}
