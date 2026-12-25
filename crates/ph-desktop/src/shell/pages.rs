//! The window without a display: what a person can reach in it, and with
//! which names for assistive technology.
use super::*;
use crate::egui::accesskit::{self, Role as Kind};
use crate::{Config, Workspace, session::Start};
use anyhow::{Context as _, Result};
use ph_runtime::Runtime;

struct Window {
    runtime: tokio::runtime::Runtime,
    ctx: Context,
    shell: Shell,
    end: tokio::task::JoinHandle<Result<()>>,
    size: Vec2,
}
#[derive(Clone, Debug)]
struct Widget {
    name: String,
    rect: accesskit::Rect,
    focused: bool,
}
impl Window {
    fn open(size: Vec2, prepare: impl AsyncFnOnce(&mut Workspace) -> Result<()>) -> Result<Self> {
        let runtime = tokio::runtime::Runtime::new()?;
        let (ws, start) = runtime.block_on(async {
            let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
            prepare(&mut ws).await?;
            let start = Start::read(&ws).await?;
            anyhow::Ok((ws, start))
        })?;
        let ctx = Context::default();
        crate::theme::configure(&ctx);
        ctx.enable_accesskit();
        let (session, end) = crate::session::launch(&runtime, ws, start, ctx.clone());
        let folder = std::env::temp_dir();
        let web = crate::web::Editors::new(crate::web::approved(&session.packages)?, folder);
        Ok(Self {
            shell: Shell::new(session, BTreeMap::new(), web, None, None, None),
            runtime,
            ctx,
            end,
            size,
        })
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
            shell.window(ui);
        });
        output.textures_delta.clear();
        let update = output.platform_output.accesskit_update.unwrap();
        let control = |kind| matches!(kind, Kind::Button | Kind::RadioButton | Kind::TextInput);
        let nodes: BTreeMap<_, _> = update.nodes.iter().map(|(id, node)| (*id, node)).collect();
        let mut widgets = vec![];
        let mut rest: Vec<_> = update.tree.iter().map(|tree| tree.root).collect();
        while let Some(id) = rest.pop() {
            let Some(node) = nodes.get(&id) else { continue };
            rest.extend(node.children().iter().rev());
            if control(node.role()) {
                widgets.push(Widget {
                    name: node.label().unwrap_or_default().to_owned(),
                    rect: node.bounds().unwrap_or_default(),
                    focused: id == update.focus,
                });
            }
        }
        widgets
    }
    fn press(&mut self, key: Key) -> Vec<Widget> {
        let event = |pressed| Event::Key {
            key,
            physical_key: None,
            pressed,
            repeat: false,
            modifiers: Modifiers::NONE,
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
const WIDE: Vec2 = vec2(1200., 780.);

async fn two_drives(ws: &mut Workspace) -> Result<()> {
    let client = ws.runtime.client.clone();
    // The order is not the one of the names.
    for name in ["Studio", "Archive"] {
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
fn the_settings_have_all_documents_and_the_theme() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    window.choose("Settings")?;
    assert_eq!(window.shell.page(), Page::Settings);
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
