//! Reproducible native acceptance test. The event loop gets real egui
//! pointer and text input and captures the renderer only after a signed edit.
use crate::{
    Commands,
    egui::*,
    workspace::{Command, Snapshot},
};
use anyhow::{Context as _, Result};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{Arc, mpsc::Sender},
    time::{Duration, Instant},
};
const TITLE: &str = "Verify the release build";

/// Supply a deterministic input stream during an automated native capture.
/// Keep winit's real geometry, timing and frame callbacks. Do not mix in
/// keystrokes, pointer activity or dropped files from other applications.
pub fn drive_test_input(input: &mut RawInput, events: &mut Vec<Event>) {
    input.events.clear();
    input.hovered_files.clear();
    input.dropped_files.clear();
    input.focused = true;
    if let Some(viewport) = input.viewports.get_mut(&input.viewport_id) {
        viewport.focused = Some(true);
    }
    input.events.append(events);
}
/// Undo or redo, in an editor of a package with the keys.
fn step(doc: &ph_sdk::Document, queue: &Commands, editors: &crate::web::Editors, redo: bool) {
    if editors.handles(ph_examples::SPRINT) {
        // Without the editor, the test ends with its own message.
        let _ = editors.press(redo);
        return;
    }
    let scope = String::from("global");
    queue.send(match redo {
        true => Command::Redo(doc.key(), scope),
        false => Command::Undo(doc.key(), scope),
    });
}
const READER: &str = "0x621037EF96f424D93698209A8f1103212d4821BD";

pub(crate) struct Smoke {
    file: PathBuf,
    start: Instant,
    stage: u8,
    account: bool,
    sharing: bool,
    open_sharing: bool,
    /// The folder that the user selects in each save dialog.
    export: Option<PathBuf>,
    exported: PathBuf,
    earlier: Vec<u8>,
    transition: Instant,
    pending: Vec<Event>,
    result: Option<Sender<Result<()>>>,
    #[cfg(all(feature = "webview", target_os = "macos"))]
    editor: Option<std::sync::mpsc::Receiver<Result<Overlay>>>,
}
impl Smoke {
    pub(crate) fn new(file: PathBuf, tx: Sender<Result<()>>, account: bool, sharing: bool) -> Self {
        Self {
            file,
            start: Instant::now(),
            stage: 0,
            account,
            sharing,
            open_sharing: false,
            export: None,
            exported: PathBuf::new(),
            earlier: vec![],
            transition: Instant::now(),
            pending: vec![],
            result: Some(tx),
            #[cfg(all(feature = "webview", target_os = "macos"))]
            editor: None,
        }
    }
    pub(crate) fn export(mut self, folder: Option<PathBuf>) -> Self {
        self.export = folder;
        self
    }
    /// The access of a document is in menus, which this run does not open.
    pub(crate) fn wants_sharing(&mut self) -> bool {
        std::mem::take(&mut self.open_sharing)
    }
    pub(crate) fn save_dialog(&self, name: &str) -> Option<PathBuf> {
        self.export.as_ref().map(|folder| folder.join(name))
    }
    pub(crate) fn inject(&mut self, input: &mut RawInput) {
        drive_test_input(input, &mut self.pending);
    }
    fn click(&mut self, pos: Pos2) {
        self.pending.push(Event::PointerMoved(pos));
        for pressed in [true, false] {
            self.pending.push(Event::PointerButton {
                pos,
                button: PointerButton::Primary,
                pressed,
                modifiers: Modifiers::NONE,
            });
        }
    }
    pub(crate) fn step(
        &mut self,
        ctx: &Context,
        data: &Snapshot,
        queue: &Commands,
        error: Option<&str>,
        editors: &crate::web::Editors,
    ) {
        let web = editors.handles(ph_examples::SPRINT);
        ctx.request_repaint_after(Duration::from_millis(30));
        if self.result.is_none() || ctx.will_discard() || !self.pending.is_empty() {
            return;
        }
        // A computer that draws without a graphics card needs a long time.
        if error.is_some() || self.start.elapsed() > Duration::from_secs(75) {
            let sender = self.result.take().unwrap();
            let _ = sender.send(Err(anyhow::anyhow!(
                "desktop test stopped in stage {} ({})",
                self.stage,
                error.unwrap_or("timeout")
            )));
            ctx.send_viewport_cmd(ViewportCommand::Close);
            return;
        }
        let Some(doc) = data.selected.as_ref() else {
            return;
        };
        let count = doc.state["global"]["tasks"].as_array().map_or(0, Vec::len);
        let control = |id: &'static str| ctx.data(|d| d.get_temp::<Pos2>(Id::unique(id)));
        match self.stage {
            // Export a Sprint, change it and export it to the same file.
            0 | 21 if self.export.is_some() => {
                if self.start.elapsed() > Duration::from_millis(500)
                    && (self.stage == 0 || count == 5)
                    && let Some(pos) = control("export-control")
                {
                    self.exported = self
                        .save_dialog(&format!("{}.sprint.phd", doc.header.name))
                        .unwrap_or_default();
                    self.click(pos);
                    self.stage += 20;
                }
            }
            20 | 41 => {
                let Ok(bytes) = std::fs::read(&self.exported) else {
                    return;
                };
                if bytes == self.earlier {
                    return;
                }
                self.earlier = bytes;
                if self.stage == 41 {
                    self.pending.push(Event::PointerGone);
                    self.stage = 7;
                } else {
                    queue.send(Command::Execute(
                        doc.key(),
                        vec![ph_sdk::Action::new(
                            "ADD_TASK",
                            serde_json::json!({"id":"export","title":TITLE}),
                        )],
                    ));
                    self.stage = 21;
                }
            }
            0 if self.sharing => {
                if self.start.elapsed() > Duration::from_millis(500) {
                    self.open_sharing = true;
                    self.stage = 10;
                }
            }
            10 if self.start.elapsed() > Duration::from_millis(1100) => {
                if let Some(pos) = control("protect-control") {
                    self.click(pos);
                    self.stage = 11;
                }
            }
            11 if doc.state["auth"]["version"] == 1 && control("grant-field").is_some() => {
                self.transition = Instant::now();
                self.stage = 12;
            }
            12 if self.transition.elapsed() > Duration::from_millis(450) => {
                if let Some(pos) = control("grant-field") {
                    self.click(pos);
                    self.transition = Instant::now();
                    self.stage = 13;
                }
            }
            13 if self.transition.elapsed() > Duration::from_millis(100) => {
                self.pending.push(Event::Text(READER.into()));
                self.transition = Instant::now();
                self.stage = 14;
            }
            14 if self.transition.elapsed() > Duration::from_millis(250) => {
                if let Some(pos) = control("grant-control") {
                    self.click(pos);
                    self.stage = 15;
                }
            }
            15 if doc.state["auth"]["grants"][1]["principal"]["address"] == READER
                && doc.state["auth"]["grants"][1]["capability"]
                    == serde_json::json!({"scope":"global","can":"read"}) =>
            {
                self.pending.push(Event::PointerGone);
                self.transition = Instant::now();
                self.stage = 16;
            }
            16 if self.transition.elapsed() > Duration::from_millis(420) => self.stage = 7,
            0 if self.account => {
                if self.start.elapsed() > Duration::from_millis(500)
                    && let Some(pos) =
                        ctx.data(|d| d.get_temp::<Pos2>(Id::unique("account-control")))
                {
                    self.click(pos);
                    self.stage = 8;
                }
            }
            8 if self.start.elapsed() > Duration::from_millis(1100)
                && ctx
                    .data(|d| d.get_temp::<bool>(Id::unique("account-visible")) == Some(true)) =>
            {
                self.pending.push(Event::PointerGone);
                self.stage = 7;
            }
            0 if web => {
                if doc.state["global"]["goal"] == "Web editor callbacks verified" && count == 5 {
                    self.stage = 4;
                }
            }
            0 if self.start.elapsed() > Duration::from_millis(500) => {
                let Some(pos) = ctx.data(|d| d.get_temp::<Pos2>(Id::unique("task-field"))) else {
                    return;
                };
                self.click(pos);
                self.stage = 1;
            }
            1 => {
                self.pending.push(Event::Text(TITLE.into()));
                self.stage = 2;
            }
            2 => {
                self.stage = 3;
            }
            3 => {
                let Some(pos) = ctx.data(|d| d.get_temp::<Pos2>(Id::unique("task-add"))) else {
                    return;
                };
                self.click(pos);
                self.stage = 4;
            }
            4 if count == 5 && data.undo => {
                step(doc, queue, editors, false);
                self.stage = 5;
            }
            5 if count == 4 && data.redo => {
                step(doc, queue, editors, true);
                self.stage = 6;
            }
            6 if count == 5 && doc.state["global"]["tasks"][4]["title"] == TITLE => {
                self.pending.push(Event::PointerGone);
                if web && editors.handles(ph_examples::files::ID) {
                    if let Some(file) = data
                        .documents
                        .iter()
                        .find(|d| d.model == ph_examples::files::ID)
                    {
                        queue.send(Command::Select(file.key.clone()));
                        self.stage = 17;
                    }
                } else {
                    self.stage = 7;
                }
            }
            17 if doc.state["global"]["description"] == "Attachment round trip verified" => {
                self.transition = Instant::now();
                self.stage = 18;
            }
            18 if self.transition.elapsed() > Duration::from_millis(400) => self.stage = 7,
            7 => {
                #[cfg(all(feature = "webview", target_os = "macos"))]
                let overlay = if web && !self.account && !self.sharing {
                    use std::sync::mpsc::TryRecvError;
                    let capture = if let Some(editor) = &self.editor {
                        match editor.try_recv() {
                            Ok(value) => value,
                            Err(TryRecvError::Empty) => return,
                            Err(TryRecvError::Disconnected) => {
                                Err(anyhow::anyhow!("editor closed during capture"))
                            }
                        }
                    } else {
                        match editors.capture_child(ctx.pixels_per_point()) {
                            Ok(ticket) => {
                                self.editor = Some(ticket);
                                return;
                            }
                            Err(e) => Err(e),
                        }
                    };
                    match capture {
                        Ok(image) => Some(image),
                        Err(error) => {
                            let _ = self.result.take().unwrap().send(Err(error));
                            ctx.send_viewport_cmd(ViewportCommand::Close);
                            return;
                        }
                    }
                } else {
                    None
                };
                let path = self.file.clone();
                let result = self.result.take().unwrap();
                let close = ctx.clone();
                ctx.request_screenshot(move |image| {
                    #[cfg(all(feature = "webview", target_os = "macos"))]
                    let image = if let Some(child) = overlay {
                        let mut frame = image;
                        child.composite(std::sync::Arc::make_mut(&mut frame));
                        frame
                    } else {
                        image
                    };
                    let _ = result.send(capture(&image, &path));
                    close.send_viewport_cmd(ViewportCommand::Close);
                });
            }
            _ => {}
        }
    }
}
/// Stores one picture of a window that shows its final state.
pub struct Still {
    file: PathBuf,
    frames: usize,
    start: Instant,
    done: bool,
    steps: VecDeque<Step>,
    /// Whether the person did something before the picture.
    acts: bool,
    pointer: Pos2,
    held: Vec<PathBuf>,
    /// The last step.
    rests: Instant,
    /// The next step is not before this time.
    waits: Instant,
}
/// Something that a person does before a picture.
#[derive(Clone, Debug)]
pub enum Step {
    Move(Pos2),
    /// Press the button of the mouse, or let it go.
    Button(bool),
    /// Turn the wheel of the mouse down by this distance.
    Wheel(f32),
    Key(Key),
    Type(String),
    /// Let the window work for this time.
    Wait(Duration),
    /// Hold files above the window.
    Hold(Vec<PathBuf>),
    Drop(Vec<PathBuf>),
}
/// A file of `Step::Drop`.
#[derive(Debug)]
pub(crate) struct Dropped(pub PathBuf);
impl DroppedFile for Dropped {
    fn path(&self) -> &Path {
        &self.0
    }
    fn bytes(&self) -> std::result::Result<Vec<u8>, String> {
        std::fs::read(&self.0).map_err(|error| error.to_string())
    }
}
impl std::str::FromStr for Step {
    type Err = anyhow::Error;
    fn from_str(value: &str) -> Result<Self> {
        let (name, rest) = value.split_once(' ').unwrap_or((value, ""));
        let files = || rest.split('|').map(PathBuf::from).collect();
        Ok(match name {
            "move" => {
                let (x, y) = rest.split_once(' ').context("two numbers")?;
                Self::Move(pos2(x.parse()?, y.parse()?))
            }
            "wait" => Self::Wait(Duration::from_millis(rest.parse()?)),
            "down" => Self::Button(true),
            "up" => Self::Button(false),
            "wheel" => Self::Wheel(rest.parse()?),
            "key" => Self::Key(Key::from_name(rest).context("unknown key")?),
            "type" => Self::Type(rest.into()),
            "hold" => Self::Hold(files()),
            "drop" => Self::Drop(files()),
            other => anyhow::bail!("unknown step {other}"),
        })
    }
}
impl Still {
    pub fn new(file: PathBuf) -> Self {
        Self {
            file,
            frames: 0,
            start: Instant::now(),
            done: false,
            steps: VecDeque::new(),
            acts: false,
            pointer: Pos2::ZERO,
            held: vec![],
            rests: Instant::now(),
            waits: Instant::now(),
        }
    }
    pub fn steps(mut self, steps: Vec<Step>) -> Self {
        self.acts = !steps.is_empty();
        self.steps = steps.into();
        self
    }
    pub fn inject(&mut self, input: &mut RawInput) {
        // The window has time to show the result of each step.
        let next =
            self.frames > 10 && self.frames.is_multiple_of(6) && Instant::now() >= self.waits;
        let mut events = vec![];
        let mut dropped = vec![];
        let step = if next { self.steps.pop_front() } else { None };
        if step.is_some() {
            self.rests = Instant::now();
        }
        match step {
            Some(Step::Move(at)) => {
                self.pointer = at;
                events.push(Event::PointerMoved(at));
            }
            Some(Step::Button(pressed)) => events.push(Event::PointerButton {
                pos: self.pointer,
                button: PointerButton::Primary,
                pressed,
                modifiers: Modifiers::NONE,
            }),
            Some(Step::Wheel(down)) => events.push(Event::MouseWheel {
                unit: MouseWheelUnit::Point,
                delta: vec2(0., -down),
                phase: TouchPhase::Move,
                source: MouseWheelSource::Wheel,
                modifiers: Modifiers::NONE,
            }),
            Some(Step::Key(key)) => {
                events.extend([true, false].map(|pressed| Event::Key {
                    key,
                    physical_key: None,
                    pressed,
                    repeat: false,
                    modifiers: Modifiers::NONE,
                }));
            }
            Some(Step::Type(text)) => events.push(Event::Text(text)),
            Some(Step::Wait(time)) => self.waits = Instant::now() + time,
            Some(Step::Hold(files)) => self.held = files,
            Some(Step::Drop(files)) => {
                self.held.clear();
                dropped = files;
            }
            None => (),
        }
        drive_test_input(input, &mut events);
        let files = self.held.iter();
        let files = files.map(|path| HoveredFile {
            path: Some(path.clone()),
            ..Default::default()
        });
        input.hovered_files = files.collect();
        input.dropped_files = dropped
            .into_iter()
            .map(|path| Arc::new(Dropped(path)) as _)
            .collect();
    }
    /// A window that nobody sees draws its next frame only after this.
    pub fn draw_hidden(ctx: &Context) {
        ctx.send_viewport_cmd(ViewportCommand::RequestPaintWhileHidden);
    }
    /// Call this at the end of each frame.
    pub fn step(&mut self, ctx: &Context) {
        self.frames += 1;
        // The first frames measure texts, open what the screen shows and let
        // it appear.
        let ready = self.frames > 20
            && self.start.elapsed() > Duration::from_millis(600)
            && self.steps.is_empty()
            && (!self.acts || self.rests.elapsed() > Duration::from_millis(1500));
        if ready && !self.done {
            self.done = true;
            let (file, window) = (self.file.clone(), ctx.clone());
            ctx.request_screenshot(move |image| {
                if let Err(error) = capture(&image, &file) {
                    eprintln!("cannot write {}: {error}", file.display());
                }
                window.send_viewport_cmd(ViewportCommand::Close);
            });
        }
        ctx.request_repaint_after(Duration::from_millis(20));
    }
}
#[cfg(all(feature = "webview", target_os = "macos"))]
mod mac_capture;
#[cfg(all(feature = "webview", target_os = "macos"))]
pub(crate) use mac_capture::{Overlay, snapshot};
pub fn capture(image: &ColorImage, path: &std::path::Path) -> Result<()> {
    let output = std::fs::File::create(path)?;
    let mut encoder = png::Encoder::new(output, image.width() as u32, image.height() as u32);
    encoder.set_color(png::ColorType::Rgba);
    encoder.set_depth(png::BitDepth::Eight);
    let mut writer = encoder.write_header()?;
    let bytes: Vec<_> = image
        .pixels()
        .iter()
        .flat_map(|p| p.to_srgba_unmultiplied())
        .collect();
    writer.write_image_data(&bytes)?;
    writer.finish()?;
    Ok(())
}
