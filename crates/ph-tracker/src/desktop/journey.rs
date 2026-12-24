//! Test driver for the native event loop. All changes must come from input.
use super::*;
use std::time::{Duration, Instant};
pub(super) const TITLE: &str = "Check signed handoff";
#[derive(Default)]
pub(super) struct Targets {
    pub new: Option<Pos2>,
    pub title: Option<Pos2>,
    pub focused: bool,
    pub save: Option<Pos2>,
    pub created: Option<Pos2>,
    pub drop: Option<Pos2>,
}

pub(super) struct Test {
    start: Instant,
    transition: Instant,
    file: PathBuf,
    pending: Vec<Event>,
    step: u8,
    tx: Option<mpsc::Sender<Result<()>>>,
}
impl Test {
    pub fn new(file: PathBuf, exercise: bool, tx: mpsc::Sender<Result<()>>) -> Self {
        Self {
            start: Instant::now(),
            transition: Instant::now(),
            file,
            pending: Vec::new(),
            step: if exercise { 0 } else { 9 },
            tx: Some(tx),
        }
    }
    pub fn input(&mut self, input: &mut RawInput) {
        ph_desktop::drive_test_input(input, &mut self.pending);
    }
    fn button(&mut self, pos: Pos2, pressed: bool) {
        self.pending.push(Event::PointerMoved(pos));
        self.pending.push(Event::PointerButton {
            pos,
            button: PointerButton::Primary,
            pressed,
            modifiers: Modifiers::NONE,
        });
    }
    fn click(&mut self, pos: Pos2) {
        self.button(pos, true);
        self.button(pos, false);
    }
    pub fn frame(&mut self, ctx: &Context, data: &Snapshot, t: &Targets, notice: Option<&str>) {
        if self.tx.is_none() || ctx.will_discard() || !self.pending.is_empty() {
            return;
        }
        ctx.request_repaint_after(Duration::from_millis(32));
        // A computer that draws without a graphics card needs a long time.
        if notice.is_some() || self.start.elapsed() > Duration::from_secs(75) {
            let _ = self.tx.take().unwrap().send(Err(anyhow::anyhow!(
                "Native input failed at step {} ({})",
                self.step,
                notice.unwrap_or("timeout")
            )));
            ctx.send_viewport_cmd(ViewportCommand::Close);
            return;
        }
        if self.start.elapsed() < Duration::from_millis(400) {
            return;
        }
        let Some(doc) = data.selected.as_ref() else {
            return;
        };
        let Some(cards) = doc.state["global"]["cards"].as_array() else {
            return;
        };
        let card = cards.iter().find(|c| c["title"] == TITLE);
        match self.step {
            // A press that takes longer than 0.8 s is no click, and a slow
            // computer needs that long for a frame. So this is one frame.
            0 => {
                if let Some(pos) = t.new {
                    self.click(pos);
                } else {
                    return;
                }
            }
            1 => {
                if t.title.is_none() {
                    // The button moves when a new state arrives before the click.
                    if let Some(pos) = t.new
                        && self.transition.elapsed() > Duration::from_secs(5)
                    {
                        self.click(pos);
                        self.transition = Instant::now();
                    }
                    return;
                }
            }
            2 => {
                // Initial focus may predate the first stable modal layout.
                // Re-focus with an actual pointer click if needed.
                if !t.focused {
                    if let Some(pos) = t.title
                        && self.transition.elapsed() > Duration::from_millis(300)
                    {
                        self.click(pos);
                        self.transition = Instant::now();
                    }
                    return;
                }
                self.pending.push(Event::Text(TITLE.into()));
            }
            3 => {
                if t.save.is_none() {
                    return;
                }
            }
            4 => {
                if let Some(pos) = t.save {
                    self.click(pos)
                } else {
                    return;
                }
            }
            5 => {
                if let Some(pos) = t.created {
                    self.button(pos, true)
                } else {
                    return;
                }
            }
            6 => {
                if let Some(pos) = t.drop {
                    self.pending.push(Event::PointerMoved(pos))
                } else {
                    return;
                }
            }
            7 => {
                if let Some(pos) = t.drop {
                    self.button(pos, false)
                } else {
                    return;
                }
            }
            8 => {
                if !data.prefs.offline
                    || !data.undo
                    || !card.is_some_and(|c| c["stage"] == "ACTIVE")
                {
                    return;
                }
            }
            9 => self.pending.push(Event::PointerGone),
            10..=14 => {}
            _ => {
                let tx = self.tx.take().unwrap();
                let close = ctx.clone();
                let path = self.file.clone();
                println!(
                    "{}",
                    json!({"hash":ph_desktop::sdk::state_hash(&doc.state["global"]).unwrap(),"state":doc.state["global"],"operations":data.operations,"offline":data.prefs.offline,"holds":data.holds})
                );
                ctx.request_screenshot(move |img| {
                    let _ = tx.send(ph_desktop::save_frame(&img, &path));
                    close.send_viewport_cmd(ViewportCommand::Close);
                });
            }
        }
        self.step += 1;
        self.transition = Instant::now();
    }
}
