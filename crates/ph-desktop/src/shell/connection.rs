//! The message of Connect about a reactor or a store that the window lost:
//! `connection-banner.tsx`. A server that does not answer is no such case,
//! because the documents are on this computer.
use super::*;
use crate::runtime::Writer;

#[derive(Default)]
pub(super) struct Connection {
    pub writer: Writer,
    pub closed: bool,
    /// The place that the message had in the last frame.
    bottom: f32,
}
struct Message {
    title: &'static str,
    detail: &'static str,
    /// To start with an empty store can help.
    clears: bool,
}
impl Connection {
    fn message(&self) -> Option<Message> {
        let (title, detail, clears) = match self.writer {
            Writer::Taken => (
                "Waiting for another window",
                "Another window or program still holds local storage. Close it, then reload to continue.",
                false,
            ),
            Writer::Waiting | Writer::Broken => (
                "Local storage is unusable",
                "The local database stopped responding. Clear storage to start over, or reload to retry.",
                true,
            ),
            Writer::Ready if self.closed => (
                "Lost connection to the reactor",
                "The background worker stopped responding. Reload to reconnect.",
                false,
            ),
            Writer::Ready => return None,
        };
        Some(Message {
            title,
            detail,
            clears,
        })
    }
    pub fn pretend(&mut self, name: Option<&str>) {
        self.closed = name == Some("lost");
        self.writer = match name {
            Some("held") => Writer::Taken,
            Some("unusable") => Writer::Broken,
            _ => Writer::Ready,
        };
    }
}
impl Shell {
    /// It is over the page, in the middle of the window.
    pub(super) fn connection_banner(&mut self, ctx: &Context) {
        let Some(message) = self.connection.message() else {
            self.connection.bottom = 0.;
            return;
        };
        let window = ctx.content_rect();
        let clears = message.clears && self.session.clearable.is_ok();
        let area = Area::new(Id::unique("connection"))
            .order(Order::Middle)
            .fade_in(false);
        let mut clicked = None;
        let place = area.fixed_pos(window.min).show(ctx, |ui| {
            let most = (window.width() - 24.).clamp(200., 768.);
            clicked = banner(ui, window, most, &message, clears);
        });
        self.connection.bottom = place.response.rect.bottom();
        match clicked {
            Some("Clear storage") => self.open(Dialog::ClearStorage),
            Some(_) => self.reload(ctx),
            None => (),
        }
    }
    /// The room that a page needs at its top to be below the message.
    pub(super) fn below_banner(&self, ui: &Ui) -> f32 {
        (self.connection.bottom + 12. - ui.cursor().top()).max(0.)
    }
    /// Start the app again after its window closed.
    pub(super) fn reload(&self, ctx: &Context) {
        crate::start::reload_after_close();
        ctx.send_viewport_cmd(ViewportCommand::Close);
    }
}
/// The answer is the button that the person used.
fn banner(
    ui: &mut Ui,
    window: Rect,
    most: f32,
    message: &Message,
    clears: bool,
) -> Option<&'static str> {
    let t = Tokens::of(ui);
    let names: &[_] = if clears {
        &["Clear storage", "Reload"]
    } else {
        &["Reload"]
    };
    let width = |name: &&str| {
        let line = Line::new(14., 500., t.primary_foreground);
        line.galley(ui, name).size().x.ceil() + 24. + 12.
    };
    let buttons: f32 = names.iter().map(width).sum();
    let room = most - 34. - buttons;
    let lay = |value: &str, weight: f32, color: Color32| {
        let mut format = Line::new(14., weight, color).format(14.);
        format.line_height = Some(20.);
        let mut job = text::LayoutJob::single_section(value.into(), format);
        // The letters of the browser are a bit narrower.
        job.wrap.max_width = room + 2.;
        ui.painter().layout_job(job)
    };
    let title = lay(message.title, 600., t.warning_foreground);
    let detail = lay(message.detail, 400., t.foreground);
    let words = match detail.rows.len() {
        1 => title.size().x.max(detail.size().x).min(room),
        _ => room,
    };
    let lines = title.size().y + detail.size().y;
    let size = vec2(words + buttons + 34., lines + 26.);
    let left = window.center().x - size.x / 2.;
    let place = Rect::from_min_size(pos2(left, window.top() + 12.), size);
    ui.allocate_rect(place, Sense::click());
    shadows(ui.painter(), place, 8., LARGE);
    let edge = Stroke::new(1., t.destructive);
    ui.painter()
        .rect(place, 8., t.warning, edge, StrokeKind::Inside);
    let inside = place.shrink2(vec2(17., 13.));
    let mut left = ui.new_child(UiBuilder::new().max_rect(inside));
    left.spacing_mut().item_spacing.y = 0.;
    left.add(Label::new(title));
    left.add(Label::new(detail));
    let start = pos2(inside.right() - buttons + 12., inside.top());
    let place = Rect::from_min_max(start, inside.max);
    let layout = Layout::left_to_right(Align::Center);
    let mut right = ui.new_child(UiBuilder::new().max_rect(place).layout(layout));
    right.spacing_mut().item_spacing.x = 12.;
    let mut clicked = None;
    for name in names {
        if small_button(&mut right, name).clicked() {
            clicked = Some(*name);
        }
    }
    clicked
}
