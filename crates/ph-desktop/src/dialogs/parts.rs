//! What more than one dialog of Connect has.
use super::*;

/// The name of a field, above it.
pub(super) fn field_name(ui: &mut Ui, value: &str) {
    let color = Tokens::of(ui).foreground;
    write(ui, value, Line::new(14., 500., color), 20.);
}
/// `divider.tsx`.
pub(super) fn rule(ui: &mut Ui, space: f32) {
    ui.add_space(space);
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 1.), Sense::hover());
    ui.painter().rect_filled(rect, 0., Tokens::of(ui).secondary);
    ui.add_space(space);
}
/// Why the last command did not work, or what the dialog waits for.
pub(super) fn problem(ui: &mut Ui, problem: &Option<String>) {
    if let Some(problem) = problem {
        ui.add_space(12.);
        let line = Line::new(14., 400., Tokens::of(ui).destructive);
        write(ui, problem, line, 20.);
    }
}
/// Whether the person ended this field with Enter.
pub(super) fn entered(ui: &Ui, field: &Response) -> bool {
    field.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter))
}

/// Where the data of a drive is: `location-info.tsx` and the switch below it.
pub(super) fn location(ui: &mut Ui, remote: bool) {
    let t = Tokens::of(ui);
    let (glyph, title, about) = if remote {
        let about = "Public and available to everyone.";
        (icon::DRIVE, "Switchboard", about)
    } else {
        (icon::HDD, "Local", "Private and only available to you.")
    };
    ui.add_space(12.);
    let place = card(ui, 12., 66.);
    icon_at(
        ui,
        pos2(place.left() + 21., place.center().y),
        glyph,
        16.,
        t.foreground,
    );
    let lines = [(title, 16., 400., 24.), (about, 12., 400., 16.)];
    two_lines(ui, pos2(place.left() + 37., place.top() + 13.), lines);
    ui.add_space(12.);
    let place = card(ui, 6., 82.);
    let name = "Make available offline";
    let lines = [
        (name, 16., 500., 24.),
        (
            "Check this options if you keep a local backup",
            12.,
            400.,
            16.,
        ),
        ("available at all times.", 12., 400., 16.),
    ];
    two_lines(ui, place.left_top() + vec2(13., 13.), lines);
    let place = Rect::from_center_size(
        pos2(place.right() - 13. - 22., place.center().y),
        vec2(44., 24.),
    );
    ui.scope_builder(UiBuilder::new().max_rect(place), |ui| {
        ui.add_enabled_ui(false, |ui| {
            toggle(ui, &mut true, name)
                .on_disabled_hover_text("This app always keeps a copy of each drive");
        });
    });
}
fn card(ui: &mut Ui, radius: f32, height: f32) -> Rect {
    let t = Tokens::of(ui);
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), height), Sense::hover());
    let edge = Stroke::new(1., t.border);
    ui.painter()
        .rect(rect, radius, t.background, edge, StrokeKind::Inside);
    rect
}
fn two_lines<const N: usize>(ui: &Ui, mut at: Pos2, lines: [(&str, f32, f32, f32); N]) {
    let color = Tokens::of(ui).foreground;
    for (value, size, weight, height) in lines {
        let galley = Line::new(size, weight, color).galley(ui, value);
        let middle = height / 2. - galley.rect.center().y;
        ui.painter().galley(at + vec2(0., middle), galley, color);
        at.y += height;
    }
}

/// `confirmation-modal.tsx`. The answer is false if the person leaves it.
pub(super) struct Confirmation<'a> {
    pub title: &'a str,
    pub body: &'a str,
    pub cancel: &'a str,
    pub confirm: &'a str,
    /// The text has a second box around it, as in `delete-drive-modal.tsx`.
    pub nested: bool,
}
impl Confirmation<'_> {
    /// `more` draws what is between the text and the buttons, and tells whether
    /// the person can confirm, and whether an Enter did it.
    pub fn show(self, ctx: &Context, more: impl FnOnce(&mut Ui) -> (bool, bool)) -> Option<bool> {
        let shown = modal(ctx, Id::unique("workspace-dialog"), 400., |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let color = Tokens::of(ui).foreground;
            write(ui, self.title, Line::new(24., 700., color), 32.);
            let inset = if self.nested { 24. + 16. } else { 0. };
            ui.add_space(8. + 24. + 16. + inset);
            ui.vertical_centered(|ui| {
                ui.set_max_width(if self.nested { 288. } else { 326. });
                write(ui, self.body, Line::new(16., 400., color), 24.);
            });
            ui.add_space(16.);
            let (valid, enter) = more(ui);
            ui.add_space(32.);
            let answer = modal_buttons(ui, self.cancel, self.confirm, valid);
            if enter && valid { Some(true) } else { answer }
        });
        match shown.inner {
            None if shown.should_close() => Some(false),
            answer => answer,
        }
    }
}
/// The end of the command of a dialog. True if it worked.
pub(super) fn ended(sent: &mut Option<Ticket>, problem: &mut Option<String>) -> bool {
    let Some(end) = sent.as_mut().and_then(Ticket::answer) else {
        return false;
    };
    *sent = None;
    *problem = end.err();
    problem.is_none()
}
