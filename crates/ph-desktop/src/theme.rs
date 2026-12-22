//! Light theme and controls shared with application-owned windows.
use crate::egui::{self, *};
pub(crate) use egui_phosphor::regular as icon;
pub const INK: Color32 = Color32::from_rgb(26, 43, 44);
pub const MUTED: Color32 = Color32::from_rgb(90, 109, 110);
pub const FAINT: Color32 = Color32::from_rgb(115, 130, 131);
pub const LINE: Color32 = Color32::from_rgb(221, 228, 225);
pub const TINT: Color32 = Color32::from_rgb(244, 247, 246);
pub const PALE: Color32 = Color32::from_rgb(222, 239, 230);
pub const GREEN: Color32 = Color32::from_rgb(23, 104, 79);
pub const WHITE: Color32 = Color32::WHITE;
pub const WARN: Color32 = Color32::from_rgb(157, 64, 41);
pub fn configure(ctx: &Context) {
    ctx.set_theme(Theme::Light);
    let mut fonts = FontDefinitions::default();
    for file in [
        "/System/Library/Fonts/SFNS.ttf",
        "C:/Windows/Fonts/segoeui.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ] {
        if let Ok(bytes) = std::fs::read(file) {
            fonts
                .font_data
                .insert("native".into(), FontData::from_owned(bytes).into());
            fonts
                .families
                .get_mut(&FontFamily::Proportional)
                .unwrap()
                .insert(0, "native".into());
            break;
        }
    }
    egui_phosphor::add_to_fonts(&mut fonts, egui_phosphor::Variant::Regular);
    ctx.set_fonts(fonts);
    egui_extras::install_image_loaders(ctx);
    let mut style = (*ctx.global_style()).clone();
    style
        .text_styles
        .insert(TextStyle::Body, FontId::proportional(14.0));
    style
        .text_styles
        .insert(TextStyle::Button, FontId::proportional(14.0));
    style
        .text_styles
        .insert(TextStyle::Heading, FontId::proportional(22.0));
    style
        .text_styles
        .insert(TextStyle::Small, FontId::proportional(12.0));
    style.spacing.item_spacing = vec2(8., 7.);
    style.spacing.button_padding = vec2(10., 6.);
    style.spacing.interact_size.y = 28.;
    let v = &mut style.visuals;
    *v = Visuals::light();
    v.panel_fill = WHITE;
    v.window_fill = WHITE;
    v.override_text_color = Some(INK);
    v.selection.bg_fill = PALE;
    v.selection.stroke = Stroke::new(1.0, GREEN);
    v.widgets.inactive.weak_bg_fill = TINT;
    v.widgets.inactive.bg_stroke = Stroke::new(1., LINE);
    v.widgets.noninteractive.bg_stroke = Stroke::new(1., LINE);
    v.widgets.hovered.weak_bg_fill = PALE;
    v.widgets.hovered.bg_stroke = Stroke::new(1., GREEN);
    v.widgets.active.weak_bg_fill = PALE;
    v.widgets.active.bg_stroke = Stroke::new(1., GREEN);
    v.extreme_bg_color = WHITE;
    v.faint_bg_color = TINT;
    v.hyperlink_color = GREEN;
    ctx.set_global_style(style);
}
pub fn text(value: impl Into<String>, size: f32, color: Color32) -> RichText {
    RichText::new(value).size(size).color(color)
}
pub fn muted(ui: &mut Ui, value: impl Into<String>) {
    ui.label(text(value, 12.5, MUTED));
}
pub fn label(ui: &mut Ui, value: impl Into<String>) {
    ui.label(text(value, 12.0, MUTED).strong());
}
pub fn primary(ui: &mut Ui, value: impl Into<String>) -> Response {
    ui.add(
        Button::new(text(value, 14., WHITE).strong())
            .min_size(vec2(0., 34.))
            .corner_radius(7)
            .fill(GREEN)
            .stroke(Stroke::NONE),
    )
}
pub fn secondary(ui: &mut Ui, value: impl Into<String>) -> Response {
    ui.add(
        Button::new(text(value, 13.5, INK))
            .min_size(vec2(0., 32.))
            .corner_radius(7)
            .fill(WHITE)
            .stroke(Stroke::new(1., LINE)),
    )
}
pub fn tool(ui: &mut Ui, glyph: &str, hint: &str) -> Response {
    ui.add(
        Button::new(text(glyph, 19., MUTED))
            .min_size(vec2(29., 29.))
            .frame_when_inactive(false),
    )
    .on_hover_text(hint)
}
pub fn pill(ui: &mut Ui, value: &str) {
    Frame::new()
        .fill(PALE)
        .inner_margin(Margin::symmetric(8, 4))
        .corner_radius(6)
        .show(ui, |ui| {
            ui.label(text(value, 12., GREEN));
        });
}
pub fn divider(ui: &mut Ui) {
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 1.), Sense::hover());
    ui.painter()
        .hline(rect.x_range(), rect.top(), Stroke::new(1., LINE));
}
pub fn group() -> Frame {
    Frame::new()
        .fill(WHITE)
        .stroke(Stroke::new(1., LINE))
        .corner_radius(10)
        .inner_margin(16)
}
pub fn row(ui: &mut Ui, glyph: &str, name: &str, active: bool) -> Response {
    let color = if active { GREEN } else { INK };
    let (rect, r) = ui.allocate_exact_size(vec2(ui.available_width(), 35.), Sense::click());
    r.widget_info(|| WidgetInfo::selected(Role::Button, ui.is_enabled(), active, name));
    let p = ui.painter().with_clip_rect(rect.intersect(ui.clip_rect()));
    if active || r.hovered() || r.has_focus() {
        p.rect_filled(
            rect,
            7,
            if active {
                PALE
            } else {
                Color32::from_rgb(233, 239, 236)
            },
        );
    }
    p.text(
        pos2(rect.left() + 19., rect.center().y),
        Align2::CENTER_CENTER,
        glyph,
        FontId::proportional(18.),
        if active { GREEN } else { MUTED },
    );
    let galley = p.layout(
        name.into(),
        FontId::proportional(14.2),
        color,
        f32::INFINITY,
    );
    let mut name = name.to_owned();
    if galley.size().x > rect.width() - 43. {
        while name.chars().count() > 1
            && p.layout(
                format!("{name}…"),
                FontId::proportional(14.2),
                color,
                f32::INFINITY,
            )
            .size()
            .x > rect.width() - 43.
        {
            name.pop();
        }
        name.push('…');
    }
    p.text(
        pos2(rect.left() + 38., rect.center().y),
        Align2::LEFT_CENTER,
        name,
        FontId::proportional(14.2),
        color,
    );
    r.on_hover_cursor(egui::CursorIcon::PointingHand)
}
pub fn glyph(model: &str) -> &'static str {
    match model {
        ph_examples::SPRINT => icon::LIST_CHECKS,
        ph_examples::LEDGER => icon::STACK,
        ph_examples::files::ID => icon::PAPERCLIP,
        ph_drive::DRIVE | ph_examples::DRIVE => icon::HARD_DRIVES,
        ph_sdk::system_models::GROUP => icon::USERS_THREE,
        _ => icon::FILE_TEXT,
    }
}
pub fn date(value: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|d| {
            d.with_timezone(&chrono::Local)
                .format("%b %-d, %H:%M")
                .to_string()
        })
        .unwrap_or_else(|_| value.to_string())
}
pub fn terse(id: &str) -> String {
    if id.chars().count() <= 17 {
        return id.to_string();
    }
    let start: String = id.chars().take(8).collect();
    let end: String = id.chars().skip(id.chars().count() - 6).collect();
    format!("{start}…{end}")
}
