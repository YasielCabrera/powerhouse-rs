//! The look of Connect for native windows: its colors, fonts, icons and
//! controls. Read the colors with [`Tokens::of`] in each frame, because the
//! person can switch between the light and the dark theme.
use crate::{
    egui::{self, epaint::text::VariationCoords, *},
    icons as icon,
};
mod controls;
mod fonts;
pub(crate) mod json;
mod tokens;
pub use controls::*;
use serde::{Deserialize, Serialize};
pub use tokens::*;

/// The colors of one theme, with the names that Connect gives them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tokens {
    pub background: Color32,
    pub foreground: Color32,
    pub card: Color32,
    pub card_foreground: Color32,
    pub popover: Color32,
    pub popover_foreground: Color32,
    pub primary: Color32,
    pub primary_foreground: Color32,
    pub secondary: Color32,
    pub secondary_foreground: Color32,
    pub muted: Color32,
    pub muted_foreground: Color32,
    pub accent: Color32,
    pub accent_foreground: Color32,
    pub border: Color32,
    pub input: Color32,
    pub ring: Color32,
    pub destructive: Color32,
    pub destructive_foreground: Color32,
    pub info: Color32,
    pub info_foreground: Color32,
    pub success: Color32,
    pub success_foreground: Color32,
    pub warning: Color32,
    pub warning_foreground: Color32,
    /// The brightness of a control below the pointer.
    pub hover: f32,
    /// The brightness of a control while the person presses it.
    pub active: f32,
    /// The opacity of a control that does not react.
    pub disabled: f32,
    /// The shadows of a dialog.
    pub modal: &'static [Shadow],
}
impl Tokens {
    /// The colors of the theme that this part of the window has now.
    pub fn of(ui: &Ui) -> &'static Self {
        Self::in_mode(ui.visuals().dark_mode)
    }
    pub(crate) fn in_mode(dark: bool) -> &'static Self {
        if dark { &DARK } else { &LIGHT }
    }
}

/// A shadow as CSS describes it. The spread can be negative.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Shadow {
    pub offset: Vec2,
    pub blur: f32,
    pub spread: f32,
    pub color: Color32,
}

/// The theme that a person selected. The names are those of Connect.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Look {
    Light,
    Dark,
    /// The theme of the computer, also when it changes.
    #[default]
    System,
}
impl Look {
    pub fn apply(self, ctx: &Context) {
        ctx.set_theme(match self {
            Self::Light => ThemePreference::Light,
            Self::Dark => ThemePreference::Dark,
            Self::System => ThemePreference::System,
        });
    }
}

/// Install the fonts, the icons and both themes. The theme of the computer
/// selects the first one.
pub fn configure(ctx: &Context) {
    fonts::install(ctx);
    ctx.options_mut(|options| options.fallback_theme = Theme::Light);
    Look::System.apply(ctx);
    for theme in [Theme::Light, Theme::Dark] {
        let style = style(theme, (*ctx.style_of(theme)).clone());
        ctx.set_style_of(theme, style);
    }
}
/// Colors and sizes for the controls of egui, so that an editor that uses
/// them directly agrees with the rest of the window.
fn style(theme: Theme, mut style: Style) -> Style {
    let t = Tokens::in_mode(theme == Theme::Dark);
    for (name, size) in [
        (TextStyle::Small, 12.),
        (TextStyle::Body, 14.),
        (TextStyle::Button, 14.),
        (TextStyle::Heading, 24.),
    ] {
        style.text_styles.insert(name, FontId::proportional(size));
    }
    let mono = FontId::monospace(13.);
    style.text_styles.insert(TextStyle::Monospace, mono);
    let spacing = &mut style.spacing;
    spacing.item_spacing = vec2(8., 8.);
    spacing.button_padding = vec2(12., 8.);
    spacing.interact_size.y = 32.;
    spacing.icon_width = 16.;
    spacing.icon_width_inner = 10.;
    spacing.menu_margin = Margin::same(8);
    // Connect cuts a list at its edge.
    spacing.scroll.fade.strength = 0.;
    let v = &mut style.visuals;
    v.panel_fill = t.background;
    v.window_fill = t.popover;
    v.window_stroke = Stroke::new(1., t.border);
    v.window_corner_radius = 12.into();
    v.menu_corner_radius = 12.into();
    v.window_shadow = shadow(t.modal[0]);
    v.popup_shadow = shadow(LARGE[0]);
    v.override_text_color = Some(t.foreground);
    v.weak_text_color = Some(t.muted_foreground);
    // The one of a browser, in both themes.
    v.selection.bg_fill = Color32::from_rgba_unmultiplied(128, 188, 255, 153);
    v.selection.stroke = Stroke::new(1., t.foreground);
    v.extreme_bg_color = t.background;
    v.text_edit_bg_color = Some(t.background);
    v.faint_bg_color = t.muted;
    v.hyperlink_color = t.info;
    v.error_fg_color = t.destructive;
    v.warn_fg_color = t.warning;
    let line = Stroke::new(1., t.border);
    let widgets = &mut v.widgets;
    for (state, fill) in [
        (&mut widgets.noninteractive, t.background),
        (&mut widgets.inactive, t.background),
        (&mut widgets.hovered, t.accent),
        (&mut widgets.active, t.accent),
        (&mut widgets.open, t.accent),
    ] {
        state.weak_bg_fill = fill;
        state.bg_fill = t.muted;
        state.bg_stroke = line;
        state.fg_stroke = Stroke::new(1.5, t.foreground);
        state.corner_radius = 6.into();
        state.expansion = 0.;
    }
    style
}

/// Text in Inter. Browsers draw large text with the optical size of the font,
/// and so does this.
pub fn text(value: impl Into<String>, size: f32, color: Color32) -> RichText {
    RichText::new(value)
        .size(size)
        .color(color)
        .variation("opsz", size.clamp(14., 32.))
}
/// Text with a weight: 500 is medium, 600 is semibold and 700 is bold.
pub fn weighted(value: impl Into<String>, size: f32, weight: f32, color: Color32) -> RichText {
    text(value, size, color).variation("wght", weight)
}
pub(crate) fn coords(size: f32, weight: f32) -> VariationCoords {
    VariationCoords::new([("opsz", size.clamp(14., 32.)), ("wght", weight)])
}
pub fn muted(ui: &mut Ui, value: impl Into<String>) {
    let color = Tokens::of(ui).muted_foreground;
    ui.label(text(value, 12., color));
}
pub fn label(ui: &mut Ui, value: impl Into<String>) {
    let color = Tokens::of(ui).muted_foreground;
    ui.label(weighted(value, 12., 500., color));
}
pub fn divider(ui: &mut Ui) {
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 1.), Sense::hover());
    let line = Stroke::new(1., Tokens::of(ui).border);
    ui.painter().hline(rect.x_range(), rect.center().y, line);
}
/// A frame around things that belong together.
pub fn group(ui: &Ui) -> Frame {
    let t = Tokens::of(ui);
    Frame::new()
        .fill(t.card)
        .stroke(Stroke::new(1., t.border))
        .corner_radius(8)
        .inner_margin(16)
}
/// The icon of a document of this model.
pub fn glyph(model: &str) -> &'static str {
    match model {
        ph_drive::DRIVE | ph_examples::DRIVE => icon::HDD,
        ph_sdk::system_models::GROUP => icon::PEOPLE,
        _ => icon::FILE,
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
/// The nearest shadow that egui can draw.
fn shadow(css: Shadow) -> egui::Shadow {
    egui::Shadow {
        offset: [css.offset.x as i8, css.offset.y as i8],
        blur: css.blur as u8,
        spread: css.spread.max(0.) as u8,
        color: css.color,
    }
}
