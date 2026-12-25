//! Inter as Connect ships it, and Connect's icons as a font. The files come
//! from `scripts/desktop-look.mjs`, together with their licenses.
use crate::egui::{
    Context, FontData, FontDefinitions, FontFamily, FontTweak,
    epaint::text::{FallbackRequest, FontInsert, FontProvider},
};
use egui_system_font_provider::SystemFontProvider;
use std::sync::{Arc, OnceLock};

/// Connect loads these parts of Inter one by one. Here each part follows the
/// one before it, for the characters that it does not have.
const INTER: [(&str, &[u8]); 7] = [
    ("inter", include_bytes!("../../assets/inter/latin.ttf")),
    (
        "inter-latin-ext",
        include_bytes!("../../assets/inter/latin-ext.ttf"),
    ),
    (
        "inter-cyrillic",
        include_bytes!("../../assets/inter/cyrillic.ttf"),
    ),
    (
        "inter-cyrillic-ext",
        include_bytes!("../../assets/inter/cyrillic-ext.ttf"),
    ),
    (
        "inter-greek",
        include_bytes!("../../assets/inter/greek.ttf"),
    ),
    (
        "inter-greek-ext",
        include_bytes!("../../assets/inter/greek-ext.ttf"),
    ),
    (
        "inter-vietnamese",
        include_bytes!("../../assets/inter/vietnamese.ttf"),
    ),
];

/// The fonts of the computer, for writing systems that Inter does not have.
/// The list of them needs time and memory, so nothing reads it before the
/// first text that needs it.
#[derive(Default)]
struct Installed(OnceLock<SystemFontProvider>);
impl FontProvider for Installed {
    fn font_for(&self, request: &FallbackRequest<'_>) -> Option<FontInsert> {
        let first = request.cluster.chars().next()?;
        // An own icon that is missing, or a control character.
        if first.is_control() || matches!(first, '\u{e000}'..='\u{f8ff}' | '\u{f0000}'..) {
            return None;
        }
        let provider = self.0.get_or_init(SystemFontProvider::new);
        provider.font_for(request)
    }
}

pub(super) fn install(ctx: &Context) {
    ctx.set_fonts(definitions());
    ctx.add_font_provider(Arc::new(Installed::default()));
}
fn definitions() -> FontDefinitions {
    let mut fonts = FontDefinitions::empty();
    let mut add = |name: &str, bytes: &'static [u8], tweak: FontTweak| {
        let data = FontData::from_static(bytes).tweak(tweak);
        fonts.font_data.insert(name.into(), data.into());
        name.to_owned()
    };
    // Browsers on macOS never move an outline to the pixels.
    let text = FontTweak {
        hinting: cfg!(target_os = "macos").then_some(false),
        ..Default::default()
    };
    let shape = FontTweak {
        hinting: Some(false),
        ..Default::default()
    };
    let inter = INTER.map(|(name, bytes)| add(name, bytes, text.clone()));
    let icons = add(
        "connect-icons",
        include_bytes!("../../assets/icons/icons.ttf"),
        shape,
    );
    // The arrows and marks that egui draws in its own controls.
    let marks = add("egui-icons", epaint_default_fonts::EGUI_ICONS, text.clone());
    let mono = add("hack", epaint_default_fonts::HACK_REGULAR, text);
    let shared = [icons, marks];
    let proportional = [&inter[..], &shared, std::slice::from_ref(&mono)].concat();
    let monospace = [&[mono][..], &inter, &shared].concat();
    fonts
        .families
        .insert(FontFamily::Proportional, proportional);
    fonts.families.insert(FontFamily::Monospace, monospace);
    fonts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egui::{Color32, FontId, RawInput};

    /// The list of the fonts of a computer needs tens of megabytes.
    #[test]
    fn only_other_writing_systems_need_the_fonts_of_the_computer() {
        let ctx = Context::default();
        ctx.set_fonts(definitions());
        let installed = Arc::new(Installed::default());
        ctx.add_font_provider(installed.clone());
        let show = |text: &str| {
            let mut output = ctx.run_ui(RawInput::default(), |ui| {
                let font = FontId::proportional(14.);
                let text = text.to_owned();
                let _ = ui.painter().layout_no_wrap(text, font, Color32::BLACK);
            });
            output.textures_delta.clear();
        };
        let icons: String = crate::icons::ALL.iter().map(|(_, icon)| *icon).collect();
        show("Quarterly review, 1 234 € – “Łódź” Größe Привет Γειά Tiếng Việt …");
        show(&icons);
        // An icon that is missing is no text of a person.
        show("\u{fff00}");
        assert!(installed.0.get().is_none());
        show("四半期レビュー");
        assert!(installed.0.get().is_some());
    }
}
