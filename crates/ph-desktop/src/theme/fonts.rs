//! Inter as Connect ships it, and Connect's icons as a font. The files come
//! from `scripts/desktop-look.mjs`, together with their licenses.
use crate::egui::{
    Context, FontData, FontDefinitions, FontFamily, FontTweak, Ui,
    epaint::text::{FallbackRequest, FontInsert, FontProvider},
};
use egui_system_font_provider::SystemFontProvider;
use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    thread::JoinHandle,
    time::Duration,
};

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
///
/// egui asks for a font while it holds the lock of the window, and the system
/// can take long to give the list. So nothing waits for it here: until it is
/// there, the text has a box for each missing character.
#[derive(Clone, Default)]
struct Installed(Arc<List>);
#[derive(Default)]
struct List {
    fonts: OnceLock<SystemFontProvider>,
    /// It reads the list.
    work: OnceLock<JoinHandle<()>>,
    /// The work ended, and the window knows it.
    told: AtomicBool,
}
impl FontProvider for Installed {
    fn font_for(&self, request: &FallbackRequest<'_>) -> Option<FontInsert> {
        let first = request.cluster.chars().next()?;
        // An own icon that is missing, or a control character.
        if first.is_control() || matches!(first, '\u{e000}'..='\u{f8ff}' | '\u{f0000}'..) {
            return None;
        }
        if let Some(fonts) = self.0.fonts.get() {
            return fonts.font_for(request);
        }
        self.0.work.get_or_init(|| {
            let list = self.0.clone();
            std::thread::spawn(move || {
                let fonts = SystemFontProvider::new();
                // Its first answer waits for the list.
                let (cluster, family) = ("a", &FontFamily::Proportional);
                fonts.font_for(&FallbackRequest { cluster, family });
                let _ = list.fonts.set(fonts);
            })
        });
        None
    }
}
impl Installed {
    /// Draw the text again when the list is there.
    fn follow(&self, ctx: &Context) {
        let Some(work) = self.0.work.get() else {
            return;
        };
        if self.0.told.load(SeqCst) {
            return;
        }
        if !work.is_finished() {
            return ctx.request_repaint_after(Duration::from_millis(50));
        }
        self.0.told.store(true, SeqCst);
        // egui remembers which characters have no font, until it gets a provider.
        ctx.add_font_provider(Arc::new(self.clone()));
    }
    fn install(&self, ctx: &Context) {
        ctx.add_font_provider(Arc::new(self.clone()));
        let installed = self.clone();
        let follow = move |ui: &mut Ui| installed.follow(ui.ctx());
        ctx.on_end_pass("installed fonts", Arc::new(follow));
    }
}

pub(super) fn install(ctx: &Context) {
    ctx.set_fonts(definitions());
    Installed::default().install(ctx);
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
    use std::time::Instant;

    fn show(ctx: &Context, text: &str) {
        let mut output = ctx.run_ui(RawInput::default(), |ui| {
            let font = FontId::proportional(14.);
            let text = text.to_owned();
            let _ = ui.painter().layout_no_wrap(text, font, Color32::BLACK);
        });
        output.textures_delta.clear();
    }
    fn window() -> (Context, Installed) {
        let (ctx, installed) = (Context::default(), Installed::default());
        ctx.set_fonts(definitions());
        installed.install(&ctx);
        (ctx, installed)
    }

    /// The list of the fonts of a computer needs tens of megabytes.
    #[test]
    fn only_other_writing_systems_need_the_fonts_of_the_computer() {
        let (ctx, installed) = window();
        let icons: String = crate::icons::ALL.iter().map(|(_, icon)| *icon).collect();
        show(
            &ctx,
            "Quarterly review, 1 234 € – “Łódź” Größe Привет Γειά Tiếng Việt …",
        );
        show(&ctx, &icons);
        // An icon that is missing is no text of a person.
        show(&ctx, "\u{fff00}");
        assert!(installed.0.work.get().is_none());
        // The list comes later, and then the same text gets its font.
        let end = Instant::now() + Duration::from_secs(60);
        while !installed.0.told.load(SeqCst) {
            assert!(Instant::now() < end, "no list of the fonts");
            show(&ctx, "四半期レビュー");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(installed.0.fonts.get().is_some());
        show(&ctx, "四半期レビュー");
        let found = ctx.fonts(|fonts| fonts.discovered_fonts().len());
        // A computer without such a font is no error.
        let request = FallbackRequest {
            cluster: "四",
            family: &FontFamily::Proportional,
        };
        assert_eq!(found > 0, installed.font_for(&request).is_some());
    }

    /// Everything else that needs the lock of the window would wait too.
    #[test]
    fn a_slow_list_of_fonts_does_not_stop_the_window() {
        let (ctx, installed) = window();
        let (end, wait) = std::sync::mpsc::channel::<()>();
        let work = std::thread::spawn(move || wait.recv().unwrap_or_default());
        assert!(installed.0.work.set(work).is_ok());
        show(&ctx, "四半期レビュー");
        assert!(!installed.0.told.load(SeqCst));
        assert!(ctx.has_requested_repaint());
        drop(end);
    }
}
