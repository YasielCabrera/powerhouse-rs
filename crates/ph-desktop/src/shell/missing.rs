//! The documents without a model: `missing-model-banner` of Connect.
use super::*;

#[derive(Default)]
pub(super) struct Missing {
    /// The types without a model that the workspace has.
    types: Vec<String>,
    /// The list of documents that `types` came from.
    of: Option<Arc<Vec<Arc<Item>>>>,
    dismissed: bool,
    pub(super) open: bool,
}

impl Shell {
    /// Look for the types only when the list of documents is another one.
    pub(super) fn find_missing(&mut self) {
        let documents = &self.data.documents;
        let missing = &mut self.missing;
        if missing
            .of
            .as_ref()
            .is_some_and(|of| Arc::ptr_eq(of, documents))
        {
            return;
        }
        missing.of = Some(documents.clone());
        let models = &self.session.models;
        let types = documents.iter().map(|item| &item.model);
        let types: BTreeSet<_> = types.filter(|id| !models.contains_key(*id)).collect();
        if types.iter().any(|id| !missing.types.contains(id)) {
            missing.dismissed = false;
        }
        missing.types = types.into_iter().cloned().collect();
    }
    /// Connect covers the top of the page with this line. Here it moves the
    /// page down, so that no control is below it.
    pub(super) fn missing_banner(&mut self, ui: &mut Ui) {
        if self.missing.dismissed || self.missing.types.is_empty() {
            return;
        }
        let t = Tokens::of(ui);
        let fill = t.background.lerp_to_gamma(t.warning, 0.1);
        let frame = Frame::new()
            .fill(fill)
            .inner_margin(Margin::symmetric(16, 8));
        let panel = Panel::top("missing-models")
            .resizable(false)
            .show_separator_line(false)
            .frame(frame);
        panel.show(ui, |ui| {
            let words = match self.missing.types.len() {
                1 => "1 document type couldn't load (missing model).".to_owned(),
                n => format!("{n} document types couldn't load (missing models)."),
            };
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.set_height(30.);
                ui.spacing_mut().item_spacing.x = 8.;
                let (rect, close) = ui.allocate_exact_size(vec2(16., 16.), Sense::click());
                close.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Dismiss"));
                let color = state(ui, &close).1(t.warning);
                icon_at(ui, rect.center(), icon::XMARK_LIGHT, 16., color);
                focus(ui, &close, rect, 4.);
                if close.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                    self.missing.dismissed = true;
                }
                if outlined_button(ui, "View", t.warning).clicked() {
                    self.missing.open = true;
                }
                ui.with_layout(Layout::left_to_right(Align::Center), |ui| {
                    let words = text(words, 14., t.warning).line_height(Some(20.));
                    ui.add(Label::new(words).truncate());
                });
            });
        });
    }
    pub(super) fn missing_dialog(&mut self, ctx: &Context) {
        if !self.missing.open {
            return;
        }
        let mut again = false;
        let room = ctx.content_rect().height() * 0.6;
        let width = (ctx.content_rect().width() * 0.9).min(520.);
        let shown = modal(ctx, Id::unique("workspace-dialog"), width, |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let t = Tokens::of(ui);
            modal_title(ui, "Missing document models");
            ui.add_space(8.);
            divider(ui);
            ui.add_space(16.);
            let write = |ui: &mut Ui, value: &str, size: f32, line: f32| {
                let value = text(value, size, t.foreground).line_height(Some(line));
                ui.add(Label::new(value).wrap());
            };
            write(
                ui,
                "The following document types couldn't be loaded. Documents using them won't display until the underlying package is installed.",
                14.,
                20.,
            );
            ui.add_space(16.);
            if self.missing.types.is_empty() {
                write(ui, "No outstanding failures.", 14., 20.);
            }
            let list = ScrollArea::vertical().max_height(room);
            list.show(ui, |ui| {
                for (i, id) in self.missing.types.iter().enumerate() {
                    if i > 0 {
                        ui.add_space(12.);
                    }
                    let frame = Frame::new().inner_margin(16);
                    frame.show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        bold_mono(ui, id, 14., 20., t.foreground);
                        ui.add_space(4.);
                        write(ui, "No loaded package has this document type.", 12., 16.);
                        ui.add_space(8.);
                        ui.with_layout(Layout::right_to_left(Align::Min), |ui| {
                            again |= ui
                                .push_id(id, |ui| round_button(ui, "Try install again", true))
                                .inner
                                .on_hover_text("Start the app again with its packages")
                                .clicked();
                        });
                    });
                }
            });
            ui.add_space(16.);
            ui.with_layout(Layout::right_to_left(Align::Min), |ui| {
                round_button(ui, "Close", false).clicked()
            })
            .inner
        });
        if shown.inner || shown.should_close() {
            self.missing.open = false;
        }
        if again {
            self.reload(ctx);
        }
    }
}
