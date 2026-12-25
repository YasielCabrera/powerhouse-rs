//! The page behind the settings button. Its frame is the one of
//! `settings-page.tsx` in Connect. It also has what Connect has no place for.
use super::*;

/// One entry of the list at the left. The pages of Connect come first, in its
/// order.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum Settings {
    #[default]
    Packages,
    Editors,
    Danger,
    About,
    Account,
    Documents,
    Sync,
    Developer,
}
impl Settings {
    const ALL: [Self; 8] = [
        Self::Packages,
        Self::Editors,
        Self::Danger,
        Self::About,
        Self::Account,
        Self::Documents,
        Self::Sync,
        Self::Developer,
    ];

    fn entry(self) -> (&'static str, &'static str) {
        match self {
            Self::Packages => (icon::LUCIDE_PACKAGE, "Package Manager"),
            Self::Editors => (icon::LUCIDE_PEN_LINE, "Default Editors"),
            Self::Danger => (icon::LUCIDE_TRIANGLE_ALERT, "Danger Zone"),
            Self::About => (icon::LUCIDE_CIRCLE_QUESTION_MARK, "About"),
            Self::Account => (icon::PERSON, "Account"),
            Self::Documents => (icon::FILES_EARMARK, "All documents"),
            Self::Sync => (icon::SYNCING, "Sync"),
            Self::Developer => (icon::BRACES, "Developer"),
        }
    }
}
/// The title of a part of a page.
pub(super) fn heading(ui: &mut Ui, value: &str) {
    write(
        ui,
        value,
        Line::new(16., 600., Tokens::of(ui).foreground),
        24.,
    );
}
pub(super) fn sentence(ui: &mut Ui, value: &str) {
    write(
        ui,
        value,
        Line::new(14., 400., Tokens::of(ui).foreground),
        20.,
    );
}
const HEADER: f32 = 61.;
const LINK: Vec2 = vec2(192., 36.);

impl Shell {
    pub(super) fn settings(&mut self, ui: &mut Ui, tab: Settings) {
        let t = Tokens::of(ui);
        let room = ui.max_rect();
        let header = room.with_max_y(room.top() + HEADER);
        let title = Line::new(20., 600., t.foreground).galley(ui, "Settings");
        let at = header.left_top() + vec2(16., 30. - title.rect.center().y);
        ui.painter().galley(at, title, t.foreground);
        let line = Stroke::new(1., t.border);
        ui.painter()
            .hline(header.x_range(), header.bottom() - 0.5, line);
        let close = Rect::from_center_size(header.right_top() + vec2(-28., 30.), vec2(24., 24.));
        let response = ui.interact(close, ui.scope_id().with("close"), Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Close"));
        icon_at(ui, close.center(), icon::XMARK_LIGHT, 24., t.foreground);
        focus(ui, &response, close, 6.);
        let escape = self.dialog.is_none()
            && !ui.ctx().egui_wants_keyboard_input()
            && ui.input(|i| i.key_pressed(Key::Escape));
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() || escape {
            self.settings = None;
        }

        let body = room.with_min_y(header.bottom());
        // Connect has the list at the side in each window, and then a narrow
        // one has almost no room for the rest.
        let narrow = rail::narrow(ui.ctx());
        let list = if narrow {
            let height = 24. + 40. * Settings::ALL.len() as f32;
            body.with_max_y(body.top() + height)
        } else {
            body.with_max_x(body.left() + 24. + LINK.x)
        };
        for (i, item) in Settings::ALL.into_iter().enumerate() {
            let top = if narrow { 12. } else { 24. };
            let corner = list.left_top() + vec2(12., top + 40. * i as f32);
            if link(ui, Rect::from_min_size(corner, LINK), item, item == tab).clicked() {
                self.settings = Some(item);
            }
        }
        let theme = if narrow {
            pos2(list.right() - 24. - 76., list.top() + 12.)
        } else {
            let theme = pos2(list.left() + 24., list.bottom() - 48.);
            let line_y = theme.y - 8.5;
            let across = Rangef::new(theme.x - 12., theme.x - 12. + LINK.x);
            ui.painter().hline(across, line_y, line);
            theme
        };
        let place = Rect::from_min_size(theme + vec2(0., 6.), vec2(90., 24.));
        ui.scope_builder(UiBuilder::new().max_rect(place), |ui| {
            let mut look = self.data.prefs.look;
            if theme_switch(ui, &mut look) {
                look.apply(ui.ctx());
                self.send(Command::Look(look));
            }
        });

        let main = if narrow {
            Rect::from_min_max(pos2(body.left(), list.bottom()), body.max).shrink(12.)
        } else {
            body.with_min_x(list.right()).shrink(24.)
        };
        ui.painter().rect_stroke(main, 8., line, StrokeKind::Inside);
        let content = UiBuilder::new().max_rect(main.shrink2(vec2(13., 13.)));
        ui.scope_builder(content, |ui| {
            let page = |ui: &mut Ui, add: &mut dyn FnMut(&mut Ui)| {
                ui.spacing_mut().item_spacing = Vec2::ZERO;
                let page = ScrollArea::vertical().id_salt(tab as u8);
                page.auto_shrink([false, false]).show(ui, add);
            };
            // These have no title of their own.
            let titled = |ui: &mut Ui, add: &mut dyn FnMut(&mut Ui)| {
                heading(ui, tab.entry().1);
                ui.add_space(8.);
                let page = ScrollArea::vertical().id_salt(tab as u8);
                page.auto_shrink([false, false]).show(ui, add);
            };
            match tab {
                Settings::Packages => {
                    ui.spacing_mut().item_spacing = Vec2::ZERO;
                    self.packages(ui);
                }
                Settings::Editors => page(ui, &mut |ui| self.default_editors(ui)),
                Settings::Danger => page(ui, &mut |ui| self.danger_zone(ui)),
                Settings::About => page(ui, &mut |ui| self.about(ui)),
                Settings::Account => titled(ui, &mut |ui| {
                    ui.set_max_width(526.);
                    let account = &self.data.account;
                    self.account.show(ui, account, &self.session.commands);
                }),
                Settings::Documents => titled(ui, &mut |ui| self.all_documents(ui)),
                Settings::Sync => titled(ui, &mut |ui| self.sync_status(ui)),
                Settings::Developer => titled(ui, &mut |ui| self.developer(ui)),
            }
        });
    }
    fn sync_status(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let (glyph, status, color) = self.status(t);
        ui.label(text(format!("{glyph}  {status}"), 14., color));
        let peers = self.data.prefs.peers.len();
        let servers = match peers {
            0 => "This workspace exchanges documents with no server.".to_owned(),
            1 => "This workspace exchanges documents with 1 server.".to_owned(),
            n => format!("This workspace exchanges documents with {n} servers."),
        };
        muted(ui, servers);
        ui.add_space(8.);
        ui.horizontal_wrapped(|ui| {
            if primary(ui, "Sync settings").clicked() {
                self.open(Dialog::Network);
            }
            if peers > 0 && !self.data.prefs.offline && secondary(ui, "Sync now").clicked() {
                self.send(Command::Sync);
            }
        });
    }
    fn developer(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let mut on = self.data.prefs.developer;
        let name = "Show the actions and the state of each document";
        ui.horizontal(|ui| {
            if toggle(ui, &mut on, name).changed() {
                self.send(Command::Developer(on));
            }
            ui.add(Label::new(text(name, 14., t.foreground)).wrap());
        });
        muted(
            ui,
            "A document then has the tabs Actions and State next to its editor. State also has a timeline that shows earlier states.",
        );
    }
}
fn link(ui: &mut Ui, rect: Rect, item: Settings, active: bool) -> Response {
    let t = Tokens::of(ui);
    let (glyph, name) = item.entry();
    let response = ui.interact(rect, ui.scope_id().with(name), Sense::click());
    response.widget_info(|| WidgetInfo::selected(Role::Button, true, active, name));
    if active || response.hovered() {
        ui.painter().rect_filled(rect, 6., t.accent);
    }
    let icon = rect.left_center() + vec2(20., 0.);
    let color = match item {
        Settings::Danger => t.destructive,
        _ => t.foreground,
    };
    icon_at(ui, icon, glyph, 16., color);
    let galley = Line::new(16., 400., color).galley(ui, name);
    let at = rect.left_center() + vec2(36., -galley.rect.center().y);
    ui.painter().galley(at, galley, color);
    focus(ui, &response, rect, 6.);
    response.on_hover_cursor(CursorIcon::PointingHand)
}
