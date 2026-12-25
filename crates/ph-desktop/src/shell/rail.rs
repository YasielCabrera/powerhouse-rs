//! The strip at the left with the drives, the account and the settings. In a
//! narrow window it is a bar below the page. The sizes are those of
//! `sidebar/` in the design system of Connect.
use super::{pictures::Mark, *};
use crate::theme::{DARK, TOOLTIP};

/// Connect calls this width `sm`.
const NARROW: f32 = 640.;
const WIDTH: f32 = 58.;
const ITEM: f32 = 64.;
const NARROW_ITEM: f32 = 56.;
const FOOTER: f32 = 164.;
const NARROW_FOOTER: f32 = 130.;
const LOGIN: f32 = 42.;

pub(super) fn narrow(ctx: &Context) -> bool {
    ctx.content_rect().width() < NARROW
}
/// The connections of this drive.
pub(super) fn peers<'a>(
    data: &'a Snapshot,
    drive: &DocumentKey,
) -> impl Iterator<Item = &'a ph_runtime::Peer> {
    let peers = data.prefs.peers.iter();
    peers.filter(|peer| peer.drive == drive.document_id && peer.branch == drive.branch)
}
pub(super) fn drive_icon(data: &Snapshot, drive: &DocumentKey) -> &'static str {
    if peers(data, drive).next().is_some() {
        icon::SERVER
    } else {
        icon::HDD
    }
}

impl Shell {
    pub(super) fn rail(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let frame = Frame::new().fill(t.background);
        if narrow(ui.ctx()) {
            Panel::bottom("rail")
                .exact_size(ITEM)
                .resizable(false)
                .show_separator_line(false)
                .frame(frame)
                .show(ui, |ui| self.bar(ui));
        } else {
            Panel::left("rail")
                .exact_size(WIDTH)
                .resizable(false)
                .show_separator_line(false)
                .frame(frame)
                .show(ui, |ui| self.strip(ui));
        }
    }
    fn strip(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let whole = ui.max_rect();
        // The dark theme has no line.
        let line = if t.background == DARK.background {
            0.
        } else {
            1.
        };
        let footer = whole.bottom() - FOOTER - line;
        let list = whole.with_max_y(footer.max(whole.top() + ITEM));
        // It is behind the icons.
        let below = ui.painter().add(epaint::Shape::Noop);
        let output = ui.scope_builder(UiBuilder::new().max_rect(list), |ui| {
            ScrollArea::vertical()
                .id_salt("drives")
                .scroll_bar_visibility(scroll_area::ScrollBarVisibility::AlwaysHidden)
                .auto_shrink([false, false])
                .show(ui, |ui| self.items(ui, vec2(WIDTH, ITEM)))
        });
        let output = output.inner;
        let hidden =
            output.content_size.y - output.state.unclamped_offset().y - output.inner_rect.height();
        if hidden > 1. {
            let shade = shade(list.with_min_y(list.bottom() - 48.));
            ui.painter().set(below, shade);
        }
        if line > 0. {
            let line = Stroke::new(1., t.border);
            ui.painter().hline(whole.x_range(), footer + 0.5, line);
        }
        let top = footer + line + 16.;
        let middle = whole.center().x;
        self.home_button(ui, pos2(middle, top + 12.));
        self.account_button(ui, pos2(middle, top + 24. + 24. + LOGIN / 2.));
        self.settings_button(ui, pos2(middle, whole.bottom() - 28.));
    }
    fn bar(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let whole = ui.max_rect();
        let line = if t.background == DARK.background {
            0.
        } else {
            1.
        };
        let footer = whole.right() - NARROW_FOOTER - line;
        ui.scope_builder(UiBuilder::new().max_rect(whole.with_max_x(footer)), |ui| {
            ScrollArea::horizontal()
                .id_salt("drives")
                .scroll_bar_visibility(scroll_area::ScrollBarVisibility::AlwaysHidden)
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.horizontal(|ui| self.items(ui, vec2(NARROW_ITEM, ITEM)));
                });
        });
        if line > 0. {
            let line = Stroke::new(1., t.border);
            ui.painter().vline(footer + 0.5, whole.y_range(), line);
        }
        let left = footer + line + 8.;
        let middle = whole.center().y;
        self.home_button(ui, pos2(left + 12., middle));
        // Connect puts it 3 px above the middle.
        let login = pos2(left + 24. + 12. + LOGIN / 2., middle - 3.);
        self.account_button(ui, login);
        self.settings_button(ui, pos2(whole.right() - 20., middle));
    }
    /// The drives, and the button for a new one.
    fn items(&mut self, ui: &mut Ui, size: Vec2) {
        ui.spacing_mut().item_spacing = Vec2::ZERO;
        let data = self.data.clone();
        for drive in self.data.drives.clone().iter() {
            let place = Rect::from_min_size(ui.cursor().min, size);
            let mark = self.mark(ui, drive, place);
            let active = data.prefs.drive.as_ref() == Some(&drive.key)
                || data.prefs.selected.as_ref() == Some(&drive.key);
            // The settings are a place of their own.
            let active = active && self.page() != Page::Settings;
            let response = item(ui, size, &mark, &drive.title, active);
            if response.clicked() {
                self.select(drive);
            }
            context_menu(&response, |ui| self.document_menu(ui, drive));
        }
        let plus = Mark::Glyph(icon::PLUS_SQUARE);
        if item(ui, size, &plus, "Create New Drive", false).clicked() {
            self.open(Dialog::Drive);
        }
    }
    fn home_button(&mut self, ui: &mut Ui, center: Pos2) {
        let color = Tokens::of(ui).muted_foreground;
        if small(ui, center, icon::CONNECT_SMALL, "Home", color, false).clicked() {
            self.settings = None;
            self.go(None, None);
        }
    }
    fn settings_button(&mut self, ui: &mut Ui, center: Pos2) {
        let color = Tokens::of(ui).foreground;
        let active = self.settings.is_some();
        if small(ui, center, icon::LUCIDE_SETTINGS, "Settings", color, active).clicked() {
            self.open_settings();
        }
    }
    fn account_button(&mut self, ui: &mut Ui, center: Pos2) {
        let account = &self.data.account;
        let signed_in = account.expires_at.is_some();
        let name = if signed_in {
            format!("Open Account, {}", terse(&account.address))
        } else {
            "Open Account".to_owned()
        };
        let size = if signed_in { 40. } else { LOGIN };
        let rect = Rect::from_center_size(center, Vec2::splat(size));
        let response = ui.interact(rect, ui.scope_id().with("account"), Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, &name));
        let dark = ui.visuals().dark_mode;
        let picture = match (signed_in, dark, response.hovered() || response.has_focus()) {
            (true, ..) => Asset::Avatar,
            (_, false, false) => Asset::Login,
            (_, false, true) => Asset::LoginHover,
            (_, true, false) => Asset::LoginDark,
            (_, true, true) => Asset::LoginDarkHover,
        };
        let radius = if signed_in { size / 2. } else { 0. };
        let texture = self.assets.get(ui.ctx(), picture);
        Image::new(texture).corner_radius(radius).paint_at(ui, rect);
        focus(ui, &response, rect, radius.max(8.));
        ui.data_mut(|d| d.insert_temp(Id::unique("account-control"), rect.center()));
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            self.open(Dialog::Account);
        }
    }
}
/// One icon of the strip. The person sees its name when the pointer is there.
fn item(ui: &mut Ui, size: Vec2, mark: &Mark, name: &str, active: bool) -> Response {
    let t = Tokens::of(ui);
    let (rect, response) = ui.allocate_exact_size(size, Sense::click());
    response.widget_info(|| WidgetInfo::selected(Role::Button, true, active, name));
    if response.gained_focus() {
        response.scroll_to_me(None);
    }
    if ui.is_rect_visible(rect) {
        let painter = ui.painter();
        let line = |height: f32, color: Color32| {
            let rect = Rect::from_center_size(rect.left_center(), vec2(8., height));
            let corners = CornerRadius {
                ne: 4,
                se: 4,
                ..Default::default()
            };
            painter.rect_filled(rect.with_min_x(rect.center().x), corners, color);
        };
        let wide = !narrow(ui.ctx());
        let color = if active {
            painter.rect_filled(rect, 0., t.accent);
            if wide {
                line(40., t.info);
            }
            t.accent_foreground
        } else {
            if wide && response.hovered() {
                line(24., t.secondary);
            }
            t.foreground
        };
        mark.draw(ui, rect.center(), color, |color| color);
        focus(ui, &response, rect.shrink(3.), 6.);
    }
    let mut tip = Tooltip::for_enabled(&response);
    let place = tip.popup.align(RectAlign::RIGHT).gap(12.);
    tip.popup = place.frame(Frame::NONE);
    tip.show(|ui| rail_tip(ui, name));
    response.on_hover_cursor(CursorIcon::PointingHand)
}
fn small(
    ui: &mut Ui,
    center: Pos2,
    glyph: &str,
    name: &str,
    color: Color32,
    active: bool,
) -> Response {
    let rect = Rect::from_center_size(center, vec2(24., 24.));
    let response = ui.interact(rect, ui.scope_id().with(name), Sense::click());
    response.widget_info(|| WidgetInfo::selected(Role::Button, true, active, name));
    if active {
        let color = Tokens::of(ui).accent;
        ui.painter().rect_filled(rect, 6., color);
    }
    icon_at(ui, center, glyph, 24., color);
    focus(ui, &response, rect, 6.);
    response.on_hover_cursor(CursorIcon::PointingHand)
}
/// The sign that more drives follow below: the inner shadow of CSS in a box
/// of this size.
fn shade(rect: Rect) -> Mesh {
    // `inset 0 -33px 32px -16px rgba(0,0,0,0.1)`
    let hole = rect.translate(vec2(0., -33.)).expand(16.);
    grid(rect, vec2(WIDTH / 8., 4.), |at| {
        Color32::from_black_alpha(26).gamma_multiply(1. - covered(at, hole, 16.))
    })
}
/// The name of an icon, as `sidebar-item.tsx` shows it.
fn rail_tip(ui: &mut Ui, name: &str) {
    let t = Tokens::of(ui);
    raised(ui, t.primary, None, 8., TOOLTIP, |ui| {
        let line = Line {
            width: (ui.ctx().content_rect().width() - WIDTH - 40.).max(80.),
            ..Line::new(14., 400., t.primary_foreground)
        };
        let galley = line.galley(ui, name);
        let size = vec2(galley.size().x + 24., 36.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        let at = rect.center() - galley.rect.center().to_vec2();
        ui.painter().galley(at, galley, t.primary_foreground);
    });
}
