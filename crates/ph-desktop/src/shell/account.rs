//! The button of the account and its popover: `sidebar-login`, `sidebar-user`
//! and `account-popover` in the design system of Connect.
use super::*;
use crate::account::Change;

const LOGIN: f32 = 42.;
const USER: f32 = 40.;
/// With its line.
const WIDTH: f32 = 208.;
const COPIED: Duration = Duration::from_secs(2);

/// `shortAddress`.
fn short(address: &str) -> String {
    let start = address.get(..7);
    let end = address
        .len()
        .checked_sub(5)
        .and_then(|at| address.get(at..));
    match (start, end) {
        (Some(start), Some(end)) => format!("{start}...{end}"),
        _ => address.into(),
    }
}

impl Shell {
    pub(super) fn account_button(&mut self, ui: &mut Ui, center: Pos2) {
        let account = &self.data.account;
        let signed_in = account.expires_at.is_some();
        let name = if signed_in {
            let known = account.name.clone();
            let name = known.unwrap_or_else(|| short(&account.address));
            format!("Open Account, {name}")
        } else {
            "Open Account".to_owned()
        };
        let size = if signed_in { USER } else { LOGIN };
        // The smaller picture of a person also ends at the lower edge.
        let center = center + vec2(0., (LOGIN - size) / 2.);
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
        let own = account.picture.as_ref().filter(|_| signed_in);
        let own = own.and_then(|address| {
            let offline = self.data.prefs.offline;
            self.pictures
                .get(ui.ctx(), &self.session.executor, address, offline)
        });
        let texture = own.unwrap_or_else(|| self.assets.get(ui.ctx(), picture).clone());
        let radius = if signed_in { size / 2. } else { 0. };
        Image::new(&texture)
            .corner_radius(radius)
            .paint_at(ui, rect);
        focus(ui, &response, rect, radius.max(8.));
        ui.data_mut(|d| d.insert_temp(Id::unique("account-control"), rect.center()));
        let response = response.on_hover_cursor(CursorIcon::PointingHand);
        Popup::from_toggle_button_response(&response)
            .align(RectAlign::TOP_START)
            // At the edge of a window it moves, and does not change its side.
            .align_alternatives(&[])
            .gap(4.)
            .frame(Frame::NONE)
            .close_behavior(PopupCloseBehavior::CloseOnClickOutside)
            .show(|ui| {
                let t = Tokens::of(ui);
                raised(ui, t.popover, Some(t.border), 6., SIDEBAR, |ui| {
                    ui.set_width(WIDTH);
                    ui.spacing_mut().item_spacing = Vec2::ZERO;
                    ui.spacing_mut().interact_size = Vec2::ZERO;
                    ui.data_mut(|d| d.insert_temp(Id::unique("account-visible"), true));
                    if signed_in {
                        self.user(ui);
                    } else {
                        self.login(ui);
                    }
                });
            });
    }
    /// Start the sign-in in the browser. An earlier one that still waits ends.
    fn sign_in(&mut self) {
        self.send(Command::Account(Change::Browser));
    }
    /// `account-popover-login.tsx`.
    fn login(&mut self, ui: &mut Ui) {
        Frame::new().inner_margin(17.).show(ui, |ui| {
            let (rect, _) = ui.allocate_exact_size(vec2(WIDTH - 34., 22.), Sense::hover());
            renown(ui, rect.center());
            ui.add_space(16.);
            let size = vec2(WIDTH - 34., 28.);
            let (rect, response) = ui.allocate_exact_size(size, Sense::click());
            response.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Connect"));
            let t = Tokens::of(ui);
            let (painter, color) = state(ui, &response);
            let edge = Stroke::new(1., t.border);
            painter.rect_stroke(rect, 8., edge, StrokeKind::Inside);
            let galley = Line::new(14., 400., t.foreground).galley(ui, "Connect");
            let at = rect.center() - galley.rect.center().to_vec2();
            painter.galley_with_override_text_color(at, galley, color(t.foreground));
            focus(ui, &response, rect, 8.);
            if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                self.sign_in();
                ui.close();
            }
        });
    }
    /// `account-popover-user.tsx`.
    fn user(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let account = self.data.account.clone();
        ui.add_space(1. + 8.);
        if let Some(name) = &account.name {
            let line = Line {
                width: WIDTH - 26.,
                ..Line::new(14., 500., t.foreground)
            };
            part(ui, 20., |ui, rect| {
                let galley = line.galley(ui, name);
                let at = pos2(rect.left(), rect.center().y - galley.rect.center().y);
                ui.painter().galley(at, galley, t.foreground);
            });
        }
        ui.add_space(4.);
        self.address(ui, &account.address);
        ui.add_space(8.);
        if account.expired() {
            // Connect signs the person out then. Here their documents stay.
            line(ui);
            if row(ui, icon::RELOAD, "Sign in again", t.foreground).clicked() {
                self.sign_in();
                ui.close();
            }
        }
        line(ui);
        if row(ui, icon::ETHSCAN, "View on Etherscan", t.foreground).clicked() {
            self.browse(&format!("https://etherscan.io/address/{}", account.address));
        }
        line(ui);
        if row(ui, icon::DISCONNECT, "Disconnect", t.destructive).clicked() {
            self.send(Command::Account(Change::Logout));
            ui.close();
        }
        ui.add_space(1.);
    }
    fn address(&mut self, ui: &mut Ui, address: &str) {
        let t = Tokens::of(ui);
        let copied = self.copied.is_some_and(|since| since.elapsed() < COPIED);
        let response = part(ui, 16., |ui, rect| {
            let response = ui.interact(rect, ui.scope_id().with("copy"), Sense::click());
            response.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Copy address"));
            let (painter, color) = state(ui, &response);
            let line = Line::new(12., 500., t.foreground);
            let draw = |value: &str, left: f32| {
                let galley = line.galley(ui, value);
                let at = pos2(left, rect.center().y - galley.rect.center().y);
                let end = left + galley.size().x;
                painter.galley_with_override_text_color(at, galley, color(t.foreground));
                end
            };
            if copied {
                draw("Copied to clipboard!", rect.left());
            } else {
                let end = draw(&short(address), rect.left());
                let middle = pos2(end + 4. + 7., rect.center().y);
                icon_at(
                    ui,
                    middle,
                    icon::FILES_EARMARK,
                    14.,
                    Color32::from_rgb(0x9e, 0xa0, 0xa1),
                );
            }
            focus(ui, &response, rect, 2.);
            response
        });
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            ui.ctx().copy_text(address.into());
            self.copied = Some(Instant::now());
        }
        if let Some(since) = self.copied {
            ui.ctx()
                .request_repaint_after(COPIED.saturating_sub(since.elapsed()));
        }
    }
}
/// The logo of Renown: `RenownLight`, 83 points wide.
fn renown(ui: &Ui, center: Pos2) {
    let t = Tokens::of(ui);
    icon_at(ui, center, icon::RENOWN_LIGHT, 83., t.foreground);
    let line = Line {
        icon: 83.,
        ..Line::new(83., 400., Color32::WHITE)
    };
    let mut galley = (*line.galley(ui, icon::RENOWN_STAR)).clone();
    let at = center - galley.rect.center().to_vec2();
    // The gradient of the picture, in points from the middle of the logo.
    let (from, to) = (
        vec2(77.155 - 41.5, -0.769 - 11.),
        vec2(72.255 - 41.5, 11.378 - 11.),
    );
    let [green, blue] = [
        Color32::from_rgb(0x21, 0xff, 0xb4),
        Color32::from_rgb(0, 0x80, 0xff),
    ];
    for placed in &mut galley.rows {
        let above = placed.pos.to_vec2();
        let row = Arc::make_mut(&mut placed.row);
        for vertex in &mut row.visuals.mesh.vertices {
            let place = at + above + vertex.pos.to_vec2() - center;
            let part = (place - from).dot(to - from) / (to - from).length_sq();
            vertex.color = green.lerp_to_gamma(blue, part.clamp(0., 1.));
        }
    }
    ui.painter().galley(at, Arc::new(galley), Color32::WHITE);
}
/// A part of the popover with this height, inside its margins.
fn part<R>(ui: &mut Ui, height: f32, add: impl FnOnce(&mut Ui, Rect) -> R) -> R {
    let (rect, _) = ui.allocate_exact_size(vec2(WIDTH, height), Sense::hover());
    add(ui, rect.shrink2(vec2(13., 0.)))
}
fn line(ui: &mut Ui) {
    let (rect, _) = ui.allocate_exact_size(vec2(WIDTH, 1.), Sense::hover());
    let color = Tokens::of(ui).border;
    ui.painter().rect_filled(rect, 0., color);
}
/// An icon and its words, as wide as the popover.
fn row(ui: &mut Ui, glyph: &str, name: &str, color: Color32) -> Response {
    ui.add_space(8.);
    let response = part(ui, 20., |ui, rect| {
        let response = ui.interact(rect, ui.scope_id().with(name), Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, name));
        let (painter, shown) = state(ui, &response);
        let color = shown(color);
        icon_at(ui, rect.left_center() + vec2(7., 0.), glyph, 14., color);
        let galley = Line::new(14., 400., color).galley(ui, name);
        let at = rect.left_center() + vec2(22., -galley.rect.center().y);
        painter.galley(at, galley, color);
        focus(ui, &response, rect, 2.);
        response
    });
    ui.add_space(8.);
    response.on_hover_cursor(CursorIcon::PointingHand)
}
