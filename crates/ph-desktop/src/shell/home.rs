//! The start screen: one tile for each drive above a soft gradient. The sizes
//! are those of `home-screen/` in the design system of Connect.
use super::{pictures::Mark, *};

const TILE: Vec2 = vec2(160., 96.);
const GAP: f32 = 16.;
const MARGIN: f32 = 32.;
/// Between the top of the page and the first tile.
const TOP: f32 = 80.;
/// The widths that a page of Connect can have.
const PAGES: [f32; 5] = [640., 768., 1024., 1280., 1536.];

/// The page in the middle of the window.
fn container(room: Rect, window: f32) -> Rect {
    let page = PAGES.into_iter().rev().find(|width| *width <= window);
    let width = page.unwrap_or(room.width()).min(room.width());
    Rect::from_center_size(room.center(), vec2(width, room.height()))
}
/// The top left corners of so many tiles, from the corner of the page.
fn places(count: usize, width: f32) -> impl Iterator<Item = Vec2> {
    let room = width - 2. * MARGIN;
    let columns = (((room + GAP) / (TILE.x + GAP)).floor() as usize).max(1);
    (0..count).map(move |i| {
        let (row, column) = (i / columns, i % columns);
        let tiles = columns.min(count - row * columns) as f32;
        let used = tiles * (TILE.x + GAP) - GAP;
        let left = MARGIN + (room - used) / 2.;
        vec2(
            left + column as f32 * (TILE.x + GAP),
            TOP + row as f32 * (TILE.y + GAP),
        )
    })
}

impl Shell {
    pub(super) fn home(&mut self, ui: &mut Ui) {
        let room = ui.max_rect();
        let page = container(room, ui.ctx().content_rect().width());
        self.gradient.show(ui, room.with_min_x(page.left()));
        ScrollArea::vertical()
            .id_salt("home")
            .auto_shrink([false, false])
            .show(ui, |ui| {
                let drives = self.data.drives.clone();
                let origin = pos2(page.left(), ui.cursor().top());
                let mut end = 0.;
                let last = drives.len();
                for (i, place) in places(last + 1, page.width()).enumerate() {
                    let rect = Rect::from_min_size(origin + place, TILE);
                    end = place.y + TILE.y + MARGIN;
                    if i == last {
                        let name = "Create New Drive";
                        let plus = Mark::Glyph(icon::PLUS_SQUARE);
                        if tile(ui, rect, i, &plus, name, None).clicked() {
                            self.open(Dialog::Drive);
                        }
                        break;
                    }
                    let drive = &drives[i];
                    let mark = self.mark(ui, drive, rect);
                    let about = Some("Drive Explorer App");
                    let response = tile(ui, rect, i, &mark, &drive.title, about);
                    if response.clicked() {
                        self.select(drive);
                    }
                    context_menu(&response, |ui| self.document_menu(ui, drive));
                }
                ui.allocate_space(vec2(ui.available_width(), end));
            });
    }
}
fn tile(
    ui: &mut Ui,
    rect: Rect,
    index: usize,
    mark: &Mark,
    title: &str,
    about: Option<&str>,
) -> Response {
    let t = Tokens::of(ui);
    let response = ui.interact(rect, ui.scope_id().with(("tile", index)), Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::Button, true, title));
    if response.gained_focus() {
        response.scroll_to_me(None);
    }
    if ui.is_rect_visible(rect) {
        let color = state(ui, &response).1;
        // The icon, 8 px, and one or two lines of text.
        let height = 40. + 20. * (1 + usize::from(about.is_some())) as f32;
        let top = rect.center().y - height / 2.;
        let middle = rect.center().x;
        let icon = pos2(middle, top + 16.);
        mark.draw(ui, icon, t.foreground, color);
        let title = (title, t.foreground, 128.);
        let about = about.map(|about| (about, t.muted_foreground, 144.));
        for (i, (value, ink, width)) in [Some(title), about].into_iter().flatten().enumerate() {
            let line = Line {
                width,
                ..Line::new(14., 400., color(ink))
            };
            let galley = line.galley(ui, value);
            let center = pos2(middle, top + 50. + 20. * i as f32);
            let at = center - galley.rect.center().to_vec2();
            ui.painter().galley(at, galley, color(ink));
        }
        focus(ui, &response, rect, 6.);
    }
    response.on_hover_cursor(CursorIcon::PointingHand)
}

/// The colors behind the tiles. They change only with the size and the theme
/// of the window, so it keeps their shape.
#[derive(Default)]
pub(super) struct Gradient(Option<(Rect, Color32, Arc<Mesh>)>);
impl Gradient {
    /// The distance between two calculated colors.
    const CELL: f32 = 16.;
    const SIZE: Vec2 = vec2(1858., 1256.);

    fn show(&mut self, ui: &Ui, rect: Rect) {
        let base = Tokens::of(ui).background;
        let same = |(area, color, _): &&(Rect, Color32, _)| *area == rect && *color == base;
        if self.0.as_ref().filter(same).is_none() {
            let picture = Rect::from_min_size(rect.min, Self::SIZE).intersect(rect);
            let color = |at: Pos2| Self::color((at - rect.min).to_pos2(), base);
            let mesh = grid(picture, Vec2::splat(Self::CELL), color);
            self.0 = Some((rect, base, Arc::new(mesh)));
        }
        if let Some((_, _, mesh)) = &self.0 {
            ui.painter().add(crate::egui::Shape::Mesh(mesh.clone()));
        }
    }
    /// Two ellipses from `home-background-image.tsx`, with its numbers.
    fn color(at: Pos2, base: Color32) -> Color32 {
        let turn = |at: Pos2, center: Pos2, degrees: f32| {
            emath::Rot2::from_angle(-degrees.to_radians()) * (at - center)
        };
        let inside = |at: Vec2, radii: Vec2| (at / radii).length() <= 1.;
        let mut color = Rgba3::from(base);

        let center = pos2(478.092, 523.885);
        let local = turn(at, center, 36.3289);
        if inside(local, vec2(983.498, 480.668)) {
            let way = turn(center + local, pos2(500.331, 508.304), 89.0086);
            let way = (way / vec2(508.666, 1077.08)).length();
            let stops = [
                (0., [0xFF, 0x3F, 0xAC], 1.),
                (0.363434, [0x9D, 0x25, 0xFC], 0.41),
                (0.745192, [0x14, 0x17, 0x18], 0.),
            ];
            color.cover(way, &stops, 0.3 * 0.3);
        }
        let center = pos2(1385.68, 503.347);
        let local = turn(at, center, 36.3289);
        let way = (local / vec2(759.956, 331.584)).length();
        if way <= 1. {
            let stops = [
                (0., [0x00, 0x84, 0xFF], 1.),
                (0.802885, [0x14, 0x17, 0x18], 0.),
            ];
            color.cover(way, &stops, 0.3 * 0.2);
        }
        color.into()
    }
}
/// Red, green and blue from 0 to 255, mixed as browsers do it.
struct Rgba3([f32; 3]);
impl From<Color32> for Rgba3 {
    fn from(color: Color32) -> Self {
        let [r, g, b, _] = color.to_array();
        Self([r, g, b].map(f32::from))
    }
}
impl From<Rgba3> for Color32 {
    fn from(Rgba3(color): Rgba3) -> Self {
        let [r, g, b] = color.map(|v| v.round() as u8);
        Self::from_rgb(r, g, b)
    }
}
impl Rgba3 {
    /// Put the color of a gradient at this distance from its center on top.
    fn cover(&mut self, way: f32, stops: &[(f32, [u8; 3], f32)], opacity: f32) {
        let next = stops.partition_point(|(stop, ..)| *stop <= way);
        let (Some(from), Some(to)) = (stops.get(next.wrapping_sub(1)), stops.get(next)) else {
            // Each of them ends with a transparent color.
            return;
        };
        let part = (way - from.0) / (to.0 - from.0);
        let alpha = lerp(from.2..=to.2, part) * opacity;
        for (i, value) in self.0.iter_mut().enumerate() {
            let top = lerp(f32::from(from.1[i])..=f32::from(to.1[i]), part);
            *value += (top - *value) * alpha;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The places in Connect, from the browser.
    #[test]
    fn the_tiles_have_the_places_of_connect() {
        let wide = container(Rect::from_min_max(pos2(58., 0.), pos2(1200., 780.)), 1200.);
        assert_eq!((wide.left(), wide.width()), (117., 1024.));
        let tiles = |count, page: Rect| -> Vec<Pos2> {
            let corner = page.left_top();
            places(count, page.width()).map(|at| corner + at).collect()
        };
        assert_eq!(tiles(1, wide), [pos2(549., 80.)]);
        let some = [285., 461., 637., 813.].map(|x| pos2(x, 80.));
        assert_eq!(tiles(4, wide), some);
        let narrow = container(Rect::from_min_size(Pos2::ZERO, vec2(480., 636.)), 480.);
        let some = [(72., 80.), (248., 80.), (72., 192.), (248., 192.)];
        assert_eq!(tiles(4, narrow), some.map(|(x, y)| pos2(x, y)));
        // The last row is in the middle too.
        assert_eq!(tiles(3, narrow)[2], pos2(160., 192.));
    }

    #[test]
    fn the_gradient_is_small_and_ends_softly() {
        let base = Color32::from_rgb(252, 252, 252);
        let corner = Gradient::color(pos2(0., 0.), base);
        assert!(
            corner.r().min(corner.g()).min(corner.b()) >= 251,
            "{corner:?}"
        );
        let center = Gradient::color(pos2(500., 510.), base);
        assert!(center.g() < 240 && center.r() > 250, "{center:?}");
        // A large screen.
        let rect = Rect::from_min_size(Pos2::ZERO, Gradient::SIZE);
        let mesh = grid(rect, Vec2::splat(Gradient::CELL), |_| base);
        let bytes = mesh.vertices.len() * size_of::<epaint::Vertex>() + mesh.indices.len() * 4;
        assert!(bytes < 1 << 20, "{bytes}");
    }
}
