//! The few pictures of Connect that have more than one color. One of them is
//! in the memory of the graphics card only after the window showed it.
use crate::egui::*;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Asset {
    Avatar,
    Login,
    LoginHover,
    LoginDark,
    LoginDarkHover,
}
impl Asset {
    fn bytes(self) -> &'static [u8] {
        match self {
            Self::Avatar => include_bytes!("../../assets/pictures/powerhouse-rounded.png"),
            Self::Login => include_bytes!("../../assets/pictures/renown-short.png"),
            Self::LoginHover => include_bytes!("../../assets/pictures/renown-short-hover.png"),
            Self::LoginDark => include_bytes!("../../assets/pictures/renown-short-dark.png"),
            Self::LoginDarkHover => {
                include_bytes!("../../assets/pictures/renown-short-hover-dark.png")
            }
        }
    }
}
/// Read a PNG file of this app: 8 bits, red, green, blue and alpha.
fn decode(bytes: &[u8]) -> Option<([usize; 2], Vec<u8>)> {
    let mut reader = png::Decoder::new(std::io::Cursor::new(bytes))
        .read_info()
        .ok()?;
    let mut pixels = vec![0; reader.output_buffer_size()?];
    let info = reader.next_frame(&mut pixels).ok()?;
    let rgba = info.color_type == png::ColorType::Rgba && info.bit_depth == png::BitDepth::Eight;
    rgba.then_some(([info.width as usize, info.height as usize], pixels))
}
/// `powerhouse.svg` with 128 pixels, for the systems where a window has an icon.
/// macOS takes the icon of the bundle.
#[cfg(any(test, not(target_os = "macos")))]
pub(crate) fn icon() -> IconData {
    decode(include_bytes!("../../assets/powerhouse.png"))
        .map(|([width, height], rgba)| IconData {
            rgba,
            width: width as u32,
            height: height as u32,
        })
        .unwrap_or_default()
}

#[derive(Default)]
pub(super) struct Assets(BTreeMap<Asset, TextureHandle>);
impl Assets {
    pub fn get(&mut self, ctx: &Context, asset: Asset) -> &TextureHandle {
        self.0.entry(asset).or_insert_with(|| {
            let image = decode(asset.bytes()).map_or_else(ColorImage::default, |(size, pixels)| {
                ColorImage::from_rgba_unmultiplied(size, &pixels)
            });
            let options = TextureOptions::LINEAR.with_mipmap_mode(Some(TextureFilter::Linear));
            ctx.load_texture(format!("{asset:?}"), image, options)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_picture_can_be_read() {
        use Asset::*;
        for asset in [Avatar, Login, LoginHover, LoginDark, LoginDarkHover] {
            let (size, pixels) = decode(asset.bytes()).unwrap();
            assert_eq!(pixels.len(), size[0] * size[1] * 4);
        }
        assert_eq!((icon().width, icon().height), (128, 128));
    }
}
