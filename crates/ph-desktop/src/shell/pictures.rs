//! The own pictures of drives. Another person can write any address into a
//! drive, so a picture has limits, and its request has nothing of this
//! person: no token, no cookie and no referrer.
use super::*;
use anyhow::{Context as _, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use image::{ImageFormat, ImageReader, imageops::FilterType};
use std::sync::LazyLock;
use tokio::{
    sync::{Mutex, Semaphore, oneshot},
    task::JoinHandle,
};

/// The size in the strip and on the start screen, as in Connect.
pub(super) const SIDE: f32 = 32.;
/// The pixels that the graphics card gets, for a screen with a scale of 3.
const PIXELS: u32 = 96;
/// The largest width and height of a picture.
const LARGEST: u32 = 2048;
const BYTES: usize = 2 << 20;
const TIMEOUT: Duration = Duration::from_secs(20);
/// How long the window waits before it tries a picture again.
const AGAIN: Duration = Duration::from_secs(300);
/// The number of pictures that stay while the window does not show them.
const KEPT: usize = 64;

/// The number of requests that run at once.
static REQUESTS: Semaphore = Semaphore::const_new(4);
/// Only one large picture is in memory.
static DECODER: LazyLock<Arc<Mutex<()>>> = LazyLock::new(Arc::default);

enum Stage {
    Loading(oneshot::Receiver<ColorImage>, JoinHandle<()>),
    Ready(TextureHandle),
    Failed(Instant),
}
struct Entry {
    stage: Stage,
    /// The last frame that showed it.
    frame: u64,
}
impl Drop for Entry {
    fn drop(&mut self) {
        if let Stage::Loading(_, task) = &self.stage {
            task.abort();
        }
    }
}
#[derive(Default)]
pub(super) struct Pictures(BTreeMap<Arc<str>, Entry>);
impl Pictures {
    /// End the requests, for the offline mode.
    pub fn stop(&mut self) {
        self.0
            .retain(|_, entry| !matches!(entry.stage, Stage::Loading(..)));
    }
    #[cfg(test)]
    pub fn ready(&self) -> usize {
        let ready = |entry: &&Entry| matches!(entry.stage, Stage::Ready(_));
        self.0.values().filter(ready).count()
    }
    /// The picture of this address, if it is there. The first call loads it.
    pub fn get(
        &mut self,
        ctx: &Context,
        executor: &tokio::runtime::Handle,
        address: &Arc<str>,
        offline: bool,
    ) -> Option<TextureHandle> {
        let frame = ctx.cumulative_frame_nr();
        if let Some(entry) = self.0.get_mut(address) {
            entry.frame = frame;
            if let Stage::Loading(answer, _) = &mut entry.stage {
                match answer.try_recv() {
                    Ok(image) => {
                        let texture = ctx.load_texture("drive", image, TextureOptions::LINEAR);
                        entry.stage = Stage::Ready(texture);
                    }
                    Err(oneshot::error::TryRecvError::Closed) => {
                        entry.stage = Stage::Failed(Instant::now());
                    }
                    Err(oneshot::error::TryRecvError::Empty) => (),
                }
            }
            match &entry.stage {
                Stage::Ready(texture) => return Some(texture.clone()),
                Stage::Failed(time) if time.elapsed() >= AGAIN => (),
                Stage::Loading(..) | Stage::Failed(_) => return None,
            }
        }
        if offline && !is_data(address) {
            return None;
        }
        if self.0.len() >= KEPT {
            self.0.retain(|_, entry| entry.frame + 1 >= frame);
        }
        let (sender, answer) = oneshot::channel();
        let (wanted, ctx) = (address.clone(), ctx.clone());
        let task = executor.spawn(async move {
            match load(&wanted).await {
                Ok(image) => drop(sender.send(image)),
                Err(error) => {
                    drop(sender);
                    tracing::debug!("the picture of a drive: {error:#}");
                }
            }
            ctx.request_repaint();
        });
        let stage = Stage::Loading(answer, task);
        self.0.insert(address.clone(), Entry { stage, frame });
        None
    }
}

fn is_data(address: &str) -> bool {
    let scheme = address.as_bytes().get(..5);
    scheme.is_some_and(|scheme| scheme.eq_ignore_ascii_case(b"data:"))
}
async fn load(address: &str) -> Result<ColorImage> {
    let bytes = if is_data(address) {
        let (kind, data) = address.split_once(',').context("no data")?;
        ensure!(kind.ends_with(";base64"), "only base64 is supported");
        STANDARD.decode(data)?
    } else {
        let _turn = REQUESTS.acquire().await?;
        fetch(client().https_only(true).build()?, address).await?
    };
    let turn = DECODER.clone().lock_owned().await;
    tokio::task::spawn_blocking(move || {
        let _turn = turn;
        decode(&bytes)
    })
    .await?
}
fn client() -> reqwest::ClientBuilder {
    ph_http::use_ring();
    reqwest::Client::builder()
        .user_agent("ph-desktop")
        .referer(false)
        .redirect(reqwest::redirect::Policy::limited(5))
        .timeout(TIMEOUT)
}
async fn fetch(client: reqwest::Client, address: &str) -> Result<Vec<u8>> {
    let mut answer = client.get(address).send().await?.error_for_status()?;
    let mut bytes = vec![];
    while let Some(part) = answer.chunk().await? {
        ensure!(bytes.len() + part.len() <= BYTES, "the file is too large");
        bytes.extend_from_slice(&part);
    }
    Ok(bytes)
}
fn decode(bytes: &[u8]) -> Result<ColorImage> {
    let mut reader = ImageReader::new(std::io::Cursor::new(bytes)).with_guessed_format()?;
    let known = [ImageFormat::Png, ImageFormat::Jpeg];
    let format = reader.format();
    ensure!(
        format.is_some_and(|format| known.contains(&format)),
        "only PNG and JPEG are supported"
    );
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(LARGEST);
    limits.max_image_height = Some(LARGEST);
    limits.max_alloc = Some(64 << 20);
    reader.limits(limits);
    let mut image = reader.decode()?.into_rgba8();
    for pixel in image.pixels_mut() {
        pixel.0 = Color32::from_rgba_unmultiplied_const(pixel[0], pixel[1], pixel[2], pixel[3])
            .to_array();
    }
    if image.width().max(image.height()) > PIXELS {
        // The window stretches it to a square anyway, as a browser does.
        image = image::imageops::resize(&image, PIXELS, PIXELS, FilterType::Triangle);
    }
    let size = [image.width() as usize, image.height() as usize];
    Ok(ColorImage::from_rgba_premultiplied(size, &image))
}

/// What stands for a drive.
pub(super) enum Mark {
    Glyph(&'static str),
    Picture(TextureHandle),
}
impl Mark {
    /// `color` changes a color as the control does, for example below the
    /// pointer.
    pub fn draw(&self, ui: &Ui, center: Pos2, ink: Color32, color: impl Fn(Color32) -> Color32) {
        match self {
            Self::Glyph(glyph) => icon_at(ui, center, glyph, SIDE, color(ink)),
            Self::Picture(texture) => {
                let rect = Rect::from_center_size(center, Vec2::splat(SIDE));
                let image = Image::new(texture).fit_to_exact_size(rect.size());
                image.tint(color(Color32::WHITE)).paint_at(ui, rect);
            }
        }
    }
}
impl Shell {
    /// The own picture of the drive, or the icon for where it is. Only a mark
    /// that the person can see loads a picture.
    pub(super) fn mark(&mut self, ui: &Ui, drive: &Item, place: Rect) -> Mark {
        let glyph = Mark::Glyph(rail::drive_icon(&self.data, &drive.key));
        let Some(address) = drive.icon.as_ref().filter(|_| ui.is_rect_visible(place)) else {
            return glyph;
        };
        let offline = self.data.prefs.offline;
        self.pictures
            .get(ui.ctx(), &self.session.executor, address, offline)
            .map_or(glyph, Mark::Picture)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::{
        io::{Read as _, Write as _},
        net::TcpListener,
    };

    fn png(width: u32, height: u32) -> Vec<u8> {
        let color = image::Rgba([200, 100, 50, 128]);
        let image = image::RgbaImage::from_pixel(width, height, color);
        let mut bytes = std::io::Cursor::new(vec![]);
        image.write_to(&mut bytes, ImageFormat::Png).unwrap();
        bytes.into_inner()
    }
    pub fn address() -> String {
        format!("data:image/png;base64,{}", STANDARD.encode(png(4, 4)))
    }
    /// Answers one request with this.
    fn server(answer: Vec<u8>) -> (String, std::thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/icon.png", listener.local_addr().unwrap());
        let thread = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = vec![0; 8192];
            let read = stream.read(&mut request).unwrap();
            // The client can end the connection at its limit.
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n");
            let _ = stream.write_all(&answer);
            String::from_utf8(request[..read].to_vec()).unwrap()
        });
        (url, thread)
    }

    #[test]
    fn a_picture_has_limits() {
        assert_eq!(decode(&png(4, 6)).unwrap().resolution(), [4, 6]);
        let large = decode(&png(LARGEST, 10)).unwrap();
        assert_eq!(large.resolution(), [PIXELS as usize; 2]);
        let own = Color32::from_rgba_unmultiplied(200, 100, 50, 128);
        assert_eq!(large.pixels()[0], own);
        assert!(decode(&png(LARGEST + 1, 1)).is_err());
        assert!(decode(b"<svg xmlns='http://www.w3.org/2000/svg'/>").is_err());
    }

    #[tokio::test]
    async fn only_https_and_data_addresses_load() {
        assert_eq!(load(&address()).await.unwrap().resolution(), [4, 4]);
        // Nothing listens for these, so an attempt would be another error.
        for address in [
            "http://127.0.0.1:1/a.png",
            "file:///a.png",
            "a.png",
            "data:x",
        ] {
            assert!(load(address).await.is_err(), "{address}");
        }
        let client = client().https_only(true).build().unwrap();
        let error = fetch(client, "http://127.0.0.1:1/a.png").await.unwrap_err();
        assert!(!error.downcast::<reqwest::Error>().unwrap().is_connect());
    }

    #[tokio::test]
    async fn a_request_ends_at_the_limit_and_names_nobody() {
        let get = |url: String| async move {
            let client = client().no_proxy().build().unwrap();
            fetch(client, &url).await
        };
        let (url, thread) = server(png(4, 4));
        assert_eq!(get(url).await.unwrap(), png(4, 4));
        let request = thread.join().unwrap().to_lowercase();
        for header in ["authorization", "cookie", "referer"] {
            assert!(!request.contains(header), "{request}");
        }
        let (url, thread) = server(vec![0; BYTES + 1]);
        assert!(get(url).await.is_err());
        thread.join().unwrap();
    }

    #[test]
    fn a_picture_loads_once_and_the_offline_mode_loads_none() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ctx = Context::default();
        let mut pictures = Pictures::default();
        let far = Arc::from("https://127.0.0.1:1/a.png");
        assert!(pictures.get(&ctx, runtime.handle(), &far, true).is_none());
        assert!(pictures.0.is_empty());
        pictures.get(&ctx, runtime.handle(), &far, false);
        assert_eq!(pictures.0.len(), 1);
        pictures.stop();
        assert!(pictures.0.is_empty());

        let near = Arc::from(address());
        let end = Instant::now() + Duration::from_secs(10);
        while pictures.get(&ctx, runtime.handle(), &near, true).is_none() {
            assert!(Instant::now() < end);
            std::thread::sleep(Duration::from_millis(5));
        }
        let handles = [0; 2].map(|_| pictures.get(&ctx, runtime.handle(), &near, true));
        assert!(handles[0] == handles[1]);
        assert_eq!(pictures.ready(), 1);
    }
}
