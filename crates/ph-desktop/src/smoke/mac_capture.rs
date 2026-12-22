//! WKWebView is a native child outside egui's framebuffer. Ask WebKit for
//! that child alone. No display recording permission or desktop capture.
use crate::egui::{ColorImage, Rect};
use anyhow::{Context, Result, ensure};
use block2::RcBlock;
use objc2_app_kit::{NSBitmapImageFileType, NSBitmapImageRep, NSImage};
use objc2_foundation::{NSDictionary, NSError};
use objc2_web_kit::WKWebView;
use std::sync::mpsc::{Receiver, channel};
use wry::{WebView, WebViewExtMacOS};

pub(crate) struct Overlay {
    left: usize,
    top: usize,
    image: ColorImage,
}
impl Overlay {
    pub(crate) fn save(&self, path: &std::path::Path) -> Result<()> {
        super::capture(&self.image, path)
    }
    pub(crate) fn composite(self, frame: &mut ColorImage) {
        let width = self
            .image
            .width()
            .min(frame.width().saturating_sub(self.left));
        if width == 0 {
            return;
        }
        for row in 0..self
            .image
            .height()
            .min(frame.height().saturating_sub(self.top))
        {
            let start = (self.top + row) * frame.width() + self.left;
            let input = row * self.image.width();
            frame.pixels_mut()[start..start + width]
                .copy_from_slice(&self.image.pixels()[input..input + width]);
        }
    }
}
fn bitmap(image: &NSImage, rect: Rect, scale: f32) -> Result<Overlay> {
    let tiff = image.TIFFRepresentation().context("missing editor image")?;
    let bitmap = NSBitmapImageRep::imageRepWithData(&tiff).context("missing editor bitmap")?;
    // SAFETY: the empty, typed dictionary contains no unsupported properties.
    let png = unsafe {
        bitmap.representationUsingType_properties(NSBitmapImageFileType::PNG, &NSDictionary::new())
    }
    .context("encode editor image")?;
    let pixels =
        image::load_from_memory_with_format(&png.to_vec(), image::ImageFormat::Png)?.into_rgba8();
    ensure!(
        pixels
            .pixels()
            .any(|p| p[3] > 128 && p[0].min(p[1]).min(p[2]) < 170),
        "WebKit rendered an empty editor"
    );
    let width = (rect.width() * scale).round() as u32;
    let height = (rect.height() * scale).round() as u32;
    let pixels = if pixels.dimensions() == (width, height) {
        pixels
    } else {
        image::imageops::resize(
            &pixels,
            width,
            height,
            image::imageops::FilterType::Triangle,
        )
    };
    Ok(Overlay {
        left: (rect.left() * scale).round() as usize,
        top: (rect.top() * scale).round() as usize,
        image: ColorImage::from_rgba_unmultiplied(
            [width as usize, height as usize],
            pixels.as_raw(),
        ),
    })
}

pub(crate) fn snapshot(web: &WebView, rect: Rect, scale: f32) -> Result<Receiver<Result<Overlay>>> {
    let (tx, rx) = channel();
    let view = web.webview();
    let webkit: &WKWebView = &view;
    let callback = RcBlock::new(move |image: *mut NSImage, error: *mut NSError| {
        let result = if !error.is_null() || image.is_null() {
            Err(anyhow::anyhow!("WebKit editor capture failed"))
        } else {
            // SAFETY: WebKit supplies a non-null NSImage valid for this
            // completion handler. Convert it to owned pixels before returning.
            bitmap(unsafe { &*image }, rect, scale)
        };
        let _ = tx.send(result);
    });
    // SAFETY: the window calls this on its UI thread, using WebKit's default
    // snapshot configuration. The escaping block only owns its sender and bounds.
    unsafe {
        webkit.takeSnapshotWithConfiguration_completionHandler(None, &callback);
    }
    Ok(rx)
}
