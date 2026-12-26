//! The log of the server goes to `console`, which the platform keeps.
use std::io;
use tracing::{Level, Metadata};
use tracing_subscriber::fmt::MakeWriter;
use wasm_bindgen::JsValue;
use web_sys::console;

struct Console;
/// Gets each entry in one call.
struct Line(Level);

impl<'a> MakeWriter<'a> for Console {
    type Writer = Line;
    fn make_writer(&'a self) -> Line {
        Line(Level::INFO)
    }
    fn make_writer_for(&'a self, meta: &Metadata<'_>) -> Line {
        Line(*meta.level())
    }
}
impl io::Write for Line {
    fn write(&mut self, text: &[u8]) -> io::Result<usize> {
        let line = JsValue::from_str(String::from_utf8_lossy(text).trim_end());
        match self.0 {
            Level::ERROR => console::error_1(&line),
            Level::WARN => console::warn_1(&line),
            _ => console::log_1(&line),
        }
        Ok(text.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn start() {
    let log = tracing_subscriber::fmt()
        .with_writer(Console)
        .with_max_level(Level::INFO)
        .with_ansi(false)
        // The platform adds the time. The clock of `std` does not work here.
        .without_time();
    // Each object has its own module, which opens one server.
    let _ = log.try_init();
}
