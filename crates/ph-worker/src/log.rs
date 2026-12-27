//! The log of the server goes to `console`, which the platform keeps. Each
//! entry is one JSON object in one line, so a search can use its fields.
//! js/log.mjs writes the same form.
use ph_wire::redact_entry;
use serde_json::{Map, Value};
use std::fmt::Debug;
use tracing::{
    Event, Id, Level, Metadata, Subscriber,
    field::{Field, Visit},
    level_filters::LevelFilter,
    span::{Attributes, Record},
};
use wasm_bindgen::JsValue;
use web_sys::console;

/// The spans have the path of a request, which can be the secret of a webhook.
/// So this takes only the entries.
struct Console;
impl Subscriber for Console {
    fn enabled(&self, meta: &Metadata<'_>) -> bool {
        meta.is_event() && *meta.level() <= Level::INFO
    }
    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::INFO)
    }
    fn event(&self, event: &Event<'_>) {
        let meta = event.metadata();
        let mut line = Line::default();
        event.record(&mut line);
        // The platform adds the time.
        let level = meta.level().as_str().to_lowercase();
        line.0.insert("level".into(), level.into());
        line.0.insert("target".into(), meta.target().into());
        let text = JsValue::from_str(&Value::Object(line.0).to_string());
        match *meta.level() {
            Level::ERROR => console::error_1(&text),
            Level::WARN => console::warn_1(&text),
            _ => console::log_1(&text),
        }
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[derive(Default)]
struct Line(Map<String, Value>);
impl Line {
    fn add(&mut self, field: &Field, value: impl Into<Value>) {
        self.0.insert(field.name().to_owned(), value.into());
    }
}
impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.add(field, redact_entry(&format!("{value:?}")));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.add(field, redact_entry(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.add(field, value);
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.add(field, value);
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.add(field, value);
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.add(field, value);
    }
}

pub fn start() {
    // Each object has its own module, which opens one server.
    let _ = tracing::subscriber::set_global_default(Console);
}
