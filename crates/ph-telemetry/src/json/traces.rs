//! The spans that ended since the last export.
use super::{attributes, lock, nanos};
use opentelemetry::{
    Context, KeyValue,
    trace::{
        self, SpanBuilder, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags,
        TraceId, TraceState,
    },
};
use serde_json::{Value as Json, json};
use std::{
    borrow::Cow,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

pub(super) const SCOPE: &str = "powerhouse.reactor";
/// So many spans can wait, as in the libraries of OpenTelemetry. The later ones
/// are lost.
const WAITING: usize = 2048;

#[derive(Default)]
pub(super) struct Spans {
    ended: Mutex<Vec<Data>>,
    news: AtomicBool,
}
impl Spans {
    fn add(&self, data: Data) {
        let mut ended = lock(&self.ended);
        if ended.len() < WAITING {
            ended.push(data);
        }
        self.news.store(true, Ordering::Relaxed);
    }
    pub fn has_news(&self) -> bool {
        self.news.load(Ordering::Relaxed)
    }
    pub fn take(&self) -> Vec<Data> {
        self.news.store(false, Ordering::Relaxed);
        std::mem::take(&mut lock(&self.ended))
    }
    /// These did not arrive.
    pub fn give_back(&self, mut earlier: Vec<Data>) {
        let mut ended = lock(&self.ended);
        earlier.append(&mut ended);
        earlier.truncate(WAITING);
        *ended = earlier;
    }
}

pub(super) struct Data {
    context: SpanContext,
    parent: Option<SpanId>,
    name: Cow<'static, str>,
    kind: SpanKind,
    start: SystemTime,
    end: SystemTime,
    attributes: Vec<KeyValue>,
    status: Status,
}
impl Data {
    pub fn json(&self) -> Json {
        let kind = match self.kind {
            SpanKind::Internal => 1,
            SpanKind::Server => 2,
            SpanKind::Client => 3,
            SpanKind::Producer => 4,
            SpanKind::Consumer => 5,
        };
        let status = match &self.status {
            Status::Unset => json!({}),
            Status::Ok => json!({ "code": 1 }),
            Status::Error { description } => json!({ "code": 2, "message": description }),
        };
        let mut json = json!({
            "traceId": self.context.trace_id().to_string(),
            "spanId": self.context.span_id().to_string(),
            "name": self.name,
            "kind": kind,
            "startTimeUnixNano": nanos(self.start),
            "endTimeUnixNano": nanos(self.end),
            "attributes": attributes(&self.attributes),
            "status": status,
        });
        if let Some(parent) = self.parent {
            json["parentSpanId"] = parent.to_string().into();
        }
        json
    }
}

/// Follows the decision of the caller. Without a caller it takes this part of
/// the traces, and every server with the same part takes the same traces.
pub struct Tracer {
    spans: Arc<Spans>,
    ratio: f64,
}
impl Tracer {
    pub(super) fn new(spans: Arc<Spans>, ratio: f64) -> Self {
        Self { spans, ratio }
    }
    fn samples(&self, trace: TraceId) -> bool {
        // The last 64 bits, as in the libraries of OpenTelemetry.
        let last = u128::from_be_bytes(trace.to_bytes()) as u64;
        self.ratio >= 1. || (last >> 1) < (self.ratio * (1u64 << 63) as f64) as u64
    }
}
fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    // Without a random number the span is not valid, and nobody sends it.
    let _ = getrandom::getrandom(&mut bytes);
    bytes
}
impl trace::Tracer for Tracer {
    type Span = Span;
    fn build_with_context(&self, builder: SpanBuilder, parent: &Context) -> Span {
        let parent = parent.span().span_context().clone();
        let parent = parent.is_valid().then_some(parent);
        let trace = match &parent {
            Some(parent) => parent.trace_id(),
            None => TraceId::from_bytes(random()),
        };
        let sampled = match &parent {
            Some(parent) => parent.is_sampled(),
            None => self.samples(trace),
        };
        let context = SpanContext::new(
            trace,
            SpanId::from_bytes(random()),
            TraceFlags::default().with_sampled(sampled),
            false,
            TraceState::default(),
        );
        let now = opentelemetry::time::now();
        let data = (sampled && context.is_valid()).then(|| Data {
            context: context.clone(),
            parent: parent.map(|parent| parent.span_id()),
            name: builder.name,
            kind: builder.span_kind.unwrap_or(SpanKind::Internal),
            start: builder.start_time.unwrap_or(now),
            end: now,
            attributes: builder.attributes.unwrap_or_default(),
            status: Status::Unset,
        });
        let spans = self.spans.clone();
        Span {
            context,
            data,
            spans,
        }
    }
}

/// Ends at the latest when nobody has it any more.
pub struct Span {
    context: SpanContext,
    /// Absent after the end, and in a trace that this server does not take.
    data: Option<Data>,
    spans: Arc<Spans>,
}
impl trace::Span for Span {
    /// Nobody here writes events or links. The forms of an exception could
    /// carry the text of an error.
    fn add_event_with_timestamp<T: Into<Cow<'static, str>>>(
        &mut self,
        _: T,
        _: SystemTime,
        _: Vec<KeyValue>,
    ) {
    }
    fn add_link(&mut self, _: SpanContext, _: Vec<KeyValue>) {}
    fn span_context(&self) -> &SpanContext {
        &self.context
    }
    fn is_recording(&self) -> bool {
        self.data.is_some()
    }
    fn set_attribute(&mut self, attribute: KeyValue) {
        if let Some(data) = &mut self.data {
            data.attributes.retain(|other| other.key != attribute.key);
            data.attributes.push(attribute);
        }
    }
    fn set_status(&mut self, status: Status) {
        // An error does not undo a success.
        if let Some(data) = &mut self.data
            && status > data.status
        {
            data.status = status;
        }
    }
    fn update_name<T: Into<Cow<'static, str>>>(&mut self, name: T) {
        if let Some(data) = &mut self.data {
            data.name = name.into();
        }
    }
    fn end_with_timestamp(&mut self, end: SystemTime) {
        if let Some(mut data) = self.data.take() {
            data.end = end;
            self.spans.add(data);
        }
    }
}
impl Drop for Span {
    fn drop(&mut self) {
        trace::Span::end(self);
    }
}
