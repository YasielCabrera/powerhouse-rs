//! The span and the time of each request.
use crate::{Record, record::Traces};
use http::{HeaderMap, Method, Response};
use opentelemetry::{
    Context, KeyValue,
    context::FutureExt,
    trace::{
        SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId, TraceState,
    },
};
use ph_rt::time::Instant;

/// The span of the caller in the W3C form `00-<trace>-<span>-<flags>`.
fn parent(value: &str) -> Option<SpanContext> {
    let lower = |part: &&str| !part.contains(|c: char| c.is_ascii_uppercase());
    let parts: Vec<_> = value.trim().split('-').collect();
    let [version, trace, span, flags, more @ ..] = &parts[..] else {
        return None;
    };
    let version = u8::from_str_radix(version, 16).ok()?;
    let fits = version < u8::MAX && (version > 0 || more.is_empty());
    let sizes = (trace.len(), span.len(), flags.len()) == (32, 16, 2);
    if !fits || !sizes || ![trace, span, flags].into_iter().all(lower) {
        return None;
    }
    let context = SpanContext::new(
        TraceId::from_hex(trace).ok()?,
        SpanId::from_hex(span).ok()?,
        TraceFlags::new(u8::from_str_radix(flags, 16).ok()?) & TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    context.is_valid().then_some(context)
}

impl<T: Traces> Record<T> {
    /// Forward only W3C traceparent. Propagating baggage, queries, bearer
    /// headers, object paths or user-defined methods could leak caller data.
    pub async fn request<B>(
        &self,
        method: &Method,
        headers: &HeaderMap,
        send: impl Future<Output = Response<B>>,
    ) -> Response<B> {
        let method = match method.as_str() {
            "GET" => "GET",
            "POST" => "POST",
            "DELETE" => "DELETE",
            "PATCH" => "PATCH",
            "PUT" => "PUT",
            "HEAD" => "HEAD",
            "OPTIONS" => "OPTIONS",
            _ => "_OTHER",
        };
        let parent = headers
            .get("traceparent")
            .and_then(|value| parent(value.to_str().ok().filter(|text| text.len() <= 256)?));
        let parent = parent.map_or_else(Context::new, |parent| {
            let sampled = self.callers.samples(parent.is_sampled());
            let parent = SpanContext::new(
                parent.trace_id(),
                parent.span_id(),
                TraceFlags::default().with_sampled(sampled),
                true,
                TraceState::default(),
            );
            Context::new().with_remote_span_context(parent)
        });
        let span = self
            .tracer
            .span_builder(format!("{method} switchboard"))
            .with_kind(SpanKind::Server)
            .with_attributes([KeyValue::new("http.request.method", method)])
            .start_with_context(&self.tracer, &parent);
        let cx = parent.with_span(span);
        let start = Instant::now();
        let response = send.with_context(cx.clone()).await;
        let status = response.status();
        let code = KeyValue::new("http.response.status_code", i64::from(status.as_u16()));
        self.metrics.request.record(
            start.elapsed().as_secs_f64(),
            &[KeyValue::new("http.request.method", method), code.clone()],
        );
        cx.span().set_attribute(code);
        if status.is_server_error() {
            cx.span().set_status(Status::error("server error"))
        }
        cx.span().end();
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_valid_parent_counts() {
        let (trace, span) = ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7");
        let read = |text: String| parent(&text).map(|parent| parent.is_sampled());
        assert_eq!(read(format!("00-{trace}-{span}-01")), Some(true));
        assert_eq!(read(format!(" 00-{trace}-{span}-00 ")), Some(false));
        assert_eq!(read(format!("cc-{trace}-{span}-01-more")), Some(true));
        for wrong in [
            String::new(),
            format!("00-{trace}-{span}"),
            format!("00-{trace}-{span}-01-more"),
            format!("ff-{trace}-{span}-01"),
            format!("00-{}-{span}-01", trace.to_uppercase()),
            format!("00-{}-{span}-01", "0".repeat(32)),
            format!("00-{span}-{trace}-01"),
        ] {
            assert_eq!(read(wrong.clone()), None, "{wrong}");
        }
    }
}
