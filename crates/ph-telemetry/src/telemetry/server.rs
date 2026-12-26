use super::*;
use http::{HeaderMap, Method, Response};
use opentelemetry::{
    context::FutureExt,
    propagation::TextMapPropagator,
    trace::{SpanKind, TraceContextExt},
};
use opentelemetry_sdk::propagation::TraceContextPropagator;

impl Telemetry {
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
        let mut carrier = HashMap::<String, String>::new();
        if let Some(value) = headers
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .filter(|s| s.len() <= 256)
        {
            carrier.insert("traceparent".into(), value.to_owned());
        }
        let parent = TraceContextPropagator::new().extract(&carrier);
        let span = self
            .record
            .tracer
            .span_builder(format!("{method} switchboard"))
            .with_kind(SpanKind::Server)
            .with_attributes([KeyValue::new("http.request.method", method)])
            .start_with_context(&self.record.tracer, &parent);
        let cx = parent.with_span(span);
        let start = Instant::now();
        let response = send.with_context(cx.clone()).await;
        let status = response.status();
        let code = KeyValue::new("http.response.status_code", i64::from(status.as_u16()));
        self.record.metrics.request.record(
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
