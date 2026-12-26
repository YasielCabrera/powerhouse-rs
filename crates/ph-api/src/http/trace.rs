//! The span and the log lines of each request. The trace layer of `tower-http`
//! reads the clock of `std`, which panics in WebAssembly. The lines and their
//! names in a log filter are the same.
use axum::{
    body::{Body, Bytes, HttpBody},
    extract::Request,
    http::StatusCode,
    middleware::Next,
    response::Response,
};
use http_body::{Frame, SizeHint};
use ph_rt::time::Instant;
use std::{
    pin::Pin,
    task::{Context, Poll, ready},
};
use tracing::{Instrument, Span};

pub(super) async fn request(request: Request, next: Next) -> Response {
    let span = tracing::info_span!(target: "ph_api::http", "http", method = %request.method(), path = request.uri().path());
    let started = Instant::now();
    span.in_scope(
        || tracing::debug!(target: "tower_http::trace::on_request", "started processing request"),
    );
    let response = next.run(request).instrument(span.clone()).await;
    span.in_scope(|| answered(response.status(), started));
    response.map(|inner| {
        let started = Some(Instant::now());
        Body::new(Traced {
            inner,
            span,
            started,
        })
    })
}
fn answered(status: StatusCode, started: Instant) {
    let latency = format_args!("{} ms", started.elapsed().as_millis());
    tracing::debug!(
        target: "tower_http::trace::on_response",
        %latency,
        status = status.as_u16(),
        "finished processing request"
    );
    if status.is_server_error() {
        tracing::error!(
            target: "tower_http::trace::on_failure",
            classification = %format_args!("Status code: {status}"),
            %latency,
            "response failed"
        );
    }
}

/// The work for an event stream belongs to the span of its request.
struct Traced {
    inner: Body,
    span: Span,
    /// None after the end.
    started: Option<Instant>,
}
impl HttpBody for Traced {
    type Data = Bytes;
    type Error = axum::Error;
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = self.get_mut();
        let _entered = this.span.enter();
        let frame = ready!(Pin::new(&mut this.inner).poll_frame(cx));
        if frame.is_none()
            && let Some(started) = this.started.take()
        {
            let stream_duration = format_args!("{} ms", started.elapsed().as_millis());
            tracing::debug!(
                target: "tower_http::trace::on_eos",
                %stream_duration,
                "end of stream"
            );
        }
        Poll::Ready(frame)
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
