//! A request and an answer of the platform as the ones of the router.
use axum::{
    body::{Body, HttpBody, to_bytes},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, Uri, header, response},
};
use futures::{StreamExt, TryStreamExt};
use js_sys::{Array, Reflect, Uint8Array};
use ph_api::{
    Peer,
    sending::{PIECE, pieces},
};
use send_wrapper::SendWrapper;
use std::io;
use wasm_bindgen::prelude::*;
use web_sys::{Headers, Request, Response, ResponseInit};

/// The request for the router, or the status of a refusal. The body arrives
/// as the router reads it.
pub fn incoming(request: &Request) -> Result<axum::extract::Request, StatusCode> {
    let invalid = |_| StatusCode::BAD_REQUEST;
    let url: Uri = request.url().parse().map_err(invalid)?;
    let path = url.path_and_query().map_or("/", |path| path.as_str());
    let mut inner = axum::extract::Request::builder()
        .method(request.method().as_str())
        .uri(path)
        .body(body(request.body()))
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    *inner.headers_mut() = headers(&request.headers());
    if let Some(name) = url.authority() {
        let name = HeaderValue::from_str(name.as_str());
        let name = name.map_err(|_| StatusCode::BAD_REQUEST)?;
        inner.headers_mut().insert(header::HOST, name);
    }
    // The Worker in front wrote it, and never leaves the one of a caller.
    let address = inner.headers().get("x-forwarded-for");
    if let Some(address) = address.and_then(|v| v.to_str().ok()?.parse().ok()) {
        inner.extensions_mut().insert(Peer(address));
    }
    Ok(inner)
}
fn headers(given: &Headers) -> HeaderMap {
    let entries = js_sys::try_iter(given).ok().flatten();
    let pairs = entries.into_iter().flatten().filter_map(|entry| {
        let pair = Array::from(&entry.ok()?);
        let name: HeaderName = pair.get(0).as_string()?.parse().ok()?;
        let value = HeaderValue::from_bytes(pair.get(1).as_string()?.as_bytes());
        Some((name, value.ok()?))
    });
    pairs.collect()
}
/// The answer of another object, whose body arrives as the client reads it.
pub fn received(answer: &Response) -> anyhow::Result<axum::response::Response> {
    let mut inner = axum::response::Response::new(body(answer.body()));
    *inner.status_mut() = StatusCode::from_u16(answer.status())?;
    *inner.headers_mut() = headers(&answer.headers());
    Ok(inner)
}
fn body(body: Option<web_sys::ReadableStream>) -> Body {
    let Some(body) = body else {
        return Body::empty();
    };
    let blocks = wasm_streams::ReadableStream::from_raw(body).into_stream();
    let blocks = blocks.map(|block| {
        let block = block.and_then(|block| block.dyn_into::<Uint8Array>());
        block
            .map(|block| block.to_vec())
            .map_err(|error| io::Error::other(format!("the body ended early: {error:?}")))
    });
    Body::from_stream(SendWrapper::new(blocks))
}

/// The answer that opens a WebSocket. `client` is its end for the client.
pub fn upgraded(answer: axum::response::Response, client: &JsValue) -> Result<Response, JsValue> {
    let init = start(&answer.into_parts().0)?;
    Reflect::set(&init, &"webSocket".into(), client)?;
    Response::new_with_opt_str_and_init(None, &init)
}

/// The answer for the platform. A body that is large or not complete yet, such
/// as an event stream, leaves in pieces. So the program has no second copy of
/// it, and keeps its place in the memory until the client has it.
pub async fn outgoing(answer: axum::response::Response) -> Result<Response, JsValue> {
    let (mut parts, body) = answer.into_parts();
    let init = start(&parts)?;
    // JavaScript refuses even an empty body with these.
    let bare = [
        StatusCode::NO_CONTENT,
        StatusCode::RESET_CONTENT,
        StatusCode::NOT_MODIFIED,
    ];
    if bare.contains(&parts.status) {
        return Response::new_with_opt_str_and_init(None, &init);
    }
    let size = body.size_hint().exact();
    if size.is_some_and(|size| size <= PIECE as u64) {
        let body = to_bytes(body, usize::MAX).await;
        let body = body.map_err(|error| JsError::new(&error.to_string()))?;
        let body = Uint8Array::from(&body[..]);
        return Response::new_with_opt_buffer_source_and_init(Some(&body), &init);
    }
    let blocks = pieces(body, std::mem::take(&mut parts.extensions));
    let blocks = blocks
        .map_ok(|block| Uint8Array::from(&block[..]).into())
        .map_err(|error| JsError::new(&error.to_string()).into());
    let blocks = wasm_streams::ReadableStream::from_stream(blocks).into_raw();
    Response::new_with_opt_readable_stream_and_init(Some(&blocks.unchecked_into()), &init)
}
fn start(parts: &response::Parts) -> Result<ResponseInit, JsValue> {
    let headers = Headers::new()?;
    for (name, value) in &parts.headers {
        headers.append(name.as_str(), &String::from_utf8_lossy(value.as_bytes()))?;
    }
    let init = ResponseInit::new();
    init.set_status(parts.status.as_u16());
    init.set_headers(&headers);
    // The body has its `content-encoding` already.
    Reflect::set(&init, &"encodeBody".into(), &"manual".into())?;
    Ok(init)
}
