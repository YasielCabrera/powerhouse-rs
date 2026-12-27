//! `fetch` of a browser window, of a worker, or of a server without a disk.
//! Each exchange is a task of its own, because a value of JavaScript is not
//! `Send`, and a route of a server must be.
use crate::*;
use js_sys::{Reflect, Uint8Array};
use ph_rt::time::{Instant, timeout};
use tokio::sync::{mpsc, oneshot};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    AbortController, AbortSignal, Headers, ReadableStream, RequestCache, RequestCredentials,
    RequestInit, RequestRedirect, ResponseType, StreamPipeOptions, WritableStream,
};

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(catch, js_name = fetch)]
    async fn global_fetch(url: &str, init: &RequestInit) -> Result<JsValue, JsValue>;

    /// Only the runtime of Cloudflare Workers has this class.
    type FixedLengthStream;
    #[wasm_bindgen(constructor, catch)]
    fn new(length: f64) -> Result<FixedLengthStream, JsValue>;
    #[wasm_bindgen(method, getter)]
    fn readable(this: &FixedLengthStream) -> ReadableStream;
    #[wasm_bindgen(method, getter)]
    fn writable(this: &FixedLengthStream) -> WritableStream;
}

pub(crate) struct Fetch(Options);
impl Fetch {
    pub fn new(options: Options) -> Self {
        Self(options)
    }
}
#[async_trait]
impl Client for Fetch {
    async fn send(&self, request: Request) -> Result<Response, Error> {
        self.0.egress.check_unseen(&request.url)?;
        let server = server(&request.url);
        let limits = Limits {
            end: (request.timeout.or(self.0.timeout)).map(|limit| Instant::now() + limit),
            head: self.0.idle_timeout.or(self.0.connect_timeout),
            idle: self.0.idle_timeout,
        };
        let (head, answer) = oneshot::channel();
        ph_rt::spawn(exchange(request, limits, server.clone(), head));
        let lost = |_| Error::Network(server, "the exchange ended".into());
        answer.await.map_err(lost)?
    }
}

#[derive(Clone, Copy)]
struct Limits {
    end: Option<Instant>,
    head: Option<Duration>,
    idle: Option<Duration>,
}
impl Limits {
    /// None if the work needs longer than `limit`, or than the complete time.
    async fn keep<T>(&self, limit: Option<Duration>, work: impl Future<Output = T>) -> Option<T> {
        let rest = self
            .end
            .map(|end| end.saturating_duration_since(Instant::now()));
        match limit.into_iter().chain(rest).min() {
            Some(limit) => timeout(limit, work).await.ok(),
            None => Some(work.await),
        }
    }
}

/// Cancels the request at the end of its task. This changes nothing for an
/// answer that is complete.
struct Abort(AbortController);
impl Drop for Abort {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type Head = oneshot::Sender<Result<Response, Error>>;
/// One request with its answer. It ends when nobody waits for it any more.
async fn exchange(request: Request, limits: Limits, server: String, mut head: Head) {
    let Ok(control) = AbortController::new().map(Abort) else {
        return;
    };
    let answer = limits.keep(limits.head, ask(request, &control.0, &server));
    let answer = tokio::select! {
        answer = answer => answer.unwrap_or_else(|| Err(Error::Timeout(server.clone()))),
        () = head.closed() => return,
    };
    let (mut answer, body) = match answer {
        Ok(answer) => answer,
        Err(error) => return drop(head.send(Err(error))),
    };
    let (blocks, reader) = mpsc::channel(1);
    let read = |mut reader: mpsc::Receiver<_>| async { Some((reader.recv().await?, reader)) };
    answer.blocks = futures::stream::unfold(reader, read).boxed();
    if head.send(Ok(answer)).is_err() {
        return;
    }
    let Some(body) = body else { return };
    let mut body = wasm_streams::ReadableStream::from_raw(body).into_stream();
    loop {
        let block = tokio::select! {
            block = limits.keep(limits.idle, body.next()) => block,
            () = blocks.closed() => return,
        };
        let block = match block {
            None => Err(Error::Timeout(server.clone())),
            Some(None) => return,
            Some(Some(block)) => block
                .and_then(|block| block.dyn_into::<Uint8Array>())
                .map(|block| Bytes::from(block.to_vec()))
                .map_err(|error| failed(&server, error)),
        };
        let last = block.is_err();
        if blocks.send(block).await.is_err() || last {
            return;
        }
    }
}

fn failed(server: &str, error: JsValue) -> Error {
    let text = error.dyn_ref::<js_sys::Error>().map(|e| e.message());
    let text = text.map_or("the request failed".to_owned(), String::from);
    Error::Network(server.to_owned(), text.into())
}
fn invalid(error: JsValue) -> Error {
    Error::Request(format!("{error:?}").into())
}
/// A window or a worker of a page. Other hosts refuse the options for a page.
fn has_page() -> bool {
    let location = Reflect::get(&js_sys::global(), &"location".into());
    location.is_ok_and(|location| !location.is_undefined())
}

/// A streamed body has no length in `fetch`, and an S3 address refuses an upload
/// without one. A Worker announces it with this stream, which also fails if the
/// blocks have another length together. A browser has no way to do it.
fn with_length(
    blocks: ReadableStream,
    length: u64,
    signal: &AbortSignal,
) -> Result<ReadableStream, Error> {
    let name = "FixedLengthStream".into();
    if !Reflect::has(&js_sys::global(), &name).unwrap_or_default() {
        return Ok(blocks);
    }
    let fixed = FixedLengthStream::new(length as f64).map_err(invalid)?;
    // The copy ends with the request, also when nobody reads the rest.
    let options = StreamPipeOptions::new();
    options.set_signal(signal);
    let copied = blocks.pipe_to_with_options(&fixed.writable(), &options);
    let copied = JsFuture::from(copied);
    // An error in the blocks also ends the request, which tells about it.
    ph_rt::spawn(async { drop(copied.await) });
    Ok(fixed.readable())
}

/// The head of the answer, and its body.
async fn ask(
    request: Request,
    control: &AbortController,
    server: &str,
) -> Result<(Response, Option<ReadableStream>), Error> {
    let init = RequestInit::new();
    init.set_method(request.method.as_str());
    let headers = Headers::new().map_err(invalid)?;
    for (name, value) in &request.headers {
        let value = value.to_str().map_err(|e| Error::Request(e.into()))?;
        headers.set(name.as_str(), value).map_err(invalid)?;
    }
    init.set_headers_headers(&headers);
    match request.body {
        Body::Empty => {}
        Body::Bytes(body) => init.set_body(&Uint8Array::from(&body[..])),
        Body::Stream(blocks, length) => {
            let blocks = blocks.map(|block| match block {
                Ok(block) => Ok(Uint8Array::from(&block[..]).into()),
                Err(error) => Err(js_sys::Error::new(&error.to_string()).into()),
            });
            let stream = wasm_streams::ReadableStream::from_stream(blocks);
            let stream = with_length(stream.into_raw(), length, &control.signal())?;
            init.set_body(&stream);
            Reflect::set(&init, &"duplex".into(), &"half".into()).map_err(invalid)?;
        }
    }
    // `error` would hide why, and one kind of host does not have it.
    init.set_redirect(RequestRedirect::Manual);
    if has_page() {
        init.set_credentials(RequestCredentials::Omit);
        init.set_cache(RequestCache::NoStore);
        init.set_referrer("");
    }
    init.set_signal(Some(&control.signal()));
    let answer = global_fetch(request.url.as_str(), &init).await;
    let answer = answer.and_then(|answer| answer.dyn_into::<web_sys::Response>());
    let answer = answer.map_err(|error| failed(server, error))?;
    if answer.type_() == ResponseType::Opaqueredirect {
        return Err(Error::Redirect(server.to_owned()));
    }
    let mut headers = HeaderMap::new();
    let entries = js_sys::try_iter(&answer.headers()).map_err(invalid)?;
    for entry in entries.into_iter().flatten() {
        let pair = js_sys::Array::from(&entry.map_err(invalid)?);
        let (name, value) = (pair.get(0).as_string(), pair.get(1).as_string());
        let name = name.and_then(|name| HeaderName::try_from(name).ok());
        let value = value.and_then(|value| HeaderValue::try_from(value).ok());
        if let (Some(name), Some(value)) = (name, value) {
            headers.append(name, value);
        }
    }
    let status = StatusCode::from_u16(answer.status());
    let length = headers.get(header::CONTENT_LENGTH);
    let head = Response {
        status: status.map_err(|error| Error::Request(error.into()))?,
        length: length.and_then(|length| length.to_str().ok()?.parse().ok()),
        headers,
        peer: None,
        blocks: futures::stream::empty().boxed(),
    };
    Ok((head, answer.body()))
}
