use super::{
    Gateway, Secret,
    routes::{Error, Result},
};
use axum::{
    body::Body,
    http::{
        HeaderValue,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    response::Response,
};
use ph_api::RequestContext;
use ph_http::{HeaderName, Method, Request, Url, header::AUTHORIZATION};
use regex::Regex;
use serde_json::{Value, json};
use std::{sync::LazyLock, time::Duration};

const FORWARDED: &[&str] = &[
    "messages",
    "tools",
    "tool_choice",
    "parallel_tool_calls",
    "temperature",
    "top_p",
    "frequency_penalty",
    "presence_penalty",
    "stop",
    "seed",
    "response_format",
    "stream",
    "stream_options",
];

fn redact(input: &str, key: &str) -> String {
    static BEARER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)Bearer\s+\S+").unwrap());
    static SK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)sk-[a-z0-9_-]{8,}").unwrap());
    let text = input.replace(key, "[redacted]");
    let clean = BEARER.replace_all(&text, "Bearer [redacted]");
    SK.replace_all(&clean, "[redacted]").into_owned()
}
const CHECK_TIME: Duration = Duration::from_secs(15);

impl From<ph_http::Error> for Error {
    fn from(_: ph_http::Error) -> Self {
        Self::unreachable()
    }
}
impl Gateway {
    fn url(&self, path: &str) -> Result<Url> {
        let url = Url::parse(&format!("{}{path}", self.options.upstream_url));
        url.map_err(|_| Error::unreachable())
    }
    fn request(&self, method: Method, path: &str, key: &str) -> Result<Request> {
        let referer = HeaderName::from_static("http-referer");
        let title = HeaderName::from_static("x-title");
        let bearer = zeroize::Zeroizing::new(format!("Bearer {key}"));
        Ok(Request::new(method, self.url(path)?)
            .header(AUTHORIZATION, &bearer)?
            .header(referer, &self.options.app_url)?
            .header(title, &self.options.app_title)?)
    }
    pub(super) async fn check_key(&self, key: &str) -> Result<()> {
        let mut request = self.request(Method::GET, "/key", key)?;
        request.timeout = Some(CHECK_TIME);
        let check = self.http.send(request).await?;
        if !check.status.is_success() {
            return Err(Error::bad(
                "invalid_key",
                format!(
                    "OpenRouter did not accept this key (HTTP {}).",
                    check.status.as_u16()
                ),
            ));
        }
        Ok(())
    }
    pub(super) async fn check_model(&self, model: &str) -> Result<()> {
        let mut request = Request::get(self.url("/models")?);
        request.timeout = Some(CHECK_TIME);
        let answer = self.http.send(request).await?;
        if !answer.status.is_success() {
            return Err(Error::unreachable());
        }
        let list: Value = answer.json(16 * 1024 * 1024).await?;
        if !list["data"]
            .as_array()
            .is_some_and(|a| a.iter().any(|v| v["id"] == model))
        {
            return Err(Error::bad(
                "invalid_model",
                format!("OpenRouter has no model \"{model}\"."),
            ));
        }
        Ok(())
    }
    pub(super) async fn prepare(&self, mut body: Value) -> Result<Value> {
        if !body["messages"].is_array() {
            return Err(Error::bad(
                "invalid_request",
                "A chat request needs messages.",
            ));
        }
        let limit = self.options.max_output_tokens;
        let count = match body["max_tokens"].as_f64() {
            Some(n) if n > 0. && n < f64::from(limit) => body["max_tokens"].clone(),
            _ => json!(limit),
        };
        let mut forwarded = json!({"max_tokens":count,"model":self.model().await?});
        for field in FORWARDED {
            if let Some(val) = body.get_mut(*field) {
                forwarded[*field] = val.take();
            }
        }
        Ok(forwarded)
    }
    pub(super) async fn forward(
        &self,
        key: Secret,
        chat: Option<Value>,
        ctx: RequestContext,
    ) -> Result<Response> {
        let streaming = chat.is_some();
        let request = match chat {
            Some(body) => self
                .request(Method::POST, "/chat/completions", key.expose())?
                .json(&body)?,
            None => self.request(Method::GET, "/models", key.expose())?,
        };
        let mut upstream = self.http.send(request).await.map_err(|e| match e {
            ph_http::Error::Timeout(_) => Error::silent(self.options.provider_seconds),
            other => other.into(),
        })?;
        let status = upstream.status;
        if !status.is_success() {
            let message = upstream
                .json::<Value>(256 * 1024)
                .await
                .ok()
                .and_then(|body| {
                    body["error"]["message"]
                        .as_str()
                        .map(|text| redact(text, key.expose()))
                })
                .unwrap_or_else(|| format!("The AI provider answered HTTP {}.", status.as_u16()));
            return Err(Error::provider(status, message));
        }
        drop(key);
        let mut response = Response::builder().status(status);
        response = if streaming {
            let content = upstream
                .headers
                .get(CONTENT_TYPE)
                .cloned()
                .unwrap_or_else(|| HeaderValue::from_static("text/event-stream"));
            response
                .header(CONTENT_TYPE, content)
                .header(CACHE_CONTROL, "no-cache")
                .header("x-accel-buffering", "no")
        } else {
            response.header(CONTENT_TYPE, "application/json")
        };
        // Backpressure and disconnect flow through the body stream, with
        // no detached proxy task or buffer of the complete conversation.
        let stream = async_stream::try_stream! {
            while let Some(chunk)=upstream.chunk().await.map_err(|_|std::io::Error::other("provider stream interrupted"))?{
                match ctx.is_admin() {
                    Ok(true)=>{}
                    // The answer is not complete, so it must not look like that.
                    Err(e) if let Some((_,text))=ph_api::undecided(&e)=>Err(std::io::Error::other(text))?,
                    _=>break,
                }
                yield chunk;
            }
        };
        fn body(
            s: impl futures::Stream<Item = std::io::Result<axum::body::Bytes>> + Send + 'static,
        ) -> Body {
            Body::from_stream(s)
        }
        response
            .body(body(stream))
            .map_err(|_| Error::unreachable())
    }
}
