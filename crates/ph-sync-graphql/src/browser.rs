//! Fetch in a window or a worker. Refuse redirects *before* a second request
//! can be sent and keep the same size and timeout limits as the native peer.
use super::*;
use js_sys::Uint8Array;
use wasm_bindgen::prelude::*;
use web_sys::{
    AbortSignal, Headers, RequestCache, RequestCredentials, RequestInit, RequestRedirect, Response,
};

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(catch, js_name = fetch)]
    async fn browser_fetch(url: &str, init: &RequestInit) -> std::result::Result<JsValue, JsValue>;
}

/// Whether the page that started this worker was loaded over plain HTTP.
pub(super) fn page_uses_http() -> bool {
    let location = js_sys::Reflect::get(&js_sys::global(), &"location".into());
    location
        .and_then(|location| js_sys::Reflect::get(&location, &"protocol".into()))
        .is_ok_and(|protocol| protocol == "http:")
}
fn failure(_: JsValue) -> anyhow::Error {
    anyhow::anyhow!("browser peer request failed")
}
impl Graphql {
    pub(super) async fn fetch(
        &self,
        body: Option<Value>,
        limit: usize,
    ) -> Result<(http::StatusCode, Vec<u8>)> {
        let init = RequestInit::new();
        let headers = Headers::new().map_err(failure)?;
        if let Some(body) = body {
            headers
                .set("content-type", "application/json")
                .map_err(failure)?;
            init.set_method("POST");
            init.set_body_opt_str(Some(&body.to_string()));
        }
        if let Some(auth) = &self.authorization {
            headers.set("authorization", &auth()?).map_err(failure)?;
        }
        if let Some(id) = &self.drive_id {
            headers.set("drive-id", id).map_err(failure)?;
        }
        init.set_headers_headers(&headers);
        init.set_redirect(RequestRedirect::Error);
        init.set_credentials(RequestCredentials::Omit);
        init.set_cache(RequestCache::NoStore);
        init.set_referrer("");
        let ms = u32::try_from(self.timeout.as_millis()).unwrap_or(i32::MAX as u32);
        init.set_signal(Some(&AbortSignal::timeout_with_u32(ms)));
        let response = browser_fetch(self.url.as_str(), &init)
            .await
            .map_err(failure)?
            .dyn_into::<Response>()
            .map_err(failure)?;
        let status = http::StatusCode::from_u16(response.status())?;
        let mut bytes = Vec::new();
        if !super::explained(status) {
            return Ok((status, bytes));
        }
        if let Some(raw) = response.body() {
            let mut stream = wasm_streams::ReadableStream::from_raw(raw).into_stream();
            while let Some(chunk) = stream.next().await {
                let part = chunk
                    .map_err(failure)?
                    .dyn_into::<Uint8Array>()
                    .map_err(failure)?;
                let len = part.length() as usize;
                ensure!(len <= limit - bytes.len(), "oversized GraphQL response");
                let start = bytes.len();
                bytes.resize(start + len, 0);
                part.copy_to(&mut bytes[start..]);
            }
        }
        Ok((status, bytes))
    }
}
