//! Sends one request from WebAssembly and tells what came back.
#![cfg(target_arch = "wasm32")]
use futures::StreamExt;
use ph_http::{Body, Bytes, Cause, Client, Egress, Error, Method, Options, Request, Url, header};
use std::{sync::Arc, time::Duration};
use wasm_bindgen::prelude::*;

/// A guarded request follows the rule for an address that nobody trusts.
#[wasm_bindgen]
pub struct Probe {
    client: Arc<dyn Client>,
}

fn told(result: Result<String, Error>) -> String {
    match result {
        Ok(text) => text,
        Err(Error::Refused(_)) => "refused".into(),
        Err(Error::Timeout(_)) => "late".into(),
        Err(Error::TooLarge(_)) => "large".into(),
        Err(Error::Redirect(_)) => "redirect".into(),
        Err(error) => error.to_string(),
    }
}

#[wasm_bindgen]
impl Probe {
    #[wasm_bindgen(constructor)]
    pub fn new(whole: Option<u32>, idle: Option<u32>, guard: Option<String>) -> Self {
        let limit = |ms: Option<u32>| ms.map(|ms| Duration::from_millis(ms.into()));
        let egress = guard.map_or(Ok(Egress::operator()), |url| {
            Egress::new(&[], &Url::parse(&url).unwrap(), false)
        });
        let options = Options {
            timeout: limit(whole),
            connect_timeout: None,
            idle_timeout: limit(idle),
            egress: egress.unwrap(),
            direct: false,
        };
        let client = ph_http::open(options).unwrap();
        Self { client }
    }
    /// The status and the body, if it has no more than `most` bytes.
    pub async fn get(&self, url: String, most: usize) -> String {
        let answer = async {
            let request = Request::get(Url::parse(&url).unwrap());
            let request = request.header(header::AUTHORIZATION, "Bearer probe")?;
            let answer = self.client.send(request).await?;
            let status = answer.status.as_u16();
            let body = answer.read(most).await?;
            Ok(format!("{status} {}", String::from_utf8_lossy(&body)))
        };
        told(answer.await)
    }
    /// Read only the first block.
    pub async fn first(&self, url: String) -> String {
        let answer = async {
            let request = Request::get(Url::parse(&url).unwrap());
            let mut answer = self.client.send(request).await?;
            let block = answer.chunk().await?.unwrap_or_default();
            Ok(String::from_utf8_lossy(&block).into_owned())
        };
        told(answer.await)
    }
    /// Stop waiting for the answer after this time.
    pub async fn leave(&self, url: String, ms: u32) -> bool {
        let answer = self.client.send(Request::get(Url::parse(&url).unwrap()));
        let limit = Duration::from_millis(ms.into());
        ph_rt::time::timeout(limit, answer).await.is_err()
    }
    /// Send a body in blocks, and announce `more` bytes than it has.
    pub async fn put(&self, url: String, blocks: u8, size: usize, more: usize) -> String {
        let answer = async {
            let mut request = Request::new(Method::PUT, Url::parse(&url).unwrap());
            let length = usize::from(blocks) * size + more;
            let blocks = futures::stream::iter(0..blocks);
            let blocks = blocks.map(move |n| Ok::<_, Cause>(Bytes::from(vec![n; size])));
            request.body = Body::Stream(blocks.boxed(), length as u64);
            let answer = self.client.send(request).await?;
            Ok(String::from_utf8_lossy(&answer.read(100).await?).into_owned())
        };
        told(answer.await)
    }
}
