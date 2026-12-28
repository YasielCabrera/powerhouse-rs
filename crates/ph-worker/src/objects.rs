//! The other objects that are the same server, by the platform. A message to
//! them goes from object to object, and no client can send one.
use crate::{exchange, files::Bucket, server::Host};
use anyhow::{Context, Result, anyhow, ensure};
use axum::{extract::Request, response::Response};
use js_sys::{Array, Uint8Array};
use ph_api::Peers;
use ph_attachments::Blobs;
use ph_store::{Commit, Store};
use ph_switchboard::{Folders, Objects};
use send_wrapper::SendWrapper;
use std::sync::Arc;
use wasm_bindgen::prelude::*;

/// How many objects this server had at most. Only the first one has it, and
/// only if there are others.
const COUNT: (&str, &str) = ("runtime.objects", "count");

struct Others(Arc<SendWrapper<Host>>);

fn failed(error: JsValue) -> anyhow::Error {
    let text = error.dyn_ref::<js_sys::Error>().map(|e| e.message());
    anyhow!(text.map_or_else(|| format!("{error:?}"), String::from))
}
#[async_trait::async_trait]
impl Peers for Others {
    async fn ask(&self, object: usize, question: String) -> Result<String> {
        let answer = SendWrapper::new(self.0.ask(object, &question));
        let answer = SendWrapper::new(answer.await.map_err(failed)?);
        answer.as_string().context("the answer is no text")
    }
    async fn send(&self, object: usize, request: Request) -> Result<Response> {
        let (parts, body) = request.into_parts();
        let body = axum::body::to_bytes(body, usize::MAX).await?;
        let host = parts.headers.get("host").and_then(|v| v.to_str().ok());
        let url = format!("https://{}{}", host.unwrap_or("object"), parts.uri);
        let headers = SendWrapper::new(Array::new());
        for (name, value) in &parts.headers {
            if let (false, Ok(value)) = (name == "host", value.to_str()) {
                headers.push(&Array::of2(&name.as_str().into(), &value.into()));
            }
        }
        let body = SendWrapper::new(Uint8Array::from(&body[..]));
        let sent = self.0.send(object, &url, &headers, body.take());
        let answer = SendWrapper::new(SendWrapper::new(sent).await.map_err(failed)?);
        exchange::received(answer.unchecked_ref())
    }
}

/// The place of this object, or `None` if it is alone. The settings can have
/// fewer objects than before, and then nobody would find some drives.
pub async fn join(host: &Arc<SendWrapper<Host>>, store: &dyn Store) -> Result<Option<Objects>> {
    let (own, count) = (host.object(), host.objects());
    if own == ph_api::HOME {
        let before = store.get(COUNT.0, COUNT.1).await?;
        let most = before.value.and_then(|v| v.as_u64()).unwrap_or(1) as usize;
        ensure!(
            count >= most,
            "this server has drives in {most} objects, and PH_SWITCHBOARD_OBJECTS is {count}. Set it to {most} again"
        );
        if count > most {
            let mut commit = Commit::default();
            commit
                .guard(COUNT.0, COUNT.1, before.revision)
                .put(COUNT.0, COUNT.1, count.into());
            store.commit(commit).await?;
        }
    }
    if count == 1 {
        return Ok(None);
    }
    let peers = Arc::new(Others(host.clone()));
    let folders = host.clone();
    let folders = move |object| -> Arc<dyn Blobs> {
        match folders.folder(object) {
            Some(files) => Arc::new(Bucket::new(files)),
            None => unreachable!("the deployment has a bucket"),
        }
    };
    let objects = Objects {
        own,
        count,
        peers,
        files: host.files().map(|_| Arc::new(folders) as Folders),
    };
    objects.prepare(store).await?;
    Ok(Some(objects))
}
