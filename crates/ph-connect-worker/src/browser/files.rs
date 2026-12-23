use super::*;
use js_sys::Promise;
use ph_attachment_sync::{Outcome, TransferMode, Transport};
use std::time::Duration;
use wasm_bindgen_futures::JsFuture;

struct Browser {
    callback: Function,
    endpoint: String,
    authenticated: bool,
}
impl Browser {
    async fn call(&self, method: &str, id: &str, digest: &str) -> Result<String> {
        let failed = |_| anyhow::anyhow!("attachment transfer failed");
        let result = self
            .callback
            .call3(&JsValue::NULL, &method.into(), &id.into(), &digest.into())
            .map_err(failed)?;
        JsFuture::from(Promise::resolve(&result))
            .await
            .map_err(failed)?
            .as_string()
            .context("invalid transfer reply")
    }
}
#[async_trait::async_trait(?Send)]
impl Transport for Browser {
    fn origin(&self) -> &str {
        &self.endpoint
    }
    fn authenticated(&self) -> bool {
        self.authenticated
    }
    async fn cached(&self, digest: &str) -> Result<bool> {
        Ok(self.call("cached", "", digest).await? == "yes")
    }
    async fn exchange(&self, id: &str, digest: &str, upload: bool) -> Result<Outcome> {
        let response = self
            .call(if upload { "push" } else { "pull" }, id, digest)
            .await?;
        match response.as_str() {
            "ok" if upload => Ok(Outcome::Uploaded),
            "ok" => Ok(Outcome::Downloaded),
            "pending" => Ok(Outcome::Pending(Duration::from_secs(3))),
            "missing" => Err(ph_attachment_core::Error::Missing.into()),
            _ => anyhow::bail!("attachment transfer failed"),
        }
    }
}

pub(super) async fn transfer(
    service: &Service,
    id: &str,
    url: Option<&str>,
    authenticated: bool,
    mode: &str,
    callback: Function,
) -> Result<Value> {
    let r = service.client.reactor();
    r.check_author()?;
    let channel = service.sync.load(ph_sync::Role::Request, id).await?;
    ensure!(
        service.reaches(&channel, url)?,
        "unexpected attachment endpoint"
    );
    let mode: TransferMode = serde_json::from_value(json!(mode))?;
    let transport = Browser {
        callback,
        authenticated,
        endpoint: url.unwrap_or_default().into(),
    };
    let report = ph_attachment_sync::reconcile(r, &channel, &transport, mode, 8).await?;
    Ok(json!(report))
}
