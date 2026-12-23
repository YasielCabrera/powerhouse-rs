//! One workflow calling another, as Activepieces' subflows piece does it. Its
//! requests go to an address that only this host answers.
use crate::{
    Answer, Engine, Parent, Result, Services, Value, Workflow, json,
    sealed::Given,
    services::HOST_ORIGIN,
    sources::{SourceStatus, callable},
};
use anyhow::Context;
use ph_sdk::Subject;
use std::sync::Arc;

const PARENT_RUN: &str = "ap-parent-run-id";
const FAIL_PARENT: &str = "ap-fail-parent-on-failure";

fn reply(status: u16, body: Value) -> Value {
    json!({"status":status,"body":body})
}
fn message(status: u16, text: impl Into<String>) -> Value {
    reply(status, json!({"message":text.into()}))
}
impl Engine {
    /// Workflows in the caller's drive that start with a Callable Flow trigger.
    async fn callable_from(
        &self,
        caller: &str,
        person: Option<&Subject>,
    ) -> Result<Vec<Arc<Workflow>>> {
        let callable = |flow: &Workflow| flow.definition.trigger.as_ref().is_some_and(callable);
        let Some(docs) = self.documents.as_ref().filter(|docs| docs.covers(caller)) else {
            let own = self.definition(caller).context("workflow not registered")?;
            let flows = self
                .flows
                .values()
                .filter(|flow| flow.drive_id == own.drive_id);
            return Ok(flows.filter(|flow| callable(flow)).cloned().collect());
        };
        self.follow().await?;
        let mut found = vec![];
        let drives = docs.drives(caller).await?;
        let person = person.cloned().or_else(|| self.publisher(caller));
        let reader = docs.acting_for(&person.unwrap_or_default());
        for flow in self.flows() {
            if docs.covers(&flow.id)
                && callable(&flow)
                && !docs.drives(&flow.id).await?.is_disjoint(&drives)
                && reader.can_open(&flow.id).await?
            {
                found.push(flow);
            }
        }
        Ok(found)
    }
    pub(crate) async fn callable_flows(
        &self,
        caller: &str,
        person: Option<&Subject>,
        a: &Value,
    ) -> Result<Value> {
        let wanted = a["externalIds"].as_array();
        let data = self
            .callable_from(caller, person)
            .await?
            .iter()
            .filter(|flow| wanted.is_none_or(|ids| ids.iter().any(|id| id == &flow.id)))
            .map(|flow| {
                let t = flow.definition.trigger.as_ref();
                json!({"id":flow.id,"externalId":flow.id,"status":"ENABLED","version":{
                    "id":format!("{}@{}",flow.id,flow.version.unwrap_or(1)),
                    "displayName":self.title(flow),
                    "trigger":{"type":"PIECE_TRIGGER","settings":{
                        "pieceName":t.map(|t|&t.piece_name),"pieceVersion":t.map(|t|&t.piece_version),
                        "triggerName":t.map(|t|&t.trigger_name),
                        "input":t.map(|t|&t.config).filter(|c|c.is_object()).cloned().unwrap_or(json!({}))}}}})
            })
            .collect::<Vec<_>>();
        Ok(json!({"data":data}))
    }
    pub(crate) async fn host_request(&self, from: &Services<'_>, a: &Value) -> Result<Value> {
        let path = a["path"].as_str().context("missing path")?;
        let url = oauth2::url::Url::parse(HOST_ORIGIN)?.join(path)?;
        let parts = url
            .path_segments()
            .map(|parts| parts.collect::<Vec<_>>())
            .unwrap_or_default();
        let headers = &a["headers"];
        let text = a["body"].as_str().filter(|body| !body.is_empty());
        let body = text.map_or(Value::Null, |text| {
            serde_json::from_str(text).unwrap_or_else(|_| json!(text))
        });
        match (a["method"].as_str(), parts.as_slice()) {
            (Some("POST"), ["v1", "waitpoints", token]) => {
                let payload = json!({"body":body,"headers":headers,"queryParams":{}});
                if let Some((run, _)) = from.step
                    && let Some(row) = self.link_for_token(token).await?
                {
                    self.share_documents(run, &row.link.run).await?;
                }
                let given = Given::new(payload, from.known.clone());
                let status = match self.answer_with(token, given).await? {
                    Answer::Resumed { .. } => "resumed",
                    Answer::Already => "already",
                    Answer::Gone | Answer::Unknown => "gone",
                };
                Ok(reply(
                    200,
                    json!({"status":status,"discarded":status=="gone"}),
                ))
            }
            (Some("POST"), ["v1", "webhooks", target]) => {
                self.call_flow(from, target, headers, body).await
            }
            (method, _) => Ok(message(
                404,
                format!("Nothing is served at {} {path}", method.unwrap_or("GET")),
            )),
        }
    }
    async fn call_flow(
        &self,
        from: &Services<'_>,
        target: &str,
        headers: &Value,
        body: Value,
    ) -> Result<Value> {
        let target = percent(target);
        let Some(flow) = self
            .callable_from(from.flow, from.person.as_ref())
            .await?
            .into_iter()
            .find(|flow| flow.id == target)
            .filter(|_| from.sandbox.is_none())
        else {
            return Ok(message(
                404,
                format!("No workflow \"{target}\" is callable from here"),
            ));
        };
        let run = from.step.map(|(run, _)| run);
        if let (Some(run), Some(claimed)) = (run, headers[PARENT_RUN].as_str())
            && claimed != run.id
        {
            return Ok(message(403, "A run can only call on its own behalf"));
        }
        let enabled = self
            .source(&flow.id)
            .await?
            .is_some_and(|s| s.status == SourceStatus::Enabled);
        if !enabled {
            return Ok(message(
                409,
                format!("Workflow \"{}\" is not enabled", flow.id),
            ));
        }
        let mut input = match body {
            Value::Object(_) => body,
            data => json!({"data":data}),
        };
        let callback = input["callbackUrl"]
            .as_str()
            .and_then(|url| Some((url.to_owned(), self.callback_token(url)?)));
        if let Some((_, token)) = &callback {
            input["callbackUrl"] = json!(format!("{HOST_ORIGIN}/v1/waitpoints/{token}"));
        }
        let mut waitpoint_id = None;
        if let (Some(run), Some((_, token))) = (run, &callback)
            && headers[FAIL_PARENT] == "true"
            && let Some(row) = self.link_for_token(token).await?
            && row.link.run == run.id
        {
            waitpoint_id = Some(row.link.waitpoint);
        }
        let mut called = json!({"data":input["data"]});
        if !input["callbackUrl"].is_null() {
            called["callbackUrl"] = input["callbackUrl"].clone();
        }
        let payload = json!({"method":"POST","path":format!("/v1/webhooks/{}",flow.id),
            "headers":headers,"queryParams":{},"body":called});
        let given = Given::new(payload, from.known.clone());
        let parent = run.map(|run| Parent {
            run_id: run.id.clone(),
            waitpoint_id,
        });
        Ok(match self.deliver_now(&flow.id, given, parent).await {
            Ok(runs) => reply(200, json!({"runId":runs.first()})),
            Err(error) => message(500, error.to_string()),
        })
    }
    /// The token of a resume URL that this host handed out.
    fn callback_token(&self, url: &str) -> Option<String> {
        let local = format!("{HOST_ORIGIN}/v1/waitpoints/");
        let public = self
            .public_url
            .as_ref()
            .map(|base| format!("{base}/workflows/waitpoints/"));
        let rest = url
            .strip_prefix(&local)
            .or_else(|| url.strip_prefix(public.as_deref()?))?;
        let token = rest.split(['/', '?', '#']).next()?;
        (!token.is_empty()).then(|| token.to_owned())
    }
}
/// The text of an encoded part of an address.
pub(crate) fn percent(segment: &str) -> String {
    let escaped = segment.replace('+', "%2B").replace('&', "%26");
    oauth2::url::form_urlencoded::parse(format!("v={escaped}").as_bytes())
        .next()
        .map(|(_, value)| value.into_owned())
        .unwrap_or_default()
}
