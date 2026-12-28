//! GraphQL request peer. No custom service or translation proxy is needed.
use crate::{Model, Operation, Replica, signing};
use anyhow::{Context, Result, bail, ensure};
use chrono::Utc;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    thread,
    time::{Duration, Instant},
};
use ureq::Agent;

const REGISTER: &str = include_str!("graphql/touch.graphql");
const POLL: &str = include_str!("graphql/poll.graphql");
const PUSH: &str = include_str!("graphql/push.graphql");

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Channel {
    success: bool,
    ack_ordinal: u32,
    manifest: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    ack_ordinal: u32,
    has_more: bool,
    dead_letters: Vec<Value>,
    manifest_revision: String,
    peer_manifest_revision: String,
    envelopes: Vec<Envelope>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Envelope {
    #[serde(rename = "type")]
    kind: String,
    channel_meta: Meta,
    operations: Vec<Row>,
}

#[derive(Deserialize)]
struct Meta {
    id: String,
}

#[derive(Deserialize)]
struct Row {
    context: Coordinates,
    operation: Operation,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Coordinates {
    document_id: String,
    document_type: String,
    branch: String,
    scope: String,
    ordinal: u32,
}

#[derive(Default, Debug, Serialize)]
pub struct Exchange {
    pub polls: usize,
    pub pulled: usize,
    pub pushed: usize,
    pub received: u32,
    pub acknowledged: u32,
}

fn manifest(sequence: i64) -> Result<Value> {
    let mut supported = json!({
        "protocols": {"base-reducer":[3],"signature":[2]},
        "features":{}, "sequence":sequence,
    });
    let revision = signing::digest(&supported)?;
    supported["format"] = 1.into();
    supported["revision"] = revision.into();
    Ok(supported)
}

pub struct Peer {
    url: String,
    agent: Agent,
}

impl Peer {
    /// The open, disposable demo is intentionally restricted to loopback HTTP.
    pub fn loopback(url: &str) -> Result<Self> {
        let uri: ureq::http::Uri = url.parse()?;
        ensure!(
            uri.scheme_str() == Some("http")
                && uri.host() == Some("127.0.0.1")
                && uri.port_u16().is_some()
                && !url.contains('@'),
            "expected http://127.0.0.1:<port>/graphql/r"
        );
        let config = Agent::config_builder()
            .proxy(None)
            .max_redirects(0)
            .max_idle_age(Duration::from_secs(4))
            .timeout_global(Some(Duration::from_secs(10)))
            .build();
        Ok(Self {
            url: url.into(),
            agent: config.into(),
        })
    }

    fn request<T: DeserializeOwned>(&self, query: &str, vars: Value, name: &str) -> Result<T> {
        let mut response = self
            .agent
            .post(&self.url)
            .send_json(json!({"query":query, "variables":vars}))
            .with_context(|| name.to_owned())?;
        let mut body: Value = response
            .body_mut()
            .with_config()
            .limit(16 * 1024 * 1024)
            .read_json()?;
        if let Some(errors) = body.get("errors") {
            bail!("{name}: {errors}");
        }
        serde_json::from_value(body["data"][name].take())
            .with_context(|| format!("invalid {name} response"))
    }

    fn touch(&self, r: &Replica, local: &Value) -> Result<String> {
        let channel: Channel = self.request(
            REGISTER,
            json!({"input":{
                "id":r.channel, "name":format!("rust-{}", r.channel),
                "collectionId":format!("drive.main.{}", r.drive),
                "filter":{"documentId":[r.document],"scope":["document","global"],"branch":"main"},
                "sinceTimestampUtcMs":"0","manifest":local,
            }}),
            "touchChannel",
        )?;
        ensure!(channel.success, "channel refused");
        ensure!(
            channel.ack_ordinal <= r.local_head(),
            "server ack exceeds local history"
        );
        let remote = &channel.manifest;
        for (key, version) in [("base-reducer", 3), ("signature", 2)] {
            ensure!(
                remote["protocols"][key]
                    .as_array()
                    .is_some_and(|v| v.contains(&json!(version))),
                "peer does not advertise {key} {version}"
            );
        }
        Ok(remote["revision"]
            .as_str()
            .context("missing server revision")?
            .into())
    }

    fn push(&self, r: &Replica, revision: &str) -> Result<()> {
        let mut envelopes = Vec::new();
        let mut depends_on = Vec::new();
        for row in &r.journal {
            let Some(ordinal) = row.local_ordinal.filter(|&n| n > r.acknowledged) else {
                continue;
            };
            let op = &row.operation;
            envelopes.push(json!({
                "type":"OPERATIONS", "channelMeta":{"id":r.channel},
                "key":op.id, "dependsOn":depends_on,
                "operations":[{"operation":op, "context":{
                    "documentId":r.document, "documentType":r.model, "scope":op.action.scope,
                    "branch":"main", "ordinal":ordinal,
                }}],
            }));
            depends_on = vec![&op.id];
        }
        let accepted: bool = self.request(
            PUSH,
            json!({"envelopes":envelopes, "revision":revision}),
            "pushSyncEnvelopes",
        )?;
        ensure!(accepted, "push refused");
        Ok(())
    }

    /// A successful push only enqueues work. Poll until its ordinal has been
    /// acknowledged and a final empty poll has acknowledged the last durable page.
    pub fn sync(
        &self,
        replica: &mut Replica,
        model: &mut Model,
        mut save: impl FnMut(&Replica) -> Result<()>,
    ) -> Result<Exchange> {
        replica.validate(model)?;
        let start = Instant::now();
        let local = manifest(Utc::now().timestamp_millis())?;
        let remote = self.touch(replica, &local)?;
        let mut exchange = Exchange::default();
        loop {
            ensure!(
                start.elapsed() < Duration::from_secs(20),
                "sync timed out, {} unacknowledged edits, ready={}",
                replica.pending(),
                replica.is_ready()
            );
            let page: Page = self.request(POLL, json!({
                "channel":replica.channel, "received":replica.received, "revision":local["revision"],
            }), "pollSyncEnvelopes")?;
            exchange.polls += 1;
            ensure!(
                remote == page.manifest_revision
                    && local["revision"] == page.peer_manifest_revision,
                "manifest changed, sync again to renegotiate"
            );
            let more = page.has_more;
            let has_rows = !page.envelopes.is_empty();
            ensure!(!more || has_rows, "empty page claims more operations");
            if has_rows || page.ack_ordinal != replica.acknowledged || !page.dead_letters.is_empty()
            {
                let before = replica.journal.len();
                let next = stage(replica, model, page)?;
                save(&next)?;
                *replica = next;
                exchange.pulled += replica.journal.len() - before;
            }
            if more || has_rows {
                continue;
            }
            if replica.pending() > 0 && exchange.pushed == 0 {
                self.push(replica, &remote)?;
                exchange.pushed = replica.pending() as usize;
            } else if replica.pending() == 0 && replica.is_ready() {
                exchange.received = replica.received;
                exchange.acknowledged = replica.acknowledged;
                return Ok(exchange);
            }
            thread::sleep(Duration::from_millis(30));
        }
    }
}

fn stage(r: &Replica, model: &mut Model, page: Page) -> Result<Replica> {
    ensure!(
        page.dead_letters.is_empty(),
        "server dead letters: {:?}",
        page.dead_letters
    );
    ensure!(
        (r.acknowledged..=r.local_head()).contains(&page.ack_ordinal),
        "unexpected push ack"
    );
    let mut next = r.clone();
    next.acknowledged = page.ack_ordinal;
    for env in page.envelopes {
        ensure!(
            env.kind == "OPERATIONS"
                && env.channel_meta.id == r.channel
                && !env.operations.is_empty(),
            "unexpected sync envelope"
        );
        for Row {
            context: c,
            operation,
        } in env.operations
        {
            ensure!(
                c.document_id == r.document
                    && c.document_type == r.model
                    && c.branch == "main"
                    && c.scope == operation.action.scope
                    && c.ordinal > 0,
                "wrong operation coordinates"
            );
            next.receive(operation)?;
            // Ordinals may have gaps, or even arrive out of order across envelopes.
            next.received = next.received.max(c.ordinal);
        }
    }
    next.replay(model)?;
    Ok(next)
}

#[cfg(test)]
mod tests;
