use super::*;
use ph_rt::{async_trait, duty::Budget, time::Instant};
use ph_sync::{Envelope, Page, Poll, Remote, Role, Touch, Touched, Transport};
use ph_sync_graphql::Graphql;
use std::{collections::BTreeMap, future::Future, sync::Mutex, time::Duration};
use tokio::sync::watch;

/// An exchange that still moves pauses after this time. The page goes on with a
/// new token, which is valid for a minute. One that stands still ends with an
/// error after this time, unless one request can take longer.
const EXCHANGE: Duration = Duration::from_secs(20);
/// The longest time for one request, as in TypeScript. A slow connection needs
/// it for a page of a large drive.
const REQUEST: Duration = Duration::from_secs(60);

/// The exchanges that wait for a server, and how to end them.
#[derive(Default)]
pub(crate) struct Exchanges(Mutex<BTreeMap<String, watch::Sender<bool>>>);
impl Exchanges {
    fn start<T: Transport>(&self, id: &str, inner: T) -> Result<Stoppable<T>> {
        let (stop, stopped) = watch::channel(false);
        self.open()?.insert(id.to_owned(), stop);
        Ok(Stoppable { inner, stopped })
    }
    fn stop(&self, id: &str) -> Result<()> {
        if let Some(stop) = self.open()?.remove(id) {
            stop.send_replace(true);
        }
        Ok(())
    }
    fn open(&self) -> Result<std::sync::MutexGuard<'_, BTreeMap<String, watch::Sender<bool>>>> {
        let open = self.0.lock();
        open.map_err(|_| anyhow::anyhow!("exchange registry unavailable"))
    }
}
/// Gives up a request that nobody needs any more. For the exchange that is the
/// same as a lost connection, so it never stops in the middle of a commit.
struct Stoppable<T> {
    inner: T,
    stopped: watch::Receiver<bool>,
}
impl<T> Stoppable<T> {
    async fn unless_stopped<R>(&self, request: impl Future<Output = Result<R>>) -> Result<R> {
        let mut stopped = self.stopped.clone();
        let stop = async move {
            if stopped.wait_for(|stop| *stop).await.is_err() {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            () = stop => anyhow::bail!("ExchangeStopped"),
            answer = request => answer,
        }
    }
}
#[async_trait]
impl<T: Transport> Transport for Stoppable<T> {
    fn source(&self) -> Option<String> {
        self.inner.source()
    }
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.unless_stopped(self.inner.touch(input)).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.unless_stopped(self.inner.poll(input)).await
    }
    async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
        self.unless_stopped(self.inner.push(envelopes, revision))
            .await
    }
}

/// `options.sinceTimestampUtcMs`: a number of milliseconds as text, as
/// TypeScript describes it, or the form that operations have.
fn since(options: &Value) -> Result<Option<i64>> {
    let text = match &options["sinceTimestampUtcMs"] {
        Value::Null => return Ok(None),
        Value::String(text) if text == "0" => return Ok(None),
        Value::String(text) => text,
        _ => anyhow::bail!("sinceTimestampUtcMs must be a text"),
    };
    let millis = text.parse().or_else(|_| ph_wire::parse_millis(text));
    millis
        .map(Some)
        .context("sinceTimestampUtcMs must be milliseconds since 1970 or an ISO 8601 time")
}
pub(crate) fn remote(config: &Value) -> Result<Remote> {
    let id = text(&config["id"])?;
    let collection = config["collectionId"]
        .as_str()
        .map(ph_drive::parse_collection)
        .transpose()?;
    let branch = config["filter"]["branch"]
        .as_str()
        .filter(|s| !s.is_empty())
        .or_else(|| config["branch"].as_str())
        .or_else(|| collection.map(|(_, b)| b))
        .unwrap_or("main");
    let drive = config["drive"]
        .as_str()
        .or_else(|| collection.map(|(d, _)| d))
        .context("missing drive ID")?;
    ensure!(
        collection.is_none_or(|parts| parts == (drive, branch)),
        "InvalidCollectionError"
    );
    let mut remote = Remote::branch(id, drive, branch);
    if let Some(name) = config["name"].as_str() {
        remote.name = name.into();
    }
    if config["filter"].is_object() {
        remote.filter = serde_json::from_value(config["filter"].clone())?;
    }
    remote.since = since(&config["options"])?;
    Ok(remote)
}
impl Service {
    async fn port(&self, op: &str, args: &Value) -> Result<Value> {
        let lock = || {
            self.ports
                .lock()
                .map_err(|_| anyhow::anyhow!("port registry unavailable"))
        };
        if op == "prune" {
            let live: std::collections::BTreeSet<_> = lock()?.keys().cloned().collect();
            for ch in self.sync.channels().await? {
                if ch.is_local_port() && !live.contains(&ch.id) {
                    self.sync.remove(Role::Request, &ch.id).await?;
                }
            }
            return Ok(Value::Null);
        }
        if op == "open" {
            let meta = &args[0];
            let target = remote(meta)?;
            let link = ph_sync::LocalChannel::open(
                &self.sync,
                &target,
                text(&meta["local"]["peerId"])?,
                text(&meta["local"]["channelName"])?,
            )
            .await?;
            let hello = link.hello().await?;
            lock()?.insert(target.id, link);
            return Ok(json!([hello.transport_value()]));
        }
        let id = text(&args[0])?;
        let link = lock()?.get(id).context("LocalPeerNotFound")?.clone();
        let messages = match op {
            "receive" => {
                link.receive(serde_json::from_value(args[1].clone())?)
                    .await?
            }
            "resend" => vec![link.resend().await?],
            "flush" => link.flush().await?,
            "close" => {
                self.sync.remove(Role::Request, id).await?;
                lock()?.remove(id);
                return Ok(Value::Null);
            }
            _ => anyhow::bail!("UnknownLocalPeerMethod"),
        };
        Ok(Value::Array(
            messages
                .iter()
                .map(ph_sync::LocalMessage::transport_value)
                .collect(),
        ))
    }
    /// A server has a URL. A local peer has none, only an open port.
    pub(crate) fn reaches(&self, channel: &ph_sync::Channel, url: Option<&str>) -> Result<bool> {
        if let Some(url) = url {
            return Ok(channel.matches_source(url) && !channel.is_local_port());
        }
        let ports = self
            .ports
            .lock()
            .map_err(|_| anyhow::anyhow!("port registry unavailable"))?;
        Ok(channel.is_local_port() && ports.contains_key(&channel.id))
    }
    pub(crate) async fn network(&self, name: &str, args: &Value) -> Result<Value> {
        if let Some(op) = name.strip_prefix("port.") {
            return self.port(op, args).await;
        }
        let config = &args[0];
        Ok(match name {
            "recover" => {
                self.sync.recover().await?;
                Value::Null
            }
            "register" | "greet" | "exchange" => {
                let target = remote(config)?;
                let url = text(&config["url"])?;
                let wait = config["parameters"]["requestTimeoutMs"].as_u64();
                let wait = wait.map_or(REQUEST, Duration::from_millis);
                let mut peer = Graphql::with_timeout(url, wait)?;
                if let Some(auth) = args[1].as_str() {
                    let auth = auth.to_owned();
                    peer = peer.authenticated(move || Ok(auth.clone()));
                }
                if name == "register" {
                    let channel = self.sync.register(&target, peer.source()).await?;
                    return Ok(json!(channel.info()));
                }
                let peer = self.exchanges.start(&target.id, peer)?;
                let limit = EXCHANGE.max(wait);
                if name == "greet" {
                    self.sync.greet(&target, &peer).await?;
                    Value::Null
                } else {
                    let budget = Budget::unlimited().until(Instant::now() + EXCHANGE);
                    let sync = &self.sync;
                    let report = match args[2] == true {
                        true => {
                            sync.sync_after_restore(&target, &peer, limit, &budget)
                                .await
                        }
                        false => sync.sync_within(&target, &peer, limit, &budget).await,
                    }?;
                    let mut result = json!(report);
                    if report.paused {
                        result["paused"] = true.into();
                        let health = self.sync.health(&target.id).unwrap_or_default();
                        result["pushFailures"] = health.push_failures.into();
                    }
                    result
                }
            }
            "abort" => {
                self.exchanges.stop(text(config)?)?;
                Value::Null
            }
            "remove" => {
                self.sync.remove(Role::Request, text(config)?).await?;
                Value::Null
            }
            "channels" => json!(
                self.sync
                    .channels()
                    .await?
                    .iter()
                    .map(|c| c.info())
                    .collect::<Vec<_>>()
            ),
            "listHolds" => {
                let name = config["remoteName"].as_str();
                let id = config["documentId"].as_str();
                let named = |ch: &ph_sync::Channel| name.is_none_or(|name| name == ch.name);
                let mut holds = vec![];
                for ch in self.sync.states_where(named).await? {
                    holds.append(&mut self.sync.holds_of(&ch).await?);
                }
                holds.retain(|hold| id.is_none_or(|id| id == hold.document_id));
                json!(holds)
            }
            "statuses" => {
                let ids: Vec<String> = serde_json::from_value(config.clone())?;
                json!(self.sync.statuses(&ids).await?)
            }
            "agreement" => {
                let collection = text(config)?;
                let channels = self.sync.states_in(collection).await?;
                self.sync.agreement(collection, &channels)
            }
            "basis" => self.sync.agreement_basis(),
            "setPeerManifest" => {
                self.sync
                    .set_peer_manifest(
                        Role::Request,
                        text(config)?,
                        serde_json::from_value(args[1].clone())?,
                    )
                    .await?;
                Value::Null
            }
            "details" => {
                let ch = self.sync.load(Role::Request, text(config)?).await?;
                let peer = ch
                    .peer_received_at
                    .map(|ts| json!({"receivedAtUtcMs":ts,"manifest":ch.peer}));
                json!({"info":ch.info(),"peer":peer,"deadLetters":ch.dead_letters})
            }
            "reset" | "retry" | "clear" => {
                let action = match name {
                    "reset" => ph_sync::Repair::Rebuild,
                    "retry" => ph_sync::Repair::Retry(text(&args[1])?),
                    _ => ph_sync::Repair::ClearDiagnostic(text(&args[1])?),
                };
                json!(
                    self.sync
                        .repair(Role::Request, text(config)?, action)
                        .await?
                )
            }
            "manifest" => json!(self.sync.manifest()),
            _ => anyhow::bail!("UnknownSyncMethod: {name}"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_time_has_the_form_of_an_operation_or_is_in_milliseconds() -> Result<()> {
        let parse = |options: Value| {
            let config = json!({"id":"a","collectionId":"drive.main.b","options":options});
            remote(&config).map(|remote| remote.since)
        };
        let start = Some(1_675_209_600_500);
        for (text, expected) in [
            ("2023-02-01T00:00:00.500Z", start),
            ("1675209600500", start),
            ("0", None),
        ] {
            assert_eq!(parse(json!({"sinceTimestampUtcMs":text}))?, expected);
        }
        assert_eq!(parse(Value::Null)?, None);
        assert!(parse(json!({"sinceTimestampUtcMs":"soon"})).is_err());
        Ok(())
    }
}
