//! One watch over several backends, of which some fail.
use anyhow::{Result, bail};
use async_trait::async_trait;
use futures::{StreamExt, channel::mpsc};
use ph_api::{ApiBuilder, Host, serve};
use ph_router::*;
use ph_sdk::{Client, Reactor};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const TIME: Duration = Duration::from_secs(20);

/// A backend whose subscriptions the test controls.
#[derive(Clone, Default)]
struct Feed {
    /// Absent while the backend refuses subscriptions.
    open: Arc<Mutex<Option<mpsc::UnboundedSender<Result<Value>>>>>,
    refuses: Arc<Mutex<bool>>,
}
impl Feed {
    fn send(&self, item: Result<Value>) {
        let open = self.open.lock().unwrap();
        open.as_ref().unwrap().unbounded_send(item).unwrap();
    }
    fn refuse(&self, refuses: bool) {
        *self.refuses.lock().unwrap() = refuses;
    }
    fn change(&self, id: &str) {
        self.send(Ok(json!({"type":"UPDATED","documents":[{"id":id}]})));
    }
}
#[async_trait]
impl Endpoint for Feed {
    async fn call(&self, _: &Request) -> Result<Value> {
        bail!("only subscriptions")
    }
    async fn subscribe(&self, _: &Request) -> Result<Changes> {
        if *self.refuses.lock().unwrap() {
            bail!("refused")
        }
        let (send, receive) = mpsc::unbounded();
        *self.open.lock().unwrap() = Some(send);
        Ok(Box::pin(receive))
    }
}
fn quick() -> Options {
    Options {
        watch_retry: Duration::from_millis(20),
        ..Default::default()
    }
}
async fn next(changes: &mut Changes) -> Result<Value> {
    tokio::time::timeout(TIME, changes.next()).await?.unwrap()
}

#[tokio::test]
async fn a_failed_backend_is_reported_and_followed_again() -> Result<()> {
    let (one, two) = (Feed::default(), Feed::default());
    let backends = vec![
        Backend::new("one", one.clone()),
        Backend::new("two", two.clone()),
    ];
    let r = Router::new(backends, quick())?;
    let mut changes = r.watch(&Filter::default()).await?;
    one.change("a");
    let first = next(&mut changes).await?;
    assert_eq!(
        (&first["backend"], &first["event"]["documents"][0]["id"]),
        (&json!("one"), &json!("a"))
    );
    // The copy of another backend is the same change.
    two.change("a");
    two.change("b");
    assert_eq!(
        next(&mut changes).await?["event"]["documents"][0]["id"],
        "b"
    );

    one.refuse(true);
    one.send(Err(anyhow::anyhow!("connection lost")));
    let lost = json!({"backend":"one","error":"connection lost"});
    assert_eq!(next(&mut changes).await?, lost);
    for id in ["c", "d"] {
        two.change(id);
        let event = next(&mut changes).await?;
        assert_eq!(
            (&event["backend"], &event["event"]["documents"][0]["id"]),
            (&json!("two"), &json!(id))
        );
    }
    one.refuse(false);
    let back = json!({"backend":"one","resumed":true});
    assert_eq!(next(&mut changes).await?, back);
    one.change("e");
    assert_eq!(
        next(&mut changes).await?["event"]["documents"][0]["id"],
        "e"
    );
    Ok(())
}

#[tokio::test]
async fn a_watch_starts_when_one_backend_accepts_it() -> Result<()> {
    let (one, two) = (Feed::default(), Feed::default());
    one.refuse(true);
    two.refuse(true);
    let down = Backend::new("two", two.clone());
    let r = Router::new(
        vec![Backend::new("one", one.clone()), down.clone()],
        quick(),
    )?;
    let error = r.watch(&Filter::default()).await.err().unwrap();
    let Some(Error::Partial(failures)) = error.downcast_ref() else {
        bail!("unexpected: {error:#}")
    };
    assert_eq!(failures.len(), 2);

    two.refuse(false);
    let mut changes = r.watch(&Filter::default()).await?;
    let refused = json!({"backend":"one","error":"refused"});
    assert_eq!(next(&mut changes).await?, refused);
    two.change("a");
    assert_eq!(next(&mut changes).await?["backend"], "two");
    one.refuse(false);
    assert_eq!(next(&mut changes).await?["resumed"], true);
    Ok(())
}

#[tokio::test]
async fn a_stopped_server_does_not_end_the_watch_of_another() -> Result<()> {
    let mut parts = vec![];
    for name in ["one", "two"] {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let host = Host::open(reactor.clone());
        let shutdown = host.shutdown.clone();
        let api = ApiBuilder::new(host).build()?;
        let server = serve(api, "127.0.0.1:0".parse()?).await?;
        let url = format!("http://{}/graphql/r", server.address);
        let backend = Backend::new(name, Graphql::new(&url)?);
        parts.push((Client::new(reactor), (shutdown, server), backend));
    }
    let backends = parts.iter().map(|(_, _, backend)| backend.clone());
    let r = Router::new(backends.collect(), quick())?;
    let mut changes = r.watch(&Filter::default()).await?;
    let (two, (_, second), _) = parts.pop().unwrap();
    let (_, (shutdown, first), _) = parts.pop().unwrap();
    shutdown.cancel();
    first.stop().await?;
    let lost = next(&mut changes).await?;
    assert_eq!(lost["backend"], "one");
    assert!(lost["error"].is_string(), "{lost}");
    let created = two.create_named(ph_examples::SPRINT, "Plan").await?;
    let event = next(&mut changes).await?;
    assert_eq!(event["backend"], "two");
    assert_eq!(event["event"]["documents"][0]["id"], created.header.id);
    drop(changes);
    second.stop().await
}
