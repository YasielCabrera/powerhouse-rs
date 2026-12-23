use anyhow::Result;
use async_trait::async_trait;
use futures::StreamExt;
use ph_api::{Api, ApiBuilder, Host, Identity, serve};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_router::*;
use ph_sdk::{Client, Reactor};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn api() -> Result<(Client, Api)> {
    let mut models = ph_examples::registry()?;
    ph_sdk::system_models::register(&mut models)?;
    let r = Reactor::memory(models)?;
    Ok((
        Client::new(r.clone()),
        ApiBuilder::new(Host::open(r)).build()?,
    ))
}
async fn sprint(c: &Client, name: &str) -> Result<DocumentKey> {
    Ok(c.create_named(ph_examples::SPRINT, name).await?.key())
}
fn local(label: &str, a: Api) -> Backend {
    Backend::embedded(label, a, Identity::default())
}
fn goal(s: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":s}))
}

#[tokio::test]
async fn real_http_misroute_updates_placement_and_preserves_jobs() -> Result<()> {
    let (one, a) = api()?;
    let (two, b) = api()?;
    let parent = two
        .create_named(ph_sdk::system_models::DRIVE, "drive")
        .await?
        .key();
    let key = sprint(&two, "child").await?;
    let server = serve(a, "127.0.0.1:0".parse()?).await?;
    let other = serve(b, "127.0.0.1:0".parse()?).await?;
    let url = format!("http://{}/graphql/r", server.address);
    let right = format!("http://{}/graphql/r", other.address);
    let r = Router::new(
        vec![
            Backend::new("a", Graphql::new(&url)?),
            Backend::new("b", Graphql::new(&right)?),
        ],
        Options::default(),
    )?;
    r.set_placement(&parent, "a")?;
    let result = r
        .write(&key, Some(&parent), &[goal("delivered once")], false)
        .await?;
    assert_eq!(result["state"]["global"]["goal"], "delivered once");
    assert_eq!(r.place(&parent)?.name, "b");
    assert_eq!(r.snapshot()["collections"][0]["source"], "corrected");
    assert_eq!(one.reactor().store().head().await?, 0);
    assert_eq!(two.read().require(&key).await?.revision("global"), 1);
    let job = r.submit(&key, &[goal("updated")]).await?;
    let id = job["id"].as_str().unwrap();
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let job = r.job(id).await.unwrap();
            if job["status"] == "READ_READY" {
                break job;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await?;
    let token = serde_json::from_value(status["consistencyToken"].clone())?;
    assert_eq!(
        r.at(&key, Some(&parent), Some(&token)).await?["document"]["state"]["global"]["goal"],
        "updated"
    );
    assert_eq!(
        r.operations(
            &key,
            &OperationFilter {
                scopes: Some(vec!["global".into()]),
                ..Default::default()
            },
            15,
            None
        )
        .await?["items"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let bad = reqwest::Client::new()
        .post(&url)
        .header("drive-id", "other")
        .header("authorization", "Bearer fake")
        .json(&json!({"query":"{documentServed(idOrSlug:\"test\")}"}))
        .send()
        .await?;
    assert_eq!(bad.status(), 401);
    server.stop().await?;
    other.stop().await?;
    Ok(())
}

#[tokio::test]
async fn strict_and_partial_pages_preserve_backend_cursors() -> Result<()> {
    let (one, a) = api()?;
    let (two, b) = api()?;
    for name in ["t1", "t2", "t3"] {
        sprint(&one, name).await?;
        sprint(&two, name).await?;
    }
    let x = local("x", a);
    let y = local("y", b);
    let r = Router::new(vec![x.clone(), y.clone()], Options::default())?;
    let search = Filter {
        document_type: Some(ph_examples::SPRINT.into()),
        ..Default::default()
    };
    let first = r.find(&search, 1, None, Mode::Strict).await?;
    assert_eq!(first.results.len(), 2);
    let cursor = first.next_cursor.as_deref().unwrap();
    assert_eq!(decode_cursor(cursor)?.len(), 2);
    assert_eq!(encode_cursor(&decode_cursor(cursor)?)?, cursor);
    assert!(
        r.find(&search, 1, Some("foreign"), Mode::Strict)
            .await
            .is_err()
    );
    assert!(
        decode_cursor(r#"router:v1:[{"backend":"x","cursor":"1"},{"backend":"x","cursor":"1"}]"#)
            .is_err()
    );
    let second = r.find(&search, 1, Some(cursor), Mode::Strict).await?;
    assert_ne!(second.results[0]["id"], first.results[0]["id"]);
    x.set_available(false);
    let err = r
        .find(&search, 1, Some(cursor), Mode::Strict)
        .await
        .unwrap_err();
    assert!(matches!(err.downcast_ref::<Error>(),Some(Error::Partial(v)) if v[0].backend=="x"));
    let partial = r.find(&search, 1, Some(cursor), Mode::Tolerant).await?;
    assert_eq!(partial.results[0], second.results[1]);
    assert_eq!(partial.failures.len(), 1);
    assert!(r.has(&DocumentKey::main("unknown")).await.is_err());
    assert!(
        r.has(&DocumentKey::main(
            second.results[1]["id"].as_str().unwrap()
        ))
        .await?
    );
    y.set_available(false);
    assert!(r.find(&search, 1, None, Mode::Tolerant).await.is_err());
    Ok(())
}

#[tokio::test]
async fn decline_spanning_writes_before_admission() -> Result<()> {
    let (one, a) = api()?;
    let (two, b) = api()?;
    let k = sprint(&one, "one").await?;
    let l = sprint(&two, "two").await?;
    let r = Router::new(vec![local("a", a), local("b", b)], Options::default())?;
    let plan = |id: &DocumentKey, label: &str| Plan {
        key: label.into(),
        document_id_or_slug: id.document_id.clone(),
        scope: "global".into(),
        branch: None,
        actions: vec![goal(label)],
        depends_on: vec![],
    };
    let batch = r.batch(&[plan(&k, "a"), plan(&l, "b")]).await.unwrap_err();
    assert!(matches!(
        batch.downcast_ref(),
        Some(Error::CrossBackendBatch)
    ));
    assert!(r.link(&k, &l, "child", Value::Null).await.is_err());
    assert_eq!(one.read().require(&k).await?.revision("global"), 0);
    let result = r.batch(&[plan(&k, "a")]).await?;
    assert_eq!(result["jobs"][0]["job"]["status"], "READ_READY");
    Ok(())
}

struct Timeout(Arc<AtomicUsize>);
#[async_trait]
impl Endpoint for Timeout {
    async fn call(&self, request: &Request) -> Result<Value> {
        // The router may ask who has the document. Only a write may not repeat.
        if request.field == "execute" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        anyhow::bail!("timeout after submission")
    }
}
#[tokio::test]
async fn timeout_is_not_a_refusal_and_placement_obeys_capabilities() -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    let first = Backend::new("a", Timeout(count.clone()));
    let second = Backend::new("b", Timeout(count.clone())).facts(Facts {
        known: true,
        durable_storage: true,
        ..Default::default()
    });
    let r = Router::new(
        vec![first, second],
        Options {
            default_requirements: Requirements {
                durable_storage: true,
                ..Default::default()
            },
            ..Default::default()
        },
    )?;
    let k = DocumentKey::main("here");
    assert_eq!(r.place(&k)?.name, "b");
    assert!(r.set_placement(&k, "a").is_err());
    assert!(r.write(&k, Some(&k), &[goal("run")], false).await.is_err());
    assert_eq!(count.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn embedded_identity_cannot_outlive_revocation() -> Result<()> {
    let (c, _) = api()?;
    let k = sprint(&c, "one").await?;
    let key = AppKey::generate();
    let user = "0x000000000000000000000000000000000000aaaa";
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: user.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    let auth = Credentials::default();
    auth.grant(&claims, None)?;
    let host = Host::new(
        c.reactor().clone(),
        Authorization::new(AuthorizationPolicy::AdminOnly, [user.into()], true),
        auth.clone(),
    );
    let token = key.bearer(user, "eip155", 1, now, 120, None)?;
    let principal = host.authenticate(Some(&token))?;
    let r = Router::new(
        vec![Backend::embedded(
            "x",
            ApiBuilder::new(host).build()?,
            principal,
        )],
        Options::default(),
    )?;
    assert_eq!(r.get(&k).await?["document"]["id"], k.document_id);
    auth.revoke(&claims)?;
    assert!(r.get(&k).await.is_err());
    Ok(())
}
#[tokio::test]
async fn subscribe_through_a_real_websocket() -> Result<()> {
    let (c, api) = api()?;
    let key = sprint(&c, "example").await?;
    let server = serve(api, "127.0.0.1:0".parse()?).await?;
    let remote = Backend::new(
        "r",
        Graphql::new(&format!("http://{}/graphql/r", server.address))?,
    );
    let r = Router::new(vec![remote], Options::default())?;
    let mut stream = r.watch(&Filter::default()).await?;
    let event=tokio::time::timeout(Duration::from_secs(4),async {
        loop {
            tokio::select!{
                item=stream.next()=>return item.unwrap(),
                _=tokio::time::sleep(Duration::from_millis(80))=>{c.apply(&key,goal("streamed")).await?;}
            }
        }
    }).await??;
    assert_eq!(
        event["event"]["documents"][0]["state"]["global"]["goal"],
        "streamed"
    );
    drop(stream);
    server.stop().await?;
    Ok(())
}
