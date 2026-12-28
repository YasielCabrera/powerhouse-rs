use anyhow::Result;
use axum::{
    Json, Router,
    body::{Body, Bytes},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::StreamExt;
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Config, Switchboard, ai};
use reqwest::RequestBuilder;
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::sync::mpsc;

const ADDRESS: &str = "0x000000000000000000000000000000000000bbee";
const KEY: &str = "sk-or-v1-0123456789abcdef";
fn identity(config: &Config, address: &str) -> Result<String> {
    let key = AppKey::generate();
    config.node.credentials()?.grant(
        &Claims {
            address: address.into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        },
        None,
    )?;
    Ok(key
        .bearer(address, "eip155", 1, now(), 120, None)?
        .trim_start_matches("Bearer ")
        .to_owned())
}
struct Disconnected(mpsc::UnboundedSender<()>);
impl Drop for Disconnected {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// A server whose requests may take ten seconds, with this provider. The
/// requests save the key in the store and ask for an answer.
async fn gateway(
    folder: &Path,
    provider: &ph_api::Server,
    provider_seconds: u64,
) -> Result<(Switchboard, RequestBuilder, RequestBuilder)> {
    let mut cfg = Config::default();
    cfg.node.data_dir = folder.into();
    cfg.server.port = 0;
    cfg.server.request_seconds = 10;
    // A stop that waits for an answer would take an hour.
    cfg.server.drain_seconds = 3600;
    cfg.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    cfg.authorization.admins = vec![ADDRESS.into()];
    cfg.ai = Some(ai::Options {
        upstream_url: format!("http://{}", provider.address),
        default_model: "default/model".into(),
        provider_seconds,
        ..Default::default()
    });
    let key = identity(&cfg, ADDRESS)?;
    let sb = Switchboard::start(cfg).await?;
    let url = format!("{}/api/{}/ai", sb.url(), ai::PACKAGE);
    let client = reqwest::Client::new();
    let save = client.put(format!("{url}/key")).bearer_auth(&key);
    let save = save.json(&json!({"value":KEY}));
    let chat = client.post(format!("{url}/v1/chat/completions"));
    let chat = chat.bearer_auth(&key).json(&json!({"messages":[]}));
    Ok((sb, save, chat))
}
/// A provider that never answers. It tells about each request that arrives, and
/// about the end of each one.
async fn silent() -> Result<(
    ph_api::Server,
    mpsc::UnboundedReceiver<()>,
    mpsc::UnboundedReceiver<()>,
)> {
    let (arrived, requests) = mpsc::unbounded_channel();
    let (left, ended) = mpsc::unbounded_channel();
    let provider = Router::new().route("/key", get(StatusCode::OK)).route(
        "/chat/completions",
        post(move || async move {
            let _guard = Disconnected(left);
            arrived.send(()).unwrap();
            std::future::pending::<StatusCode>().await
        }),
    );
    let provider = ph_api::serve_router(provider, "127.0.0.1:0".parse()?).await?;
    Ok((provider, requests, ended))
}
/// Enough for a slow computer.
const PATIENCE: Duration = Duration::from_secs(60);

#[tokio::test]
async fn an_answer_can_take_longer_than_other_requests() -> Result<()> {
    let provider = Router::new().route("/key", get(StatusCode::OK)).route(
        "/chat/completions",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(15)).await;
            Json(json!({"choices":[{"message":{"content":"at last"}}]}))
        }),
    );
    let provider = ph_api::serve_router(provider, "127.0.0.1:0".parse()?).await?;
    let folder = tempfile::tempdir()?;
    let (sb, save, chat) = gateway(folder.path(), &provider, 300).await?;
    save.send().await?.error_for_status()?;
    let answer = chat.send().await?.error_for_status()?;
    let answer = answer.json::<Value>().await?;
    assert_eq!(answer["choices"][0]["message"]["content"], "at last");
    sb.stop().await
}

#[tokio::test]
async fn a_provider_without_an_answer_is_left() -> Result<()> {
    let (provider, mut requests, mut ended) = silent().await?;

    // The client leaves first.
    let folder = tempfile::tempdir()?;
    let (sb, save, chat) = gateway(folder.path(), &provider, 3600).await?;
    save.send().await?.error_for_status()?;
    let client = tokio::spawn(chat.send());
    tokio::time::timeout(PATIENCE, requests.recv()).await?;
    client.abort();
    tokio::time::timeout(PATIENCE, ended.recv()).await?;
    sb.stop().await?;

    // The store has the key, so the short time counts only for the answer.
    let (sb, _, chat) = gateway(folder.path(), &provider, 3).await?;
    let answer = chat.send().await?;
    assert_eq!(answer.status(), 504);
    let answer = answer.json::<Value>().await?;
    assert_eq!(answer["error"]["code"], "upstream_timeout");
    let text = answer["error"]["message"].as_str().unwrap();
    assert!(text.contains("nothing for 3 seconds"), "{text}");
    tokio::time::timeout(PATIENCE, ended.recv()).await?;
    sb.stop().await
}

#[tokio::test]
async fn an_account_has_sixteen_requests_and_a_stop_ends_them() -> Result<()> {
    let (provider, mut requests, mut ended) = silent().await?;
    let folder = tempfile::tempdir()?;
    let (sb, save, chat) = gateway(folder.path(), &provider, 3600).await?;
    save.send().await?.error_for_status()?;
    let ask = || chat.try_clone().unwrap().send();
    let mut waiting = vec![];
    for _ in 0..16 {
        waiting.push(tokio::spawn(ask()));
        tokio::time::timeout(PATIENCE, requests.recv()).await?;
    }
    let refused = ask().await?;
    assert_eq!(refused.status(), 429);
    let refused = refused.json::<Value>().await?;
    assert_eq!(refused["error"]["code"], "too_many_requests");
    // One that ends makes room for another.
    waiting.remove(0).abort();
    tokio::time::timeout(PATIENCE, ended.recv()).await?;
    waiting.push(tokio::spawn(ask()));
    tokio::time::timeout(PATIENCE, requests.recv()).await?;

    tokio::time::timeout(PATIENCE, sb.stop()).await??;
    for client in waiting {
        let answer = client.await??;
        assert_eq!(answer.status(), 503);
        let answer = answer.json::<Value>().await?;
        assert_eq!(answer["error"]["code"], "stopping");
    }
    Ok(())
}

#[tokio::test]
async fn a_stop_breaks_off_an_answer_that_has_begun() -> Result<()> {
    let provider = Router::new().route("/key", get(StatusCode::OK)).route(
        "/chat/completions",
        post(|| async {
            let first = async { Ok::<_, std::io::Error>(Bytes::from("data: partial\n\n")) };
            let rest = futures::stream::once(std::future::pending());
            Body::from_stream(futures::stream::once(first).chain(rest))
        }),
    );
    let provider = ph_api::serve_router(provider, "127.0.0.1:0".parse()?).await?;
    let folder = tempfile::tempdir()?;
    let (sb, save, chat) = gateway(folder.path(), &provider, 3600).await?;
    save.send().await?.error_for_status()?;
    let mut answer = chat.send().await?.error_for_status()?;
    assert_eq!(answer.chunk().await?.unwrap(), "data: partial\n\n");
    tokio::time::timeout(PATIENCE, sb.stop()).await??;
    // The client sees that the answer is not complete.
    assert!(answer.chunk().await.is_err());
    Ok(())
}

#[tokio::test]
async fn authenticated_gateway_enforces_host_configuration_and_streams() -> Result<()> {
    let (send, mut dropped) = mpsc::unbounded_channel();
    let (seen, mut calls) = mpsc::unbounded_channel();
    let upstream=Router::new()
        .route("/key",get(|h:HeaderMap|async move{
            if h[header::AUTHORIZATION]==format!("Bearer {KEY}"){StatusCode::OK}else{StatusCode::UNAUTHORIZED}
        }))
        .route("/models",get(|h:HeaderMap|async move{
            Json(json!({"data":[{"id":"host/model"}],"authenticated":h.contains_key(header::AUTHORIZATION)}))
        }))
        .route("/chat/completions",post(move|h:HeaderMap,Json(body):Json<Value>|async move{
            if h[header::AUTHORIZATION]!=format!("Bearer {KEY}"){return StatusCode::UNAUTHORIZED.into_response();}
            seen.send((h,body.clone())).unwrap();
            if body["stream"]==true{
                let guard=Disconnected(send);
                let stream=futures::stream::once(async move{
                    Ok::<_,std::io::Error>(Bytes::from("data: partial\n\n"))
                }).chain(futures::stream::once(async move{
                    let _guard=guard;
                    futures::future::pending().await
                }));
                return Response::builder().header(header::CONTENT_TYPE,"text/event-stream").body(Body::from_stream(stream)).unwrap();
            }
            if body["messages"][0]["content"]=="fail"{
                return (StatusCode::TOO_MANY_REQUESTS,Json(json!({"error":{"message":format!("limited {KEY} Bearer not-the-same sk-anotherfixture")}}))).into_response();
            }
            Json(json!({"choices":[{"message":{"content":"hello"}}]})).into_response()
        }));
    let mock = ph_api::serve_router(upstream, "127.0.0.1:0".parse()?).await?;
    let base = tempfile::tempdir()?;
    let mut cfg = Config::default();
    cfg.node.data_dir = base.path().into();
    cfg.server.port = 0;
    cfg.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    cfg.authorization.admins = vec![ADDRESS.into()];
    let demo = base.path().join("demo");
    cfg.ai = Some(ai::Options {
        upstream_url: format!("http://{}", mock.address),
        max_output_tokens: 128,
        default_model: "default/model".into(),
        demo_key_file: Some(demo.clone()),
        ..Default::default()
    });
    let key = identity(&cfg, ADDRESS)?;
    let other = identity(&cfg, "0x000000000000000000000000000000000000bead")?;
    let client = reqwest::Client::new();
    let sb = Switchboard::start(cfg.clone()).await?;
    let url = format!("{}/api/{}/ai", sb.url(), ai::PACKAGE);
    let status = || client.get(format!("{url}/status")).bearer_auth(&key);
    assert_eq!(
        client.get(format!("{url}/status")).send().await?.status(),
        401
    );
    assert_eq!(
        client
            .get(format!("{url}/status"))
            .bearer_auth(&other)
            .send()
            .await?
            .status(),
        403
    );
    let initial = status()
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(
        initial,
        json!({"configured":false,"keyHint":null,"keySetBy":null,"keySetAt":null,"model":"default/model","demoKeyAvailable":false})
    );
    let put = |path: &str| client.put(format!("{url}/{path}")).bearer_auth(&key);
    let chat = || {
        client
            .post(format!("{url}/v1/chat/completions"))
            .bearer_auth(&key)
    };
    assert_eq!(chat().json(&json!({})).send().await?.status(), 503);
    assert_eq!(put("key/demo").send().await?.status(), 404);
    assert_eq!(put("key").body("no key").send().await?.status(), 400);
    assert_eq!(
        put("key").body("x".repeat(4110)).send().await?.status(),
        413
    );
    let saved = put("key")
        .json(&json!({"value":KEY}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(saved["keySetBy"], ADDRESS);
    assert_eq!(saved["keyHint"], "sk-or-v1-…cdef");
    assert!(!saved.to_string().contains(KEY));
    assert_eq!(
        put("key")
            .json(&json!({"value":"no"}))
            .send()
            .await?
            .status(),
        400
    );
    assert_eq!(status().send().await?.json::<Value>().await?, saved);
    assert_eq!(
        put("model")
            .json(&json!({"model":"missing"}))
            .send()
            .await?
            .status(),
        400
    );
    put("model")
        .json(&json!({"model":"host/model"}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        client
            .get(format!("{url}/v1/models"))
            .bearer_auth(&key)
            .send()
            .await?
            .json::<Value>()
            .await?["authenticated"],
        true
    );
    assert_eq!(chat().json(&json!({})).send().await?.status(), 400);
    let answer=chat().json(&json!({"messages":[],"model":"override","max_tokens":9090,"temperature":0.7,"provider":{},"user":"bad"})).send().await?.error_for_status()?.json::<Value>().await?;
    assert_eq!(answer["choices"][0]["message"]["content"], "hello");
    let (headers, params) = calls.recv().await.unwrap();
    assert_eq!(headers["x-title"], "Powerhouse");
    assert_eq!(headers["http-referer"], "https://powerhouse.inc");
    assert_eq!(
        params,
        json!({"messages":[],"model":"host/model","temperature":0.7,"max_tokens":128})
    );
    let error = chat()
        .json(&json!({"messages":[{"content":"fail"}]}))
        .send()
        .await?;
    assert_eq!(error.status(), 429);
    assert_eq!(
        error.json::<Value>().await?["error"]["message"],
        "limited [redacted] Bearer [redacted] [redacted]"
    );
    let mut response = chat()
        .json(&json!({"messages":[],"stream":true}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(response.headers()["x-accel-buffering"], "no");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), response.chunk())
            .await??
            .unwrap(),
        "data: partial\n\n"
    );
    drop(response);
    assert!(
        tokio::time::timeout(Duration::from_secs(3), dropped.recv())
            .await?
            .is_some()
    );
    let snapshot = sb.app.runtime.reactor().store().export().await?;
    assert!(!serde_json::to_string(&snapshot)?.contains(KEY));
    sb.stop().await?;
    std::fs::write(demo, KEY)?;
    let sb = Switchboard::start(cfg).await?;
    let url = format!("{}/api/%40powerhousedao/switchboard/ai", sb.url());
    let snapshot = client
        .get(format!("{url}/status"))
        .bearer_auth(&key)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(snapshot["model"], "host/model");
    assert_eq!(snapshot["configured"], true);
    assert_eq!(snapshot["demoKeyAvailable"], true);
    let erased = client
        .delete(format!("{url}/key"))
        .bearer_auth(&key)
        .send()
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(erased["configured"], false);
    let again = client
        .put(format!("{url}/key/demo"))
        .bearer_auth(&key)
        .send()
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(again["configured"], true);
    sb.stop().await?;
    mock.stop().await?;
    Ok(())
}
