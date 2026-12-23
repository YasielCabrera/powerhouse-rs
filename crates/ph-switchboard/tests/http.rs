use anyhow::{Context, Result, ensure};
use axum::{Extension, Router, routing::get};
use hmac::{Hmac, Mac};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Builder, Config, Scope, Switchboard, api};
use serde_json::Value;
use std::path::{Path, PathBuf};

const ADDRESS: &str = "0x0000000000000000000000000000000000001234";
fn configure(dir: &Path, export: &str) -> Result<(Config, String)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let mut package = PackageManifest::new("@sample/rest");
    let name = "http.ts";
    std::fs::copy(root.join("interop").join(name), dir.join(name))?;
    package.artifacts.push(Artifact::capture(dir, name)?);
    package.extensions.push(ExtensionEntry {
        kind: "subgraph".into(),
        export: export.into(),
        path: name.into(),
        options: serde_json::json!({}),
    });
    let file = dir.join("package.json");
    std::fs::write(&file, serde_json::to_vec(&package)?)?;
    let mut cfg = Config::default();
    cfg.node.data_dir = dir.join("state");
    cfg.server.port = 0;
    cfg.server.prefix = "/hub".into();
    cfg.server.public_url = Some("https://switchboard.test".into());
    cfg.node.packages.push(file);
    cfg.authorization.audience = Some("rest".into());
    let key = AppKey::generate();
    cfg.authorization.admins.push(ADDRESS.into());
    cfg.authorization.policy = ph_identity::AuthorizationPolicy::DocumentPermissions;
    let claims = Claims {
        address: ADDRESS.into(),
        app_key: key.did().into(),
        network_id: "eip155".into(),
        chain_id: 1,
        expires_at: None,
    };
    let token = key.bearer(ADDRESS, "eip155", 1, now(), 180, Some("rest"))?;
    cfg.node.credentials()?.grant(&claims, None)?;
    Ok((cfg, token))
}
async fn start(cfg: Config) -> Result<Switchboard> {
    let native = Router::new().route(
        "/me",
        get(
            |Extension(ctx): Extension<api::RequestContext>| async move {
                ctx.subject.address.clone().unwrap_or_default()
            },
        ),
    );
    let mut builder = Builder::new(cfg).scope(Scope::new("@sample/native", native));
    builder.javascript.output = ph_extensions::Output::Print;
    builder.start().await
}
fn scratch() -> Result<tempfile::TempDir> {
    Ok(tempfile::tempdir_in(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"),
    )?)
}
#[tokio::test]
async fn conflicting_routes_do_not_bind() -> Result<()> {
    let tmp = scratch()?;
    let (mut cfg, _) = configure(tmp.path(), "Conflicting")?;
    // The server leaves out the subgraph with all of its routes.
    let app = Builder::new(cfg.clone()).prepare().await?;
    let omitted = app.status()["omittedSubgraphs"].to_string();
    app.close().await?;
    ensure!(omitted.contains("conflicting package routes"), "{omitted}");
    cfg.strict_extensions = true;
    let err = Builder::new(cfg)
        .prepare()
        .await
        .err()
        .context("unexpectedly started")?;
    ensure!(
        format!("{err:#}").contains("conflicting package routes"),
        "{err:#}"
    );
    let mut cfg = Config::default();
    cfg.node.data_dir = tmp.path().join("other");
    assert!(
        Builder::new(cfg)
            .scope(Scope::new("../escape", Router::new()))
            .prepare()
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn rust_and_ts_routes_share_auth_and_namespaces() -> Result<()> {
    let tmp = scratch()?;
    let (cfg, token) = configure(tmp.path(), "Routes")?;
    let app = start(cfg).await?;
    let root = format!("{}/api", app.url());
    let base = format!("{root}/@sample/rest");
    let http = reqwest::Client::new();
    for owner in [
        "@sample/native",
        "%40sample/native",
        "@sample/rest",
        "%40sample/rest",
    ] {
        let url = format!("{root}/{owner}/me");
        assert_eq!(http.get(&url).send().await?.status(), 401, "{url}");
        let response = http
            .get(&url)
            .header("authorization", &token)
            .send()
            .await?;
        assert_eq!(response.status(), 200, "{url}");
        let value = response.text().await?;
        assert!(value.contains(ADDRESS), "{value}");
        if owner.ends_with("/rest") {
            assert!(value.contains(r#""enabled":true"#));
        }
    }
    let path = format!("{base}/projects/Caf%C3%A9?ok=2");
    let response = http
        .get(&path)
        .header("authorization", &token)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(response["name"], "@sample/rest");
    assert_eq!(response["route"], "Café");
    assert_eq!(response["origin"], "https://switchboard.test/hub");
    assert_eq!(
        response["url"],
        "https://switchboard.test/hub/api/@sample/rest/projects/:id"
    );
    assert!(response["actor"].is_null() && response["secret"].is_null());
    assert!(
        http.head(&path)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?
            .is_empty()
    );
    assert_eq!(
        http.get(format!("{base}/try")).send().await?.text().await?,
        "guest"
    );
    assert_eq!(
        http.get(format!("{base}/try"))
            .header("authorization", "bad")
            .send()
            .await?
            .status(),
        401
    );
    assert_eq!(
        http.get(format!("{base}/nested/test/1"))
            .send()
            .await?
            .text()
            .await?,
        "/hub/api/@sample/rest/nested/test/1"
    );
    assert_eq!(http.get(format!("{base}/old")).send().await?.status(), 404);
    let bytes = vec![0, 10, 255, 128, 31, 0];
    let echo = || http.post(format!("{base}/echo"));
    assert_eq!(echo().body(bytes.clone()).send().await?.status(), 403);
    assert_eq!(
        echo()
            .header("x-pass", "allow")
            .body(vec![7; 33])
            .send()
            .await?
            .status(),
        413
    );
    assert_eq!(
        echo()
            .header("x-pass", "allow")
            .body(bytes.clone())
            .send()
            .await?
            .text()
            .await?,
        hex::encode(&bytes)
    );
    let node = http
        .put(format!("{base}/node"))
        .body(bytes.clone())
        .send()
        .await?;
    assert_eq!(node.status(), 201);
    assert_eq!(node.headers()["x-host"], "node");
    assert_eq!(node.bytes().await?.as_ref(), &bytes);
    app.stop().await
}

/// A package builds links from the address in its request.
#[tokio::test]
async fn package_routes_see_the_address_that_the_client_used() -> Result<()> {
    const PAGE: &str = "https://app.example.org";
    let path = "/hub/api/@sample/rest/projects/1?ok=2";
    for (trusted, public) in [
        (true, None),
        (false, None),
        (true, Some("https://switchboard.test")),
    ] {
        let tmp = scratch()?;
        let (mut cfg, _) = configure(tmp.path(), "Routes")?;
        cfg.server.trust_forwarded_headers = trusted;
        cfg.server.public_url = public.map(str::to_owned);
        cfg.server.origins = vec![PAGE.into()];
        let app = start(cfg).await?;
        let base = format!("http://{}", app.address());
        let http = reqwest::Client::new();
        let get = |prefix: &str| {
            http.get(format!("{base}{path}"))
                .header("x-forwarded-proto", "https")
                .header("x-forwarded-host", "sb.example.org, inner")
                .header("x-forwarded-prefix", prefix)
        };
        let reply: Value = get("/team").send().await?.json().await?;
        let outside = match (public, trusted) {
            (Some(origin), _) => origin.to_owned(),
            (None, true) => "https://sb.example.org/team".into(),
            (None, false) => base.clone(),
        };
        assert_eq!(reply["request"], format!("{outside}{path}"));
        assert_eq!(reply["origin"], format!("{outside}/hub"));
        let unusable = get("//elsewhere").send().await?.status();
        let expected = if trusted && public.is_none() {
            400
        } else {
            200
        };
        assert_eq!(unusable, expected);

        // A page of another origin may send the headers of the package.
        let preflight = http
            .request(reqwest::Method::OPTIONS, format!("{base}{path}"))
            .header("origin", PAGE)
            .header("access-control-request-method", "GET")
            .header("access-control-request-headers", "x-team")
            .send()
            .await?;
        assert_eq!(
            preflight.headers()["access-control-allow-headers"],
            "x-team"
        );
        let response = get("").header("origin", PAGE).header("x-team", "blue");
        let response = response.send().await?;
        assert_eq!(response.headers()["access-control-allow-origin"], PAGE);
        assert_eq!(response.json::<Value>().await?["team"], "blue");
        app.stop().await?;
    }
    Ok(())
}

async fn graph(app: &Switchboard, token: &str, q: &'static str) -> Result<Value> {
    let actor = app.app.api.host.authenticate(Some(token))?;
    let result = app.app.api.execute("routes", actor, q).await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    Ok(result.data.into_json()?)
}
async fn arm(app: &Switchboard, token: &str) -> Result<Value> {
    let result = graph(app, token, r#"mutation{arm(key:"a")}"#).await?;
    Ok(serde_json::from_str(result["arm"].as_str().unwrap())?)
}
fn signed(data: &str, seconds: i64) -> String {
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(b"test-only").unwrap();
    mac.update(format!("{seconds}.{data}").as_bytes());
    format!(
        "t={seconds},v1=00,v1={}",
        hex::encode(mac.finalize().into_bytes())
    )
}
#[tokio::test]
async fn webhook_keys_survive_restarts_and_verify_before_dedupe() -> Result<()> {
    let tmp = scratch()?;
    let (cfg, bearer) = configure(tmp.path(), "Routes")?;
    let app = start(cfg.clone()).await?;
    let result = app
        .app
        .api
        .execute("routes", Default::default(), "{hookList}")
        .await?;
    assert!(!result.errors.is_empty());
    let entry = arm(&app, &bearer).await?;
    assert_eq!(arm(&app, &bearer).await?, entry);
    let token = entry["token"].as_str().unwrap();
    assert_eq!(token.len(), 32);
    assert_eq!(
        entry["url"],
        format!("https://switchboard.test/hub/webhooks/{token}")
    );
    let full = |app: &Switchboard| format!("{}/webhooks/{token}", app.url());
    let url = full(&app);
    let http = reqwest::Client::new();
    let other: Value = serde_json::from_str(
        graph(&app, &bearer, r#"mutation{arm(key:"off")}"#).await?["arm"]
            .as_str()
            .unwrap(),
    )?;
    let inactive = other["token"].as_str().unwrap();
    assert_eq!(
        http.post(format!("{}/webhooks/{inactive}", app.url()))
            .send()
            .await?
            .status(),
        404
    );
    assert_eq!(http.get(&url).send().await?.status(), 405);
    assert_eq!(
        http.post(&url).body(vec![1; 257]).send().await?.status(),
        413
    );
    let body = r#"{ "event": {"id":20}, "text":"café" }"#;
    let post = |path: &str| {
        http.post(path)
            .body(body)
            .header("authorization", "secret")
            .header("content-type", "application/problem+json")
    };
    let send = |path: &str| post(path).header("x-confirm", signed(body, now()));
    for signature in [
        signed(body, now() - 301),
        signed(body, now() + 302),
        signed("changed", now()),
    ] {
        assert_eq!(
            post(&url)
                .header("x-confirm", signature)
                .send()
                .await?
                .status(),
            401
        );
    }
    assert_eq!(
        send(&format!("{url}?echo=hi")).send().await?.text().await?,
        "hi"
    );
    assert_eq!(
        send(&format!("{url}?skip=true")).send().await?.status(),
        503
    );
    let good = send(&url).send().await?;
    assert_eq!(good.status(), 202);
    assert_eq!(good.headers()["x-observed"], "1");
    let data = good.json::<Value>().await?;
    assert_eq!(data["key"], "a");
    assert_eq!(data["raw"], body);
    assert_eq!(data["body"]["event"]["id"], 20);
    for key in ["authorization", "x-confirm"] {
        assert_eq!(data["headers"][key], "[redacted]");
    }
    assert_eq!(send(&url).send().await?.status(), 200);
    assert_eq!(post(&url).send().await?.status(), 401);
    app.stop().await?;
    let app = start(cfg).await?;
    assert_eq!(arm(&app, &bearer).await?, entry);
    assert_eq!(send(&full(&app)).send().await?.status(), 200);
    graph(&app, &bearer, r#"mutation{revoke(key:"a")}"#).await?;
    assert_eq!(send(&full(&app)).send().await?.status(), 404);
    assert_ne!(arm(&app, &bearer).await?["token"], entry["token"]);
    app.stop().await
}

/// Sends signed events to the armed webhook of a server.
struct Sender {
    http: reqwest::Client,
    base: String,
    token: String,
}
impl Sender {
    async fn new(app: &Switchboard, bearer: &str) -> Result<Self> {
        let entry = arm(app, bearer).await?;
        Ok(Self {
            http: reqwest::Client::new(),
            base: app.url().to_string(),
            token: entry["token"].as_str().context("token")?.into(),
        })
    }
    fn event(&self, id: u32, query: &str) -> reqwest::RequestBuilder {
        let body = serde_json::json!({"event":{"id":id}}).to_string();
        self.http
            .post(format!("{}/webhooks/{}{query}", self.base, self.token))
            .header("x-confirm", signed(&body, now()))
            .header("content-type", "application/json")
            .body(body)
    }
    async fn status(&self, id: u32, query: &str) -> Result<u16> {
        Ok(self.event(id, query).send().await?.status().as_u16())
    }
    fn route(&self, name: &str) -> reqwest::RequestBuilder {
        self.http
            .get(format!("{}/api/@sample/rest/{name}", self.base))
    }
    async fn count(&self, name: &str) -> Result<u64> {
        let status: Value = self.route("status").send().await?.json().await?;
        status[name].as_u64().context("count")
    }
    async fn above(&self, name: &str, before: u64) -> Result<()> {
        use tokio::time::{Duration, sleep, timeout};
        timeout(Duration::from_secs(20), async {
            while self.count(name).await? <= before {
                sleep(Duration::from_millis(50)).await;
            }
            anyhow::Ok(())
        })
        .await
        .with_context(|| format!("{name} stays at {before}"))?
    }
}

#[tokio::test]
async fn a_failed_webhook_call_leaves_its_event_for_the_retry() -> Result<()> {
    let tmp = scratch()?;
    let (cfg, bearer) = configure(tmp.path(), "Routes")?;
    let app = start(cfg).await?;
    let sender = Sender::new(&app, &bearer).await?;
    // The process ended, so nobody answered for the event.
    assert_eq!(sender.status(1, "?fail=exit").await?, 500);
    assert_eq!(sender.status(1, "").await?, 202);
    assert_eq!(sender.status(1, "").await?, 200);
    // The handler itself failed. TypeScript keeps such an event, too.
    assert_eq!(sender.status(2, "?fail=throw").await?, 500);
    assert_eq!(sender.status(2, "").await?, 200);

    // The work goes on after the sender has hung up.
    let (held, handled) = (sender.count("held").await?, sender.count("handled").await?);
    let impatient = tokio::spawn(sender.event(3, "?fail=hold").send());
    sender.above("held", held).await?;
    impatient.abort();
    // Time for the server to notice it.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    sender.route("release").send().await?.error_for_status()?;
    sender.above("handled", handled).await?;
    assert_eq!(sender.status(3, "").await?, 200);
    app.stop().await
}

#[tokio::test]
async fn a_webhook_call_that_takes_too_long_leaves_its_event_for_the_retry() -> Result<()> {
    let tmp = scratch()?;
    let (mut cfg, bearer) = configure(tmp.path(), "Routes")?;
    cfg.extension_limits.call_seconds = Some(3);
    let app = start(cfg).await?;
    let sender = Sender::new(&app, &bearer).await?;
    assert_eq!(sender.status(1, "?fail=hold").await?, 500);
    assert_eq!(sender.status(1, "").await?, 202);
    assert_eq!(sender.status(1, "").await?, 200);
    app.stop().await
}

#[tokio::test]
async fn streaming_fetch_and_node_have_bounded_frames_cancellation_and_parallel_calls() -> Result<()>
{
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        time::{Duration, timeout},
    };
    let tmp = scratch()?;
    let (cfg, token) = configure(tmp.path(), "Routes")?;
    let app = start(cfg).await?;
    let base = format!("{}/api/@sample/rest", app.url());
    let http = reqwest::Client::new();
    let deadline = Duration::from_secs(3);
    for name in ["pipe", "pipe-node"] {
        // Pause the sender after 4 bytes. A buffering HTTP host would wait
        // forever. Both handlers must deliver these bytes before the rest.
        let mut tcp = TcpStream::connect(app.address()).await?;
        tcp.write_all(format!("POST /hub/api/@sample/rest/{name} HTTP/1.1\r\nHost: test\r\nContent-Length: 8\r\nConnection: close\r\n\r\nping").as_bytes()).await?;
        let mut wire = vec![];
        timeout(deadline, async {
            while !wire.windows(4).any(|v| v == b"ping") {
                ensure!(
                    tcp.read_buf(&mut wire).await? > 0,
                    "{name} closed early: {}",
                    String::from_utf8_lossy(&wire)
                );
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .with_context(|| {
            format!(
                "{name} buffered the first body chunk: {}",
                String::from_utf8_lossy(&wire)
            )
        })??;
        tcp.write_all(b"pong").await?;
        timeout(deadline, tcp.read_to_end(&mut wire))
            .await
            .with_context(|| {
                format!("{name} did not finish: {}", String::from_utf8_lossy(&wire))
            })??;
        assert!(wire.windows(4).any(|v| v == b"pong"));
        let data: Vec<u8> = (0usize..9 * 1024 * 1024 + 37)
            .map(|n| (n % 251) as u8)
            .collect();
        let res = http
            .post(format!("{base}/{name}"))
            .timeout(Duration::from_secs(15))
            .body(data.clone())
            .send()
            .await?
            .error_for_status()?;
        let returned = res
            .bytes()
            .await
            .with_context(|| format!("reading the large {name} response"))?;
        ensure!(
            returned.as_ref() == data,
            "{name} returned {} bytes",
            returned.len()
        );
    }
    let mut open = http
        .get(format!("{base}/events"))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        timeout(deadline, open.chunk())
            .await
            .context("first SSE event")??
            .unwrap()
            .as_ref(),
        b"ready\n"
    );
    let status = || async {
        http.get(format!("{base}/status"))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await
    };
    assert_eq!(
        timeout(deadline, status())
            .await
            .context("concurrent status")??["running"],
        1
    );
    let graphql = http
        .post(format!("{}/graphql", app.url()))
        .header("authorization", token)
        .json(&serde_json::json!({"query":"{hookList}"}))
        .send();
    let response = timeout(deadline, graphql)
        .await
        .context("concurrent GraphQL")??
        .json::<Value>()
        .await?;
    assert!(response["data"]["hookList"].is_string(), "{response}");
    drop(open);
    timeout(deadline, async {
        loop {
            let v = status().await?;
            if v["running"] == 0 && v["aborted"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("disconnect was not observed in the same package instance")??;
    app.stop().await
}
