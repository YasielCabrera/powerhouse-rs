use super::*;
use axum::{Form, Json, Router, routing::post};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ph_switchboard::{
    Builder,
    workflow::{Action, Call, Failure, Outcome, async_trait, oauth::CALLBACK},
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::mpsc;
use url::Url;

struct ReadInbox;
#[async_trait]
impl Action for ReadInbox {
    async fn execute(&self, call: Call<'_>) -> Result<Outcome, Failure> {
        let secret = call
            .credential
            .ok_or_else(|| Failure::new("auth", "missing token"))?
            .expose();
        Ok(Outcome::next(
            json!({"ok":secret=="token-after-refresh","accidentalEcho":secret}),
        ))
    }
}
fn build(cfg: Config) -> Builder {
    Builder::new(cfg).workflows(|b, _| b.action("local/mail", "1", "read", ReadInbox))
}
const SIGN_IN: &str = r#"mutation($url:String!,$back:String){workflowRuntime{startOAuth(connectionId:"mail",redirectUri:$url,returnUrl:$back){authorizationUrl redirectUri expiresAt state}}}"#;
const ATTEMPT: &str =
    r#"query($s:String!){workflowRuntime{oauthAttempt(state:$s){status connectionId error}}}"#;
const CHECK: &str = r#"mutation{workflowRuntime{checkConnection(connectionId:"mail"){ok}}}"#;

/// The button of the page that asks the person.
fn confirm(page: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    page.header("content-type", "application/x-www-form-urlencoded")
        .body("confirm=yes")
}

#[tokio::test]
async fn durable_oauth_callback_pkce_owner_refresh_and_bound_credentials() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (send, mut events) = mpsc::unbounded_channel();
    let provider=Router::new().route("/token",post(move|Form(data):Form<BTreeMap<String,String>>|{
        let send=send.clone();
        async move{
            let refresh=data["grant_type"]=="refresh_token";
            send.send(data).unwrap();
            if refresh{
                Json(json!({"access_token":"token-after-refresh","expires_in":3600,"token_type":"Bearer"}))
            }else{
                Json(json!({"access_token":"initial-secret-token","refresh_token":"do-not-share-refresh","expires_in":1,"token_type":"Bearer","scope":"mail.read"}))
            }
        }
    }));
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", tcp.local_addr()?);
    let upstream = tokio::spawn(async move { axum::serve(tcp, provider).await });
    let publisher = tmp.path().join("app.json");
    std::fs::write(
        &publisher,
        r#"{"installed":{"client_id":"desktop-publisher","client_secret":"publisher-registration-secret"}}"#,
    )?;
    let mut cfg = configuration(tmp.path())?;
    cfg.server.prefix = "/workspace".into();
    cfg.workflow_oauth = Some(serde_json::from_value(json!({
        "apps":[{"id":"provider","clients":{"desktop":publisher}}],
        "connections":[{"id":"mail","name":"Team inbox","appId":"provider","connectorId":"local/mail","workflowId":"inbox",
            "authUrl":format!("{origin}/authorize"),"tokenUrl":format!("{origin}/token"),"scopes":["mail.read"],"issuer":origin}]
    }))?);
    cfg.workflows.push(serde_json::from_value(json!({"id":"inbox","definition":{
        "trigger":{"id":"start","triggerName":"manual","pieceName":CORE,"pieceVersion":"1"},
        "steps":[{"id":"read","key":"read","pieceName":"local/mail","pieceVersion":"1","actionName":"read","connectionId":"mail","config":{}}],
        "edges":[{"id":"begin","from":"start","to":"read","port":"next"}]
    }}))?);
    let mut wrong = cfg.clone();
    let mut stolen = wrong.workflows[1].clone();
    stolen.id = "unauthorized-workflow".into();
    wrong.workflows.push(stolen);
    assert!(build(wrong).prepare().await.is_err());
    let admin = identity(&cfg, A)?;
    let other = identity(&cfg, B)?;
    let sb = build(cfg.clone()).start().await?;
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let endpoint = |s: &Switchboard, token: &str| Endpoint {
        url: format!("{}/graphql", s.url()),
        token: token.into(),
        http: http.clone(),
    };
    let a = endpoint(&sb, &admin);
    let redirect = format!("{}{}", sb.url(), CALLBACK);
    let info=a.call(r#"query($u:String!){workflowRuntime{oauthRedirectUri oauthSignIn(appId:"provider",redirectUri:$u) connections{id name status authType}}}"#,json!({"u":redirect})).await?;
    assert_eq!(info["oauthRedirectUri"], format!("/workspace{CALLBACK}"));
    assert_eq!(info["oauthSignIn"], "DESKTOP");
    assert_eq!(info["connections"][0]["authType"], "OAUTH2");
    assert_eq!(info["connections"][0]["status"], "MISSING");
    assert_eq!(
        a.call(CHECK, json!({})).await?["checkConnection"]["ok"],
        false
    );
    a.deny(
        SIGN_IN,
        json!({"url":redirect,"back":"https://attacker.invalid"}),
    )
    .await?;
    a.deny(SIGN_IN, json!({"url":format!("{}?next=unsafe",redirect)}))
        .await?;
    let launch = a.call(SIGN_IN, json!({"url":redirect})).await?;
    let start = &launch["startOAuth"];
    let state = start["state"].as_str().unwrap();
    let url = Url::parse(start["authorizationUrl"].as_str().unwrap())?;
    let query = url.query_pairs().collect::<BTreeMap<_, _>>();
    assert_eq!(query["state"], state);
    assert_eq!(query["client_id"], "desktop-publisher");
    assert_eq!(query["code_challenge_method"], "S256");
    assert_eq!(query["redirect_uri"], redirect);
    assert!(!launch.to_string().contains("publisher-registration-secret"));
    assert_eq!(
        a.call(ATTEMPT, json!({"s":state})).await?["oauthAttempt"]["status"],
        "PENDING"
    );
    assert!(
        endpoint(&sb, &other)
            .call(ATTEMPT, json!({"s":state}))
            .await?["oauthAttempt"]
            .is_null()
    );
    sb.stop().await?;
    let sb = build(cfg.clone()).start().await?;
    let a = endpoint(&sb, &admin);
    let callback = format!("{}{}", sb.url(), CALLBACK);
    let answer = [
        ("state", state),
        ("iss", origin.as_str()),
        ("code", "authorization-only"),
    ];
    let page = http.get(&callback).query(&answer).send().await?;
    assert_eq!(page.status(), 200);
    let page = page.text().await?;
    assert!(page.contains("Team inbox"), "{page}");
    assert!(page.contains(&A.to_lowercase()), "{page}");
    assert!(events.try_recv().is_err());
    let go = || confirm(http.post(&callback).query(&answer)).send();
    let (x, y) = tokio::try_join!(go(), go())?;
    let mut codes = [x.status().as_u16(), y.status().as_u16()];
    codes.sort();
    assert_eq!(codes, [200, 400]);
    assert_eq!(x.headers()["cache-control"], "no-store");
    assert_eq!(y.headers()["referrer-policy"], "no-referrer");
    let post = events.try_recv()?;
    assert_eq!(post["client_secret"], "publisher-registration-secret");
    assert_eq!(post["code"], "authorization-only");
    assert_eq!(
        URL_SAFE_NO_PAD.encode(Sha256::digest(&post["code_verifier"])),
        query["code_challenge"]
    );
    assert!(events.try_recv().is_err());
    assert_eq!(
        a.call(ATTEMPT, json!({"s":state})).await?["oauthAttempt"]["status"],
        "OK"
    );

    tokio::time::sleep(Duration::from_millis(560)).await;
    let check = || a.call(CHECK, json!({}));
    let (x, y) = tokio::try_join!(check(), check())?;
    assert_eq!(x["checkConnection"]["ok"], true);
    assert_eq!(x, y);
    assert_eq!(events.try_recv()?["refresh_token"], "do-not-share-refresh");
    assert!(events.try_recv().is_err());
    let result=a.call(r#"mutation{workflowRuntime{fire(workflowId:"inbox",payload:{}){status steps{output}}}}"#,json!({})).await?;
    assert_eq!(result["fire"]["status"], "SUCCEEDED", "{result}");
    assert_eq!(
        result["fire"]["steps"][0]["output"],
        json!({"ok":true,"accidentalEcho":"[redacted:secret]"})
    );
    let snapshot = serde_json::to_string(&sb.app.runtime.store().export().await?)?;
    for entry in [
        "initial-secret-token",
        "token-after-refresh",
        "publisher-registration-secret",
        "do-not-share-refresh",
        "authorization-only",
        state,
        &post["code_verifier"],
    ] {
        assert!(!snapshot.contains(entry), "OAuth material leaked");
    }
    let bad = a.call(SIGN_IN, json!({"url":callback})).await?;
    let bad_state = bad["startOAuth"]["state"].as_str().unwrap();
    let denied = http.post(&callback).query(&[
        ("state", bad_state),
        ("code", "abc"),
        ("iss", "https://wrong.example/"),
    ]);
    let denied = confirm(denied).send().await?;
    assert_eq!(denied.status(), 400);
    assert_eq!(
        a.call(ATTEMPT, json!({"s":bad_state})).await?["oauthAttempt"]["status"],
        "ERROR"
    );
    assert!(events.try_recv().is_err());

    // With a page to go back to, the browser goes there after the answer.
    let site = "http://127.0.0.1:4567";
    let variables = json!({"url":callback,"back":format!("{site}/editor?tab=1")});
    let asked = http
        .post(format!("{}/graphql", sb.url()))
        .bearer_auth(&admin)
        .header("origin", site)
        .json(&json!({"query":SIGN_IN,"variables":variables}));
    let asked: Value = asked.send().await?.json().await?;
    let state = asked["data"]["workflowRuntime"]["startOAuth"]["state"].as_str();
    let state = state.with_context(|| asked.to_string())?;
    let answer = [
        ("state", state),
        ("iss", origin.as_str()),
        ("code", "second"),
    ];
    let page = http.get(&callback).query(&answer).send().await?;
    assert_eq!(page.status(), 200);
    // A browser applies the rule to the redirect as well.
    let rules = page.headers()["content-security-policy"].to_str()?;
    let form = format!("form-action 'self' {site};");
    assert!(rules.contains(&form), "{rules}");
    let done = confirm(http.post(&callback).query(&answer)).send().await?;
    assert_eq!(done.status(), 303);
    let next = done.headers()["location"].to_str()?;
    assert_eq!(next, format!("{site}/editor?tab=1&ph_oauth={state}"));
    assert_eq!(events.try_recv()?["code"], "second");
    sb.stop().await?;
    let sb = build(cfg).start().await?;
    assert_eq!(
        endpoint(&sb, &admin).call(CHECK, json!({})).await?["checkConnection"]["ok"],
        true
    );
    assert!(events.try_recv().is_err());
    sb.stop().await?;
    upstream.abort();
    Ok(())
}
