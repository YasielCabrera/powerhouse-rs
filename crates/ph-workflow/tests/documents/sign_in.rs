//! The OAuth2 sign-in of connection documents, with a provider on this
//! computer.
use super::{drafts::says_why, *};
use axum::{
    Json, Router,
    extract::RawForm,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use oauth2::url::Url;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Mutex};

const PIECE: &str = "piece-signin";
type Sent = BTreeMap<String, String>;

/// What the token endpoint gets and what it answers.
#[derive(Clone, Default)]
struct Provider {
    sent: Arc<Mutex<Vec<Sent>>>,
    answers: Arc<Mutex<Vec<Value>>>,
}
impl Provider {
    async fn listen(&self) -> Result<u16> {
        let me = self.clone();
        let answer = move |headers: HeaderMap, RawForm(body): RawForm| async move {
            let pairs = oauth2::url::form_urlencoded::parse(&body);
            let mut sent: Sent = pairs.into_owned().collect();
            if let Some(basic) = headers.get("authorization") {
                sent.insert("basic".into(), basic.to_str().unwrap().into());
            }
            me.sent.lock().unwrap().push(sent);
            let answer = me.answers.lock().unwrap().pop();
            match answer {
                Some(answer) => (StatusCode::OK, Json(answer)),
                None => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({}))),
            }
        };
        let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = tcp.local_addr()?.port();
        let app = Router::new().route("/token", post(answer));
        tokio::spawn(async move { axum::serve(tcp, app).await });
        Ok(port)
    }
    fn says(&self, answer: Value) {
        self.answers.lock().unwrap().push(answer);
    }
    fn heard(&self) -> Vec<Sent> {
        std::mem::take(&mut self.sent.lock().unwrap())
    }
}
fn tokens(name: &str, seconds: u32) -> Value {
    let claims = json!({"email":"ada@example.test","email_verified":true});
    let claims = URL_SAFE_NO_PAD.encode(claims.to_string());
    json!({"access_token":name,"refresh_token":"refresh-secret","expires_in":seconds,
        "token_type":"Bearer","scope":"read","id_token":format!("e30.{claims}.x")})
}
struct Desk {
    s: Server,
    provider: Provider,
    port: u16,
    callback: ph_api::Server,
}
impl Desk {
    async fn open(w: &World) -> Result<Self> {
        let provider = Provider::default();
        let port = provider.listen().await?;
        Self::run_flows(w, vec![], provider, port).await
    }
    /// Also with workflows in the settings.
    async fn run_flows(
        w: &World,
        flows: Vec<Workflow>,
        provider: Provider,
        port: u16,
    ) -> Result<Self> {
        let s = w.serve(flows, true).await?;
        let routes = oauth::router(s.engine.clone());
        let callback = ph_api::serve_router(routes, "127.0.0.1:0".parse()?).await?;
        Ok(Self {
            s,
            provider,
            port,
            callback,
        })
    }
    fn redirect(&self) -> String {
        format!("http://{}{}", self.callback.address, oauth::CALLBACK)
    }
    /// A connection with a client of its own.
    async fn connection(&self, me: &Person) -> Result<DocumentKey> {
        let key = self.s.create(me, CONNECTION, "Mail").await?;
        let connector = json!({"connectorId":format!("{PIECE}#signin"),"authType":"OAUTH2"});
        let config = json!({"config":{"port":self.port,"client_id":"own-client"}});
        let edits = vec![
            Edit::new("SET_CONNECTION_NAME", json!({"name":"Mail"})),
            Edit::new("SET_CONNECTOR", connector),
            Edit::new("SET_CONFIG", config),
        ];
        self.s.edit(me, &key, edits).await?;
        Ok(key)
    }
    async fn client_secret(&self, me: &Person, key: &DocumentKey) -> Result<()> {
        let id = &key.document_id;
        let query = format!(
            r#"mutation{{workflowRuntime{{createSecret(documentId:"{id}",value:"client+secret"){{ref}}}}}}"#
        );
        let reference = self.s.call(me, &query).await?["createSecret"]["ref"].take();
        let secret = json!({"id":"s1","name":"client_secret","ref":reference});
        let edit = Edit::new("SET_SECRET_REF", secret);
        self.s.edit(me, key, vec![edit]).await
    }
    async fn start(&self, me: &Person, key: &DocumentKey) -> Result<(String, Sent)> {
        self.start_id(me, &key.document_id).await
    }
    async fn start_id(&self, me: &Person, id: &str) -> Result<(String, Sent)> {
        let query = format!(
            r#"mutation{{workflowRuntime{{startOAuth(connectionId:"{}",redirectUri:"{}"){{state authorizationUrl}}}}}}"#,
            id,
            self.redirect()
        );
        let start = self.s.call(me, &query).await?["startOAuth"].take();
        let url = Url::parse(start["authorizationUrl"].as_str().context("url")?)?;
        let state = start["state"].as_str().context("state")?;
        Ok((state.into(), url.query_pairs().into_owned().collect()))
    }
    /// The browser comes back from the provider.
    async fn back(&self, state: &str) -> Result<u16> {
        let (status, _) = self.page(state).await?;
        match status {
            200 => self.confirm(state).await,
            _ => Ok(status),
        }
    }
    fn returned(&self, state: &str) -> String {
        format!("{}?state={state}&code=one-time-code", self.redirect())
    }
    /// The page that asks the person.
    async fn page(&self, state: &str) -> Result<(u16, String)> {
        let page = reqwest::get(self.returned(state)).await?;
        Ok((page.status().as_u16(), page.text().await?))
    }
    /// The button of this page.
    async fn confirm(&self, state: &str) -> Result<u16> {
        Ok(self.post(state, "confirm=yes").await?.0)
    }
    async fn post(&self, state: &str, form: &'static str) -> Result<(u16, String)> {
        let page = reqwest::Client::new()
            .post(self.returned(state))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(form);
        let page = page.send().await?;
        Ok((page.status().as_u16(), page.text().await?))
    }
    async fn attempt(&self, person: &Person, state: &str) -> Result<Value> {
        let field = format!(r#"oauthAttempt(state:"{state}"){{connectionId status error}}"#);
        self.s.ask(person, &field).await
    }
    /// A run of a workflow that uses the connection.
    async fn run(&self, me: &Person, workflow: &DocumentKey) -> Result<Value> {
        Ok(self.s.fire(me, workflow).await?["steps"][0].take())
    }
    async fn workflow(&self, me: &Person, key: &DocumentKey) -> Result<DocumentKey> {
        let workflow = self.s.create(me, WORKFLOW, "Reads mail").await?;
        let mut who = step("who", PIECE, "whoami", json!({}));
        who["connectionId"] = json!(key.document_id);
        let mut edits = vec![trigger(CORE, "manual", json!({}))];
        edits.extend(add(who));
        edits.extend([publish(), status("ENABLED")]);
        self.s.edit(me, &workflow, edits).await?;
        Ok(workflow)
    }
    async fn stop(self) -> Result<()> {
        self.callback.stop().await?;
        self.s.stop().await
    }
}
fn local_only() -> SignIns {
    SignIns {
        addresses: vec!["127.0.0.1".into()],
        ..Default::default()
    }
}

#[tokio::test]
async fn a_connection_document_signs_in_and_stays_signed_in() -> Result<()> {
    let mut w = World::new().await?;
    w.sign_ins = Some(local_only());
    let d = Desk::open(&w).await?;
    let (admin, me) = (d.s.acts(&w.admin)?, &w.editor);
    let key = d.connection(me).await?;
    let missing = "Save the client secret before connecting";
    says_why(d.start(me, &key).await.map(|_| json!({})), missing)?;
    d.client_secret(me, &key).await?;
    let start = async |person| d.start(person, &key).await.map(|_| json!({}));
    says_why(start(&w.reader).await, "cannot read connection")?;
    let read = PermissionLevel::Read;
    admin.grant(&key.document_id, READER, read).await?;
    says_why(start(&w.reader).await, "Forbidden")?;

    let (state, asked) = d.start(me, &key).await?;
    for (name, value) in [
        ("client_id", "own-client"),
        ("redirect_uri", &d.redirect()),
        ("scope", "read write"),
        ("audience", "tests"),
        ("kept", "1"),
        ("access_type", "offline"),
        ("prompt", "consent"),
    ] {
        assert_eq!(asked[name], value, "{asked:?}");
    }
    assert_eq!(d.attempt(&w.reader, &state).await?["status"], "PENDING");
    // The first token ends after a second, so any use can need the next one.
    d.provider.says(tokens("access-refreshed", 3600));
    d.provider.says(tokens("access-first", 1));
    assert_eq!(d.back(&state).await?, 200);
    // A code is good for one exchange.
    assert_eq!(d.back(&state).await?, 400);
    let workflow = d.workflow(me, &key).await?;
    until("the end of the first token", async || {
        let run = d.run(me, &workflow).await?;
        assert_eq!(run["status"], "SUCCEEDED", "{run}");
        assert_eq!(run["output"]["echo"], "[redacted:secret]");
        Ok((run["output"]["refreshed"] == true).then_some(()))
    })
    .await?;
    assert_eq!(d.run(me, &workflow).await?["output"]["refreshed"], true);
    let sent = d.provider.heard();
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[0]["code"], "one-time-code");
    assert_eq!(sent[1]["refresh_token"], "refresh-secret");
    // `own-client:client+secret`
    assert_eq!(sent[0]["basic"], "Basic b3duLWNsaWVudDpjbGllbnQrc2VjcmV0");
    let attempt = d.attempt(me, &state).await?;
    assert_eq!(attempt["status"], "OK", "{attempt}");

    let document = d.s.state(&key).await?;
    assert_eq!(document["status"], "OK", "{document}");
    assert_eq!(document["accountLabel"], "ada@example.test");
    assert_eq!(document["config"]["oauth_granted_scopes"], json!(["read"]));
    assert_eq!(document["secretRefs"][1]["name"], "token");

    // Neither the documents nor the runs have a value of a token.
    let export = serde_json::to_string(&w.store.export().await?)?;
    for secret in [
        "access-first",
        "access-refreshed",
        "refresh-secret",
        "client+secret",
    ] {
        assert!(!export.contains(secret), "{secret}");
    }
    d.stop().await
}

#[tokio::test]
async fn a_provider_that_ends_the_sign_in_is_shown_on_the_connection() -> Result<()> {
    let mut w = World::new().await?;
    w.sign_ins = Some(local_only());
    let d = Desk::open(&w).await?;
    let me = &w.editor;
    let key = d.connection(me).await?;
    d.client_secret(me, &key).await?;
    let workflow = d.workflow(me, &key).await?;
    let (state, _) = d.start(me, &key).await?;
    let refusal = json!({"error":"invalid_grant","error_description":"no refresh-secret"});
    d.provider.says(refusal.clone());
    d.provider.says(tokens("access-first", 1));
    d.back(&state).await?;
    let reason = "Refreshing the OAuth2 token failed; reconnect: Token endpoint refused (invalid_grant): no [redacted:secret]";
    // The history takes "Token endpoint" for a credential, as in TypeScript.
    let in_run = reason.replace("Token endpoint", "Token [redacted:token]");
    let failed = until("the end of the token", async || {
        d.provider.says(refusal.clone());
        let run = d.run(me, &workflow).await?;
        Ok((run["status"] == "FAILED").then_some(run))
    })
    .await?;
    assert!(
        failed["error"]
            .as_str()
            .is_some_and(|e| e.contains(&in_run)),
        "{failed}"
    );
    let document = d.s.state(&key).await?;
    assert_eq!(
        (&document["status"], &document["lastError"]),
        (&json!("ERROR"), &json!(reason))
    );

    // The next sign-in repairs it.
    let (state, _) = d.start(me, &key).await?;
    d.provider.says(tokens("access-refreshed", 3600));
    assert_eq!(d.back(&state).await?, 200);
    assert_eq!(d.s.state(&key).await?["status"], "OK");
    assert_eq!(d.run(me, &workflow).await?["output"]["refreshed"], true);

    // The piece refuses the next one.
    let (state, _) = d.start(me, &key).await?;
    d.provider.says(tokens("wrong", 3600));
    assert_eq!(d.back(&state).await?, 400);
    let attempt = d.attempt(me, &state).await?;
    assert_eq!(attempt["error"], "bad token [redacted:secret]", "{attempt}");
    d.stop().await
}

/// Neither a run nor a test, a check or the choices of a field.
#[tokio::test]
async fn nothing_shows_a_token_and_the_next_step_gets_it() -> Result<()> {
    let mut w = World::new().await?;
    w.sign_ins = Some(local_only());
    let d = Desk::open(&w).await?;
    let (s, me) = (&d.s, &w.editor);
    let key = d.connection(me).await?;
    d.client_secret(me, &key).await?;
    let (state, _) = d.start(me, &key).await?;
    d.provider.says(tokens("access-refreshed", 3600));
    assert_eq!(d.back(&state).await?, 200);

    let workflow = s.create(me, WORKFLOW, "Reads mail").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    let token = json!({"token":"{{steps.who.output.echo}}"});
    let mut before = None;
    for (id, config) in [
        ("who", json!({})),
        ("compare", token),
        ("refuse", json!({})),
    ] {
        let action = if id == "who" { "whoami" } else { id };
        let mut step = step(id, PIECE, action, config);
        step["connectionId"] = json!(key.document_id);
        edits.push(Edit::new("ADD_STEP", step));
        let from = before.replace(id).unwrap_or("start");
        let edge = json!({"id":format!("to-{id}"),"from":from,"to":id,"port":"next"});
        edits.push(Edit::new("ADD_EDGE", edge));
    }
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &workflow, edits).await?;
    let hidden = "[redacted:secret]";
    let run = s.fire(me, &workflow).await?;
    assert_eq!(run["steps"][0]["output"]["echo"], hidden, "{run}");
    let compared = json!({"same":true,"given":hidden});
    assert_eq!(run["steps"][1]["output"], compared, "{run}");
    assert_eq!(run["steps"][2]["error"], "refused [redacted:secret]");

    let who = s.test_step(me, &workflow, "who").await?;
    assert_eq!(who["output"]["echo"], hidden, "{who}");
    assert_eq!(who["output"]["refreshed"], true);
    let compared = s.test_step(me, &workflow, "compare").await?;
    let reason = "\"compare\" reads a value redacted from the last test of who at \"output.echo\"";
    assert_eq!(compared["error"], reason, "{compared}");
    let refused = s.test_step(me, &workflow, "refuse").await?;
    assert_eq!(refused["error"], "refused [redacted:secret]", "{refused}");
    let connection = format!(r#",connectionId:"{}""#, key.document_id);
    let choices = s.options(me, [PIECE, "compare", "token"], &connection);
    let choices = choices.await?;
    assert_eq!(choices["options"][0]["value"], hidden, "{choices}");

    let config = json!({"port":d.port,"client_id":"own-client","closed":true});
    let edit = Edit::new("SET_CONFIG", json!({"config":config}));
    s.edit(me, &key, vec![edit]).await?;
    let checked = s.check(me, &key).await?;
    assert_eq!(checked["detail"], "bad token [redacted:secret]");
    assert_eq!(s.state(&key).await?["lastError"], checked["detail"]);
    let stored = serde_json::to_string(&w.store.export().await?)?;
    for secret in ["access-refreshed", "refresh-secret", "client+secret"] {
        assert!(!stored.contains(secret), "{secret}");
    }
    d.stop().await
}

#[tokio::test]
async fn a_sign_in_reaches_only_the_addresses_of_the_server() -> Result<()> {
    let mut w = World::new().await?;
    w.sign_ins = Some(SignIns::default());
    let d = Desk::open(&w).await?;
    let me = &w.editor;
    let key = d.connection(me).await?;
    d.client_secret(me, &key).await?;
    let (state, _) = d.start(me, &key).await?;
    assert_eq!(d.back(&state).await?, 400);
    let attempt = d.attempt(me, &state).await?;
    let reason = "Token URL host \"127.0.0.1\" is not reachable from here";
    assert_eq!(attempt["error"], reason, "{attempt}");
    assert!(d.provider.heard().is_empty());

    let (state, _) = d.start(me, &key).await?;
    let declined = format!("{}?state={state}&error=access_denied", d.redirect());
    assert_eq!(reqwest::get(declined).await?.status().as_u16(), 400);
    let attempt = d.attempt(me, &state).await?;
    let reason = "The provider refused the sign-in: access_denied";
    assert_eq!(attempt["error"], reason, "{attempt}");

    // Another client, so the code is for somebody else.
    let (state, _) = d.start(me, &key).await?;
    let other = json!({"name":"client_id","value":"other"});
    let edit = Edit::new("SET_CONFIG_VALUE", other);
    d.s.edit(me, &key, vec![edit]).await?;
    assert_eq!(d.back(&state).await?, 400);
    let attempt = d.attempt(me, &state).await?;
    let reason = "The connection changed during sign-in; try again";
    assert_eq!(attempt["error"], reason, "{attempt}");
    d.stop().await
}

#[tokio::test]
async fn a_relay_brings_the_browser_back() -> Result<()> {
    let mut w = World::new().await?;
    let relay = json!({"clientId":"relay-client","redirectUri":"https://relay.example.test/back",
        "tokenUrl":"https://relay.example.test/token"});
    let apps = json!({"apps":[{"id":"team","relay":relay}],"connections":[]});
    w.sign_ins = Some(SignIns {
        settings: serde_json::from_value(apps)?,
        public: Some("https://flows.example.test".into()),
        ..Default::default()
    });
    let d = Desk::open(&w).await?;
    let key = d.connection(&w.editor).await?;
    let app = json!({"name":"oauth_app","value":"team"});
    let edit = Edit::new("SET_CONFIG_VALUE", app);
    d.s.edit(&w.editor, &key, vec![edit]).await?;
    let (state, asked) = d.start(&w.editor, &key).await?;
    assert_eq!(asked["client_id"], "relay-client");
    assert_eq!(asked["redirect_uri"], "https://relay.example.test/back");
    assert!(asked.contains_key("code_challenge"));
    let (_, back) = state.split_once('.').context("no address")?;
    let back = String::from_utf8(URL_SAFE_NO_PAD.decode(back)?)?;
    assert_eq!(
        back,
        format!("https://flows.example.test{}", oauth::CALLBACK)
    );

    // An address without HTTPS does not keep a server from its start.
    let plain = Some("http://flows.internal");
    let (store, vault) = (w.store.clone(), w.vault.clone());
    oauth::Manager::open(Default::default(), store, vault, plain, "").await?;
    d.stop().await
}

#[tokio::test]
async fn an_app_of_the_server_keeps_its_secret() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let file = folder.path().join("client.json");
    let client = json!({"installed":{"client_id":"app-client","client_secret":"app-secret"}});
    std::fs::write(&file, client.to_string())?;
    let mut w = World::new().await?;
    let provider = Provider::default();
    let port = provider.listen().await?;
    let apps = json!({"apps":[{"id":"team","clients":{"desktop":file},
        "tokenHosts":[format!("127.0.0.1:{port}")]}],"connections":[]});
    w.sign_ins = Some(SignIns {
        settings: serde_json::from_value(apps)?,
        ..local_only()
    });
    let mut d = Desk::open(&w).await?;
    (d.provider, d.port) = (provider, port);
    let (admin, me) = (d.s.acts(&w.admin)?, &w.editor);
    let key = d.connection(me).await?;
    let app = |name: &str| {
        let value = json!({"name":"oauth_app","value":name});
        vec![Edit::new("SET_CONFIG_VALUE", value)]
    };
    d.s.edit(me, &key, app("unknown")).await?;
    let missing = "The app \"unknown\" has no desktop client on this host";
    says_why(d.start(me, &key).await.map(|_| json!({})), missing)?;
    d.s.edit(me, &key, app("team")).await?;
    let (state, asked) = d.start(me, &key).await?;
    assert_eq!(asked["client_id"], "app-client");
    assert_eq!(asked["code_challenge_method"], "S256");
    d.provider.says(tokens("access-first", 3600));
    assert_eq!(d.back(&state).await?, 200);
    let sent = d.provider.heard();
    // `app-client:app-secret`
    assert_eq!(sent[0]["basic"], "Basic YXBwLWNsaWVudDphcHAtc2VjcmV0");
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(&sent[0]["code_verifier"]));
    assert_eq!(challenge, asked["code_challenge"]);

    // The piece takes a part of the address from the connection. Nobody can
    // use it to get the secret of the app.
    let other = Provider::default();
    let elsewhere = other.listen().await?;
    let config = |port: u16| json!({"config":{"port":port,"oauth_app":"team"}});
    let moved = vec![Edit::new("SET_CONFIG", config(elsewhere))];
    d.s.edit(me, &key, moved).await?;
    let reason = format!("The app \"team\" may not send its secret to 127.0.0.1:{elsewhere}");
    says_why(d.start(me, &key).await.map(|_| json!({})), &reason)?;
    assert!(other.heard().is_empty());
    let back = vec![Edit::new("SET_CONFIG", config(d.port))];
    d.s.edit(me, &key, back).await?;

    // Whoever can change the token cannot send this secret somewhere else.
    let document = d.s.state(&key).await?;
    let reference = document["secretRefs"][0]["ref"].as_str().context("ref")?;
    let forged = json!({"access_token":"access-forged","refresh_token":"x","expires_in":1,
        "claimed_at":1,"client_id":"app-client","token_url":format!("http://127.0.0.1:{}/token",d.port)});
    let forged = serde_json::to_string(&forged.to_string())?;
    let rotate = format!(
        r#"mutation{{workflowRuntime{{rotateSecret(ref:"{reference}",value:{forged}){{version}}}}}}"#
    );
    d.s.call(me, &rotate).await?;
    let workflow = d.workflow(me, &key).await?;
    assert_eq!(d.run(me, &workflow).await?["status"], "SUCCEEDED");
    assert!(d.provider.heard().is_empty());

    // Somebody who lost the access cannot finish the sign-in.
    let (state, _) = d.start(&w.admin, &key).await?;
    let write = PermissionLevel::Write;
    admin.grant(&key.document_id, READER, write).await?;
    let (theirs, _) = d.start(&w.reader, &key).await?;
    admin.revoke(&key.document_id, READER).await?;
    assert_eq!(d.back(&theirs).await?, 400);
    assert!(d.provider.heard().is_empty());
    d.provider.says(tokens("access-refreshed", 3600));
    assert_eq!(d.back(&state).await?, 200);
    // The secret of the first person stays, and the document names a new one.
    let now = d.s.state(&key).await?["secretRefs"][0]["ref"].take();
    assert_ne!(now, reference);
    assert_eq!(w.vault.stat(reference).await?.version, 2);
    d.stop().await
}

/// A connection of the settings for the workflows `shop` and what they share.
fn shop(port: u16, client: &std::path::Path, connection: Value) -> Result<SignIns> {
    let mut shop = json!({"id":"shop","name":"Shop","appId":"team","workflowId":"orders",
        "connectorId":PIECE,"config":{"port":port,"shop":"acme"},"scopes":["read"],
        "authUrl":"http://127.0.0.1:{port}/authorize?shop={shop}",
        "tokenUrl":"http://127.0.0.1:{port}/token"});
    for (name, value) in connection.as_object().context("connection")? {
        shop[name] = value.clone();
    }
    let client_file = json!({"installed":{"client_id":"app-client","client_secret":"app+secret"}});
    std::fs::write(client, client_file.to_string())?;
    let apps = json!({"apps":[{"id":"team","clients":{"desktop":client}}],"connections":[shop]});
    Ok(SignIns {
        settings: serde_json::from_value(apps)?,
        ..local_only()
    })
}
/// A workflow of the settings that uses the connection `shop`.
fn orders(id: &str) -> Result<Workflow> {
    let mut who = step("who", PIECE, "whoami", json!({}));
    who["connectionId"] = json!("shop");
    Ok(serde_json::from_value(json!({"id":id,"definition":{
        "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"},
        "steps":[who],"edges":[{"id":"go","from":"start","to":"who","port":"next"}]}}))?)
}
fn named(id: &str) -> DocumentKey {
    DocumentKey::main(id)
}
/// The token of a shop, in the form of a provider that has more to say.
fn shop_tokens(name: &str, refresh: &str, seconds: u32) -> Value {
    json!({"access_token":name,"refresh_token":refresh,"expires_in":seconds,"token_type":"user",
        "scope":"read","team":{"id":"T42"}})
}

/// One bad app does not take the server and the other apps down.
#[tokio::test]
async fn an_app_without_a_usable_client_only_fails_its_own_sign_in() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let file = |name: &str| folder.path().join(name);
    let client = json!({"installed":{"client_id":"app-client","client_secret":"app-secret"}});
    std::fs::write(file("good.json"), client.to_string())?;
    std::fs::write(file("broken.json"), r#"{"client_secret":"broken-secret""#)?;
    let mut w = World::new().await?;
    let provider = Provider::default();
    let port = provider.listen().await?;
    let app = |id: &str, name: &str| {
        json!({"id":id,"clients":{"desktop":file(name)},
            "tokenHosts":[format!("127.0.0.1:{port}")]})
    };
    let relay = json!({"clientId":"relay-client","redirectUri":"http://relay.example.test/back",
        "tokenUrl":"https://relay.example.test/token"});
    let apps = [
        app("team", "good.json"),
        app("gone", "gone.json"),
        app("broken", "broken.json"),
        json!({"id":"relayed","relay":relay}),
    ];
    w.sign_ins = Some(SignIns {
        settings: serde_json::from_value(json!({"apps":apps,"connections":[]}))?,
        ..local_only()
    });
    let log = support::Log::of(tracing::Level::WARN);
    let guard = tracing::subscriber::set_default(log.clone());
    let mut d = Desk::open(&w).await?;
    drop(guard);
    let text = log.text();
    for name in [
        "gone",
        "gone.json",
        "broken",
        "broken.json",
        "relayed",
        "redirectUri",
    ] {
        assert!(text.contains(name), "{name}: {text}");
    }
    for name in ["good.json", "app-secret", "broken-secret", "relay.example"] {
        assert!(!text.contains(name), "{name}: {text}");
    }

    (d.provider, d.port) = (provider, port);
    let me = &w.editor;
    let key = d.connection(me).await?;
    for (name, reason) in [
        ("gone", "its client file is not usable: it does not exist"),
        (
            "broken",
            "its client file is not usable: it is not valid JSON",
        ),
        ("relayed", "has no desktop client on this host"),
    ] {
        let value = json!({"name":"oauth_app","value":name});
        d.s.edit(me, &key, vec![Edit::new("SET_CONFIG_VALUE", value)])
            .await?;
        let started = d.start(me, &key).await.map(|_| json!({}));
        let error = started.as_ref().err().context("started")?.to_string();
        let folder = folder.path().to_str().context("path")?;
        assert!(!error.contains(folder), "{error}");
        says_why(started, reason)?;
    }
    let value = json!({"name":"oauth_app","value":"team"});
    d.s.edit(me, &key, vec![Edit::new("SET_CONFIG_VALUE", value)])
        .await?;
    let (state, asked) = d.start(me, &key).await?;
    assert_eq!(asked["client_id"], "app-client");
    d.provider.says(tokens("access-first", 3600));
    assert_eq!(d.back(&state).await?, 200);
    d.stop().await
}

/// A client that is not usable for a while ends no sign-in.
#[tokio::test]
async fn a_sign_in_outlives_a_start_without_its_client() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let provider = Provider::default();
    let port = provider.listen().await?;
    let client = folder.path().join("client.json");
    let mut w = World::new().await?;
    w.sign_ins = Some(shop(port, &client, json!({}))?);
    let start =
        async |w: &World| Desk::run_flows(w, vec![orders("orders")?], provider.clone(), port).await;
    let status = async |d: &Desk| {
        let mut list = d.s.ask(&w.admin, "connections{id status}").await?;
        let list = list.as_array_mut().context("connections")?;
        let found = list.iter_mut().find(|c| c["id"] == "shop");
        anyhow::Ok(found.context("shop")?["status"].take())
    };
    let d = start(&w).await?;
    let (state, _) = d.start_id(&w.admin, "shop").await?;
    provider.says(shop_tokens("access-first", "for-later", 3600));
    assert_eq!(d.back(&state).await?, 200);
    assert_eq!(status(&d).await?, "ACTIVE");
    d.stop().await?;
    provider.heard();

    let usable = std::fs::read(&client)?;
    std::fs::write(&client, "{")?;
    let d = start(&w).await?;
    let run = d.run(&w.admin, &named("orders")).await?;
    assert_eq!(run["status"], "FAILED", "{run}");
    assert_eq!(run["error"], "connection unavailable", "{run}");
    let again = d.start_id(&w.admin, "shop").await.map(|_| json!({}));
    says_why(again, "it is not valid JSON")?;
    // Not `ERROR`, which asks for a new sign-in.
    assert_eq!(status(&d).await?, "MISSING");
    d.stop().await?;

    std::fs::write(&client, usable)?;
    let d = start(&w).await?;
    assert_eq!(status(&d).await?, "ACTIVE");
    let run = d.run(&w.admin, &named("orders")).await?;
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    // Nobody signed in again.
    assert!(provider.heard().is_empty());
    d.stop().await
}

/// The connections of the settings and those in documents do the same.
#[tokio::test]
async fn a_failed_refresh_matters_when_the_token_ends() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let provider = Provider::default();
    let port = provider.listen().await?;
    let clock = Arc::new(clock::Clock::default());
    let mut w = World::on(clock.clone()).await?;
    let client = folder.path().join("client.json");
    w.sign_ins = Some(shop(port, &client, json!({}))?);
    let d = Desk::run_flows(&w, vec![orders("orders")?], provider, port).await?;
    let (admin, me) = (&w.admin, &w.editor);
    let document = d.connection(me).await?;
    d.client_secret(me, &document).await?;
    let acme = json!({"name":"shop","value":"acme"});
    let edit = Edit::new("SET_CONFIG_VALUE", acme);
    d.s.edit(me, &document, vec![edit]).await?;
    let mine = d.workflow(me, &document).await?;
    let both = [(admin, named("orders")), (me, mine)];

    let (theirs, _) = d.start(me, &document).await?;
    let (state, asked) = d.start_id(admin, "shop").await?;
    assert_eq!(asked["shop"], "acme", "{asked:?}");
    d.provider
        .says(shop_tokens("access-first", "for-document", 3600));
    assert_eq!(d.back(&theirs).await?, 200);
    d.provider
        .says(shop_tokens("access-first", "for-settings", 3600));
    assert_eq!(d.back(&state).await?, 200);
    let exchange = d.provider.heard().pop().context("no exchange")?;
    assert_eq!(exchange["client_id"], "app-client");
    assert_eq!(exchange["client_secret"], "app+secret");

    let works = async || {
        for (person, workflow) in &both {
            let run = d.run(person, workflow).await?;
            assert_eq!(run["status"], "SUCCEEDED", "{run}");
            assert_eq!(run["output"]["shop"], "acme");
            assert_eq!(run["output"]["team"], "T42");
            assert_eq!(run["output"]["echo"], "[redacted:secret]");
            let documents = workflow.document_id != "orders";
            assert_eq!(run["output"]["refresh"], documents);
        }
        Ok::<_, anyhow::Error>(())
    };
    let connections = async || {
        let list = d.s.ask(admin, "connections{id status}").await?;
        let list = list.as_array().context("connections")?.iter();
        let states = list.map(|c| (c["id"].to_string(), c["status"].clone()));
        let states: BTreeMap<_, _> = states.collect();
        let of = |id: &str| states[&json!(id).to_string()].clone();
        Ok::<_, anyhow::Error>([of("shop"), of(&document.document_id)])
    };
    works().await?;
    assert!(d.provider.heard().is_empty());
    // The server asks 15 minutes before the end, and the provider answers 500.
    clock.pass(3100);
    works().await?;
    let sent = d.provider.heard();
    let asked: std::collections::BTreeSet<_> =
        sent.iter().map(|sent| &*sent["refresh_token"]).collect();
    assert_eq!(asked, ["for-document", "for-settings"].into());
    assert_eq!(connections().await?, ["ACTIVE", "OK"]);

    // The provider ends both. The tokens are still good, and everybody can see
    // that they are the last ones.
    let refusal = json!({"error":"invalid_grant"});
    // It does not get in the way of an administrator who is signing in again.
    let (state, _) = d.start_id(admin, "shop").await?;
    d.provider
        .answers
        .lock()
        .unwrap()
        .extend([refusal.clone(), refusal]);
    works().await?;
    assert_eq!(connections().await?, ["ERROR", "ERROR"]);
    clock.pass(550);
    for (person, workflow) in &both {
        let run = d.run(person, workflow).await?;
        assert_eq!(run["status"], "FAILED", "{run}");
    }
    assert_eq!(connections().await?, ["ERROR", "ERROR"]);

    d.provider.answers.lock().unwrap().clear();
    d.provider
        .says(shop_tokens("access-next", "for-settings", 3600));
    assert_eq!(d.back(&state).await?, 200);
    assert_eq!(connections().await?[0], "ACTIVE");
    let export = serde_json::to_string(&w.store.export().await?)?;
    for secret in ["access-first", "access-next", "for-settings", "app+secret"] {
        assert!(!export.contains(secret), "{secret}");
    }
    d.stop().await
}

/// A trigger reads the same as a step, and a piece with an API key the token.
#[tokio::test]
async fn each_piece_gets_a_sign_in_in_its_form() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let provider = Provider::default();
    let port = provider.listen().await?;
    let client = folder.path().join("client.json");
    let keyed = json!({"id":"key","workflowId":"keyed","connectorId":"piece-api-key"});
    let mut sign_ins = shop(port, &client, json!({}))?;
    let keyed = shop(port, &client, keyed)?.settings.connections;
    sign_ins.settings.connections.extend(keyed);
    let mut w = World::new().await?;
    w.sign_ins = Some(sign_ins);
    let polls = json!({"id":"orders","definition":{"trigger":{"id":"start","pieceName":PIECE,
        "pieceVersion":"1.0.0","triggerName":"orders","config":{"pollEverySeconds":1},
        "connectionId":"shop"},"steps":[],"edges":[]}});
    let mut knows = step(
        "knows",
        "piece-api-key",
        "knows",
        json!({"guess":"access-key"}),
    );
    knows["connectionId"] = json!("key");
    let keyed = flow("keyed", Value::Null, vec![knows])?;
    let flows = vec![serde_json::from_value(polls)?, keyed];
    let d = Desk::run_flows(&w, flows, provider, port).await?;
    for (id, token) in [("shop", "access-shop"), ("key", "access-key")] {
        let (state, _) = d.start_id(&w.admin, id).await?;
        d.provider.says(shop_tokens(token, "for-later", 3600));
        assert_eq!(d.back(&state).await?, 200);
    }
    let run = d.run(&w.admin, &named("keyed")).await?;
    assert_eq!(run["output"], json!({"right":true}), "{run}");
    let found = until("a poll", async || {
        let mut runs = d.s.engine.list(None, 20).await?.into_iter();
        Ok(runs.find(|run| run.workflow_id == "orders"))
    })
    .await?;
    let found = d.s.engine.get(&found.id).await?.trigger;
    assert_eq!(found, json!({"shop":"acme","team":"T42"}));
    d.stop().await
}

#[tokio::test]
async fn the_workflows_of_a_list_share_one_sign_in() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let provider = Provider::default();
    let port = provider.listen().await?;
    let client = folder.path().join("client.json");
    let mut w = World::new().await?;
    // The first settings have one workflow, as before there was a list.
    w.sign_ins = Some(shop(port, &client, json!({}))?);
    let d = Desk::run_flows(&w, vec![orders("orders")?], provider.clone(), port).await?;
    let (state, _) = d.start_id(&w.admin, "shop").await?;
    d.provider
        .says(shop_tokens("access-first", "refresh-first", 2));
    assert_eq!(d.back(&state).await?, 200);
    d.stop().await?;

    let both = json!({"sharedWorkflowIds":["returns"]});
    w.sign_ins = Some(shop(port, &client, both)?);
    // Nobody can use the connection without being on the list.
    let flows = ["orders", "returns", "other"].map(orders);
    let flows = flows.into_iter().collect::<Result<Vec<_>>>()?;
    let refused = w.serve(flows.clone(), true).await.err().context("other")?;
    let reason = "the workflow \"other\" may not use the OAuth connection \"shop\"";
    assert!(refused.to_string().starts_with(reason), "{refused}");
    let missing = w.serve(flows[..1].to_vec(), true).await.err();
    let missing = missing.context("returns")?.to_string();
    assert!(missing.contains("\"returns\""), "{missing}");

    // The sign-in from before goes on, and one refresh is for both.
    let d = Desk::run_flows(&w, flows[..2].to_vec(), provider, port).await?;
    d.provider.heard();
    d.provider
        .says(shop_tokens("access-refreshed", "refresh-next", 3600));
    for id in ["orders", "returns"] {
        until("the next token", async || {
            let run = d.run(&w.admin, &named(id)).await?;
            assert_eq!(run["status"], "SUCCEEDED", "{run}");
            Ok((run["output"]["refreshed"] == true).then_some(()))
        })
        .await?;
    }
    assert_eq!(d.provider.heard().len(), 1);
    d.stop().await
}

/// The browser that comes back is not signed in to the server, so its person
/// sees whose connection it is before the server uses the code.
#[tokio::test]
async fn a_person_confirms_a_sign_in() -> Result<()> {
    let clock = Arc::new(clock::Clock::default());
    let mut w = World::on(clock.clone()).await?;
    w.sign_ins = Some(local_only());
    let d = Desk::open(&w).await?;
    let me = &w.editor;
    let key = d.connection(me).await?;
    let name = json!({"name":"<b>Mail</b> & \"more\""});
    let named = vec![Edit::new("SET_CONNECTION_NAME", name)];
    d.s.edit(me, &key, named).await?;
    d.client_secret(me, &key).await?;
    let (state, _) = d.start(me, &key).await?;
    for _ in 0..2 {
        let (status, page) = d.page(&state).await?;
        assert_eq!(status, 200);
        let name = "&lt;b&gt;Mail&lt;/b&gt; &amp; &quot;more&quot;";
        let shown =
            page.contains(name) && page.contains(&me.claims().address) && !page.contains("<b>");
        assert!(shown, "{page}");
        assert!(!page.contains(&state) && !page.contains("one-time-code"));
    }
    // A provider can make the browser repeat the form of its own page here.
    for form in ["", "password=x", "confirm=no"] {
        let (status, page) = d.post(&state, form).await?;
        assert_eq!(status, 200);
        assert!(page.contains("Finish the sign-in?"), "{page}");
    }
    assert!(d.provider.heard().is_empty());
    assert_eq!(d.attempt(me, &state).await?["status"], "PENDING");
    let refs = async || Ok::<_, anyhow::Error>(d.s.state(&key).await?["secretRefs"].clone());
    assert_eq!(refs().await?.as_array().map(Vec::len), Some(1));

    d.provider.says(tokens("access-refreshed", 3600));
    assert_eq!(d.confirm(&state).await?, 200);
    assert_eq!(d.provider.heard().len(), 1);
    assert_eq!(d.attempt(me, &state).await?["status"], "OK");
    assert_eq!(refs().await?.as_array().map(Vec::len), Some(2));
    assert_eq!(d.confirm(&state).await?, 400);
    assert_eq!(d.page(&state).await?.0, 400);

    // Nobody can finish it after ten minutes.
    let (state, _) = d.start(me, &key).await?;
    assert_eq!(d.page(&state).await?.0, 200);
    clock.pass(600);
    assert_eq!(d.page(&state).await?.0, 400);
    assert_eq!(d.confirm(&state).await?, 400);
    assert_eq!(d.attempt(me, &state).await?["error"], "Sign-in expired");
    assert!(d.provider.heard().is_empty());
    d.stop().await
}
