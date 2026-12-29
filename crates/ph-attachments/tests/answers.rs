//! Who can store a file, how long a link works, and what a refusal says.
use crate::store::Form;
use anyhow::{Context, Result};
use ph_api::{Host, PackageService, serve_router};
use ph_attachments::*;
use ph_examples::files;
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{Action, Client, Reactor, Registry, Subject};
use reqwest::{Method, RequestBuilder, Response};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

const NOBODY: &str = "Authentication required";
const NO_TOKEN: &str = "Authentication failed";
const BODY: &str = "Body must be { mimeType: string (type/subtype), fileName: string (no control characters, max 255 chars), extension?: string|null, clientHash?: string (64 hex chars), sizeBytes?: number (required with clientHash) }";
const DOCUMENT_ID: &str = "documentId is required exactly once as a non-empty query parameter";
const EXPIRES_IN: &str = "expiresIn must be a single positive integer number of seconds";

pub struct Site {
    _server: ph_api::Server,
    url: String,
    client: Client,
    pub service: Service,
    routes: Routes,
    token: String,
}
impl Site {
    async fn open(policy: AuthorizationPolicy) -> Result<Self> {
        Self::with(policy, |_| {}).await
    }
    pub async fn with(policy: AuthorizationPolicy, set: impl FnOnce(&mut Routes)) -> Result<Self> {
        let mut models = Registry::new();
        models.register(files::model()?)?;
        let reactor = Reactor::memory(models)?;
        let service = Form::Contents.open(reactor.clone());
        let authorization = Authorization::new(policy, [], false);
        let host = Host::new(reactor.clone(), authorization, Credentials::default());
        let key = AppKey::generate();
        let claims = Claims {
            address: "0x0000000000000000000000000000000000000001".into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        };
        host.credentials.grant(&claims, None)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let token = key.bearer(&claims.address, "eip155", 1, now, 60, None)?;
        let mut routes = Routes::new(host, service.clone())
            .signed(DownloadSigner::ephemeral(), Some("https://files.example"))?;
        set(&mut routes);
        let _server = serve_router(router(routes.clone()), "127.0.0.1:0".parse()?).await?;
        Ok(Self {
            url: format!("http://{}/attachments", _server.address),
            _server,
            client: Client::new(reactor),
            service: routes.service.clone(),
            routes,
            token,
        })
    }
    pub fn routes(&self) -> &Routes {
        &self.routes
    }
    pub fn ask(&self, method: Method, path: &str) -> RequestBuilder {
        reqwest::Client::new().request(method, format!("{}{path}", self.url))
    }
    pub fn reserve(&self) -> RequestBuilder {
        let options = json!({"fileName":"note.txt","mimeType":"text/plain"});
        self.ask(Method::POST, "/reservations").json(&options)
    }
    /// A document that uses a file, without a token.
    pub async fn store(&self, contents: &'static str) -> Result<(String, String)> {
        let reserved: Value = answer(self.reserve().send().await?, 201).await?;
        let id = reserved["reservationId"].as_str().context("id")?;
        let upload = self.ask(Method::PUT, &format!("/reservations/{id}"));
        let stored = answer(upload.body(contents).send().await?, 200).await?;
        let hash = stored["hash"].as_str().context("hash")?.to_owned();
        let document = self.client.create_named(files::ID, "Notes").await?;
        let input = json!({"name":"Note","attachment":reference(&hash)?});
        let add = Action::new("ADD_FILE", input);
        self.client.apply(&document.key(), add).await?;
        Ok((hash, document.header.id))
    }
}
pub async fn answer(response: Response, status: u16) -> Result<Value> {
    let found = response.status();
    let text = response.text().await?;
    assert_eq!(found, status, "{text}");
    Ok(serde_json::from_str(&text)?)
}

#[tokio::test]
async fn everybody_can_store_a_file_on_an_open_server() -> Result<()> {
    let site = Site::open(AuthorizationPolicy::Open).await?;
    let (hash, document) = site.store("note").await?;
    let file = site.ask(Method::GET, &format!("/{hash}?documentId={document}"));
    let file = file.send().await?.error_for_status()?;
    assert_eq!(file.text().await?, "note");

    // An account and the callers without one do not see each other's uploads.
    let reserved = answer(site.reserve().send().await?, 201).await?;
    let id = reserved["reservationId"].as_str().context("id")?;
    let path = format!("/reservations/{id}");
    let other = site
        .ask(Method::GET, &path)
        .header("authorization", &site.token);
    answer(other.send().await?, 404).await?;
    answer(site.ask(Method::GET, &path).send().await?, 200).await?;
    let cancelled = site.ask(Method::DELETE, &path).send().await?;
    assert_eq!(cancelled.status(), 204);
    Ok(())
}

#[tokio::test]
async fn callers_without_an_account_share_their_limits() -> Result<()> {
    let site = Site::with(AuthorizationPolicy::Open, |routes| {
        assert_eq!(routes.service.max_anonymous_bytes, ANONYMOUS_BYTES);
        routes.service.max_open_reservations = 1;
        routes.service.max_anonymous_bytes = 4;
    })
    .await?;
    // A finished upload ends its reservation, but its bytes stay.
    let (stored, _) = site.store("note").await?;
    let full = answer(site.reserve().send().await?, 507).await?;
    assert_eq!(
        (&full["limit"], &full["of"]),
        (&json!(4), &json!("anonymous"))
    );
    let text = full["error"].as_str().context("error")?;
    assert!(text.contains("attachments.maxAnonymousBytes"), "{text}");
    // Another process that shares the store counts the same.
    let mut other = Form::Contents.open(site.client.reactor().clone());
    other.max_anonymous_bytes = 4;
    let options = Options::new("note.txt", "text/plain");
    let refused = other.reserve(&Subject::default(), options).await;
    assert!(matches!(
        refused.unwrap_err().downcast_ref(),
        Some(Error::StorageFull {
            of: Room::Anonymous,
            limit: 4
        })
    ));
    // A removed file makes room.
    site.service.evict(&stored).await?;
    answer(site.reserve().send().await?, 201).await?;
    // An account has limits of its own.
    let account = || site.reserve().header("authorization", &site.token);
    answer(account().send().await?, 201).await?;
    answer(account().send().await?, 429).await?;

    // 0 turns the limit off. The one for an account counts only for accounts.
    let site = Site::with(AuthorizationPolicy::Open, |routes| {
        routes.service.max_open_reservations = 1;
        routes.service.max_account_bytes = 1;
        routes.service.max_anonymous_bytes = 0;
    })
    .await?;
    site.store("note").await?;
    answer(site.reserve().send().await?, 201).await?;
    answer(site.reserve().send().await?, 429).await?;
    Ok(())
}

#[tokio::test]
async fn other_servers_need_an_account() -> Result<()> {
    let required = |routes: &mut Routes| routes.host.require_authenticated = true;
    let sites = [
        Site::open(AuthorizationPolicy::AdminOnly).await?,
        Site::open(AuthorizationPolicy::DocumentPermissions).await?,
        Site::with(AuthorizationPolicy::Open, required).await?,
    ];
    for site in sites {
        let path = "/reservations/one";
        for request in [
            site.reserve(),
            site.ask(Method::PUT, path).body("note"),
            site.ask(Method::GET, path),
            site.ask(Method::DELETE, path),
        ] {
            let refused = answer(request.send().await?, 401).await?;
            assert_eq!(refused["error"], NOBODY);
            assert_eq!(refused["code"], "UNAUTHENTICATED");
        }
    }
    Ok(())
}

#[tokio::test]
async fn package_code_follows_the_rules_of_its_caller() -> Result<()> {
    let required = |routes: &mut Routes| routes.host.require_authenticated = true;
    for (site, open) in [
        (Site::open(AuthorizationPolicy::Open).await?, true),
        (Site::open(AuthorizationPolicy::AdminOnly).await?, false),
        (
            Site::open(AuthorizationPolicy::DocumentPermissions).await?,
            false,
        ),
        (
            Site::with(AuthorizationPolicy::Open, required).await?,
            false,
        ),
    ] {
        let host = &site.routes.host;
        let nobody = host.request(host.authenticate(None)?);
        let files = PackageAttachments::new(site.routes.clone());
        let options = json!({"fileName":"note.txt","mimeType":"text/plain"});
        let reserved = files.call(&nobody, "reserve", options, true).await;
        let aborted = files.call(&nobody, "abort", json!({"id":"one"}), true);
        let aborted = aborted.await.unwrap_err().to_string();
        if !open {
            assert_eq!(reserved.unwrap_err().to_string(), NOBODY);
            assert_eq!(aborted, NOBODY);
            continue;
        }
        assert_ne!(aborted, NOBODY);
        let id = reserved?["reservationId"].clone();
        let steps = [
            ("begin", json!({"id":id})),
            ("chunk", json!({"id":id,"data":"bm90ZQ=="})),
            ("finish", json!({"id":id})),
        ];
        for (method, input) in steps {
            files.call(&nobody, method, input, true).await?;
        }
        let stored = site.service.stat(&hash(b"note")).await?;
        assert_eq!(stored.status, Status::Available);
    }
    Ok(())
}

#[tokio::test]
async fn a_download_link_works_as_long_as_the_settings_allow() -> Result<()> {
    const WEEK: u64 = 7 * 24 * 60 * 60;
    for (most, wanted, expected) in [
        (None, None, 300),
        (None, Some(60), 60),
        (None, Some(3600), 300),
        (Some(3600), None, 3600),
        (Some(1_000_000), None, WEEK),
        (Some(1_000_000), Some(900_000), WEEK),
        (Some(1_000_000), Some(60), 60),
    ] {
        let site = Site::with(AuthorizationPolicy::Open, |routes| {
            routes.max_ttl_seconds = most.unwrap_or(routes.max_ttl_seconds);
        })
        .await?;
        let (hash, document) = site.store("note").await?;
        let wish = wanted
            .map(|s| format!("&expiresIn={s}"))
            .unwrap_or_default();
        let path = format!("/{hash}/download-target?documentId={document}{wish}");
        let host = &site.routes.host;
        let files = PackageAttachments::new(site.routes.clone());
        let caller = host.request(host.authenticate(None)?);
        let input = json!({"ref":reference(&hash)?,"documentId":document,"expiresIn":wanted});

        let clock = host.reactor.store();
        let before = clock.now_ms().await? / 1000;
        let link = answer(site.ask(Method::GET, &path).send().await?, 200).await?;
        let own = files.call(&caller, "target", input, false).await?;
        let after = clock.now_ms().await? / 1000;
        for link in [link, own] {
            let link = url::Url::parse(link["url"].as_str().context("url")?)?;
            let mut query = link.query_pairs();
            let (_, end) = query.find(|(name, _)| name == "expires").context("end")?;
            let end: u64 = end.parse()?;
            let range = before + expected..=after + expected;
            assert!(range.contains(&end), "{most:?} {wanted:?}: {end}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_answer_says_what_is_wrong() -> Result<()> {
    let site = Site::open(AuthorizationPolicy::Open).await?;
    let (hash, document) = site.store("note").await?;
    let reserve = |body: Value| site.ask(Method::POST, "/reservations").json(&body);
    let text = |kind: &str, body: &'static str| {
        let request = site.ask(Method::POST, "/reservations").body(body);
        request.header("content-type", kind)
    };
    let target = |query: &str| {
        let path = format!("/{hash}/download-target?{query}");
        site.ask(Method::GET, &path)
    };
    let link = |rest: &str| target(&format!("documentId={document}{rest}"));
    let long = "a".repeat(513);
    let cases = [
        (text("application/json", "{"), 400, "Invalid JSON body"),
        (
            text("text/plain", "{}"),
            400,
            "The Content-Type must be application/json",
        ),
        (reserve(json!({"fileName":"note.txt"})), 400, BODY),
        (
            reserve(json!({"fileName":"a","mimeType":"text/plain","extension":""})),
            400,
            BODY,
        ),
        (
            reserve(json!({"fileName":"a","mimeType":"text/plain","extension":"../b"})),
            400,
            BODY,
        ),
        (
            reserve(json!({"fileName":"note.txt","mimeType":"text"})),
            400,
            BODY,
        ),
        (
            reserve(json!({"fileName":"a\nb","mimeType":"text/plain"})),
            400,
            BODY,
        ),
        (
            reserve(json!({"fileName":"a","mimeType":"text/plain","clientHash":hash})),
            400,
            BODY,
        ),
        (
            reserve(json!({"fileName":"a","mimeType":"text/plain","clientHash":"1","sizeBytes":1})),
            400,
            BODY,
        ),
        (
            site.ask(Method::PUT, "/reservations/one").body("note"),
            404,
            "Reservation not found: one",
        ),
        (
            site.ask(Method::GET, "/reservations/one"),
            404,
            "Reservation not found: one",
        ),
        (target(""), 400, DOCUMENT_ID),
        (target("documentId=%20"), 400, DOCUMENT_ID),
        (target("documentId=a&documentId=b"), 400, DOCUMENT_ID),
        (target(&format!("documentId={long}")), 400, DOCUMENT_ID),
        (target("documentId=unknown"), 404, "Attachment not found"),
        (target("documentId=%00"), 404, "Attachment not found"),
        (
            site.ask(Method::GET, &format!("/{hash}?documentId=%00")),
            404,
            "Attachment not found",
        ),
        (
            site.ask(Method::GET, "/reservations/%00"),
            404,
            "Reservation not found: \0",
        ),
        (link("&expiresIn=0"), 400, EXPIRES_IN),
        (link("&expiresIn=1.5"), 400, EXPIRES_IN),
        (link("&expiresIn=soon"), 400, EXPIRES_IN),
        (link("&expiresIn="), 400, EXPIRES_IN),
        (link("&expiresIn=1&expiresIn=2"), 400, EXPIRES_IN),
        (
            site.ask(Method::GET, "/abc?documentId=a"),
            400,
            "Invalid attachment hash",
        ),
        (
            site.ask(Method::GET, "/abc/download-target?documentId=a"),
            400,
            "Invalid attachment hash",
        ),
        (
            site.ask(Method::GET, &format!("/{hash}")),
            404,
            "Attachment not found",
        ),
        (
            site.reserve().header("authorization", "Bearer wrong"),
            401,
            NO_TOKEN,
        ),
        (
            link("").header("authorization", "Bearer wrong"),
            401,
            NO_TOKEN,
        ),
    ];
    for (request, status, text) in cases {
        let refused = answer(request.send().await?, status).await?;
        assert_eq!(refused["error"], text);
    }
    // A size alone announces nothing.
    let options = json!({"fileName":"a","mimeType":"text/plain","sizeBytes":1});
    answer(reserve(options).send().await?, 201).await?;
    Ok(())
}
