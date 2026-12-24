//! A package decides about its data with the services of the host, for the
//! caller of each request.
use anyhow::{Context, Result, ensure};
use futures::StreamExt;
use ph_identity::{AuthorizationPolicy, PermissionLevel};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::{AppKey, Claims, now};
use ph_sdk::system_models;
use ph_switchboard::{Builder, Config, Switchboard, api};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
#[path = "support/socket.rs"]
mod socket;
#[allow(dead_code)]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
use socket::Socket;

const ADMIN: &str = "0x000000000000000000000000000000000000AAaa";
const READER: &str = "0x000000000000000000000000000000000000bbbb";
const NO_CALLER: &str = "needs the request of a caller";
const OTHER_CALLER: &str = "only for the caller of the current request";

struct Site {
    _files: tempfile::TempDir,
    server: Switchboard,
    admin: String,
    reader: String,
}
impl Site {
    async fn start(policy: AuthorizationPolicy, max_frame_bytes: Option<usize>) -> Result<Self> {
        let roles = [
            ("subgraph", "Access", json!({})),
            ("subgraph", "Files", json!({"database":"memory"})),
        ];
        Self::with(&roles, policy, max_frame_bytes, None).await
    }
    async fn with(
        roles: &[(&str, &str, Value)],
        policy: AuthorizationPolicy,
        max_frame_bytes: Option<usize>,
        database: Option<String>,
    ) -> Result<Self> {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let files = tempfile::tempdir_in(root.join("target"))?;
        std::fs::copy(
            root.join("crates/ph-switchboard/tests/fixtures/access.ts"),
            files.path().join("access.ts"),
        )?;
        let mut package = PackageManifest::new("@sample/access");
        package
            .artifacts
            .push(Artifact::capture(files.path(), "access.ts")?);
        for (kind, export, options) in roles {
            package.extensions.push(ExtensionEntry {
                kind: (*kind).into(),
                export: (*export).into(),
                path: "access.ts".into(),
                options: options.clone(),
            });
        }
        let manifest = files.path().join("powerhouse.json");
        std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
        let mut config = Config::default();
        config.node.examples = true;
        config.node.data_dir = files.path().join("data");
        config.node.packages = vec![manifest];
        config.server.port = 0;
        config.server.request_seconds = 180;
        config.authorization.policy = policy;
        config.authorization.protected_by_default = true;
        config.authorization.admins = vec![ADMIN.into()];
        let mut tokens = vec![];
        for address in [ADMIN, READER] {
            let key = AppKey::generate();
            let claims = Claims {
                address: address.into(),
                app_key: key.did().into(),
                network_id: "eip155".into(),
                chain_id: 1,
                expires_at: None,
            };
            config.node.credentials()?.grant(&claims, None)?;
            tokens.push(key.bearer(address, "eip155", 1, now(), 3600, None)?);
        }
        let mut builder = Builder::new(config);
        builder.javascript.output = ph_extensions::Output::Print;
        // A query with 10,000 checks takes up to 25 seconds in a debug build.
        builder.javascript.timeout = Duration::from_secs(120);
        if let Some(url) = database {
            builder
                .javascript
                .environment
                .insert("PH_EXTENSION_DATABASE_URL".into(), url.into());
        }
        if let Some(limit) = max_frame_bytes {
            builder.javascript.max_frame_bytes = limit;
        }
        Ok(Self {
            _files: files,
            server: builder.start().await?,
            reader: tokens.remove(1),
            admin: tokens.remove(0),
        })
    }
    async fn ask(&self, token: Option<&str>, query: &str) -> Result<Value> {
        let mut request = reqwest::Client::new()
            .post(format!("{}/graphql", self.server.url()))
            .json(&json!({ "query": query }));
        if let Some(token) = token {
            request = request.header("authorization", token);
        }
        Ok(request.send().await?.json().await?)
    }
    /// A document that only the administrator can read, unless `share` says so.
    async fn document(&self, name: &str) -> Result<String> {
        let client = &self.server.app.runtime.client;
        let doc = client.create_named(ph_examples::SPRINT, name).await?;
        Ok(doc.header.id)
    }
    async fn share(&self, id: &str) -> Result<()> {
        let host = &self.server.app.api.host;
        host.edit_permissions(|auth| auth.grant(id, READER, PermissionLevel::Read))
            .await
    }
}
/// The JSON that a probe field returned as text.
fn parsed(answer: &Value, field: &str) -> Result<Value> {
    let text = answer["data"][field]
        .as_str()
        .with_context(|| answer.to_string())?;
    Ok(serde_json::from_str(text)?)
}
fn refused(answer: &Value) -> bool {
    answer["errors"][0]["extensions"]["code"] == "FORBIDDEN"
}

#[tokio::test]
async fn helpers_admit_and_refuse_the_caller_of_the_request() -> Result<()> {
    let site = Site::start(AuthorizationPolicy::DocumentPermissions, None).await?;
    let (admin, reader) = (Some(site.admin.as_str()), Some(site.reader.as_str()));
    let (shared, sealed) = (
        site.document("Shared").await?,
        site.document("Sealed").await?,
    );
    site.share(&shared).await?;

    let read = |id: &str| format!(r#"{{read(id:"{id}")}}"#);
    let write = |id: &str| format!(r#"mutation{{write(id:"{id}")}}"#);
    assert_eq!(
        site.ask(admin, &read(&sealed)).await?["data"]["read"],
        "Sealed"
    );
    assert_eq!(
        site.ask(reader, &read(&shared)).await?["data"]["read"],
        "Shared"
    );
    for (who, query) in [
        (reader, read(&sealed)),
        (None, read(&shared)),
        (reader, read("missing")),
        // Reading does not permit writing.
        (reader, write(&shared)),
    ] {
        let answer = site.ask(who, &query).await?;
        ensure!(
            refused(&answer) && answer["data"].is_null(),
            "{query} {answer}"
        );
    }
    assert_eq!(
        site.ask(admin, &write(&shared)).await?["data"]["write"],
        *shared
    );
    for (who, listed) in [(admin, true), (reader, false), (None, false)] {
        assert_eq!(site.ask(who, "{listed}").await?["data"]["listed"], listed);
    }

    // A list can ask once for each of its rows, together or in turn.
    let ids = json!([shared, sealed]);
    let many = format!("{{many(ids:{ids},times:2500)}}");
    for (who, readable) in [(admin, 5000), (reader, 2500), (None, 0)] {
        let answer = site.ask(who, &many).await?;
        assert_eq!(
            answer["data"]["many"],
            format!("5000 {readable} true"),
            "{answer}"
        );
    }

    // A route of the package decides for its own caller.
    let http = reqwest::Client::new();
    for (who, id, allowed) in [
        (reader, &shared, true),
        (reader, &sealed, false),
        (admin, &sealed, true),
        (None, &shared, false),
    ] {
        let url = format!("{}/api/@sample/access/read/{id}", site.server.url());
        let mut request = http.get(url);
        if let Some(token) = who {
            request = request.header("authorization", token);
        }
        assert_eq!(request.send().await?.json::<Value>().await?, allowed);
    }

    // The permission service keeps the rules of the `auth` subgraph.
    let permission = |id: &str| format!(r#"{{permission(id:"{id}")}}"#);
    let share = format!(r#"mutation{{share(id:"{sealed}",address:"{READER}")}}"#);
    let owner = format!(r#"{{owner(id:"{sealed}")}}"#);
    assert_eq!(
        site.ask(reader, &permission(&shared)).await?["data"]["permission"],
        "READ"
    );
    assert!(refused(&site.ask(reader, &share).await?));
    assert!(refused(&site.ask(reader, &owner).await?));
    assert_eq!(site.ask(admin, &owner).await?["data"]["owner"], "null");
    assert_eq!(site.ask(admin, &share).await?["data"]["share"], "READ13");
    assert_eq!(
        site.ask(reader, &read(&sealed)).await?["data"]["read"],
        "Sealed"
    );
    site.server.stop().await
}

#[tokio::test]
async fn an_answer_belongs_to_one_request() -> Result<()> {
    let site = Site::start(AuthorizationPolicy::DocumentPermissions, None).await?;
    let (admin, reader) = (Some(site.admin.as_str()), Some(site.reader.as_str()));
    let sealed = site.document("Sealed").await?;

    let query = format!(r#"{{together(id:"{sealed}")}}"#);
    let (a, b) = tokio::join!(site.ask(admin, &query), site.ask(reader, &query));
    for (answer, address, allowed) in [(a?, ADMIN, true), (b?, READER, false)] {
        let seen = parsed(&answer, "together")?;
        assert_eq!(seen["address"], address);
        assert_eq!(
            (&seen["admin"], &seen["read"]),
            (&json!(allowed), &json!(allowed))
        );
        for other in ["otherAdmin", "otherRead"] {
            ensure!(seen[other].to_string().contains(OTHER_CALLER), "{seen}");
        }
    }

    // The administrator has left when this code asks.
    site.ask(admin, &format!(r#"{{leave(id:"{sealed}")}}"#))
        .await?;
    let late = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let answer = site.ask(reader, "{late}").await?;
            if answer["data"]["late"] != "" {
                return parsed(&answer, "late");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    let late = late.as_array().context("late answers")?;
    assert_eq!(late.len(), 3);
    for (answer, refusal) in late.iter().zip([NO_CALLER, NO_CALLER, "needs a request"]) {
        ensure!(answer.to_string().contains(refusal), "{late:?}");
    }

    // Setup runs for nobody. It can read the settings of the host.
    let setup = parsed(&site.ask(reader, "{setup}").await?, "setup")?;
    assert_eq!(setup[0], "DOCUMENT_PERMISSIONS");
    for n in 1..4 {
        ensure!(setup[n].to_string().contains(NO_CALLER), "{setup}");
    }

    // A subscription keeps its caller and sees a revoked grant.
    let host = &site.server.app.api.host;
    site.share(&sealed).await?;
    let identity = host.authenticate(reader)?;
    let request = api::Request::new(format!(r#"subscription{{reads(id:"{sealed}")}}"#))
        .data(host.request(identity));
    let schema = site.server.app.api.schema("access")?;
    let mut events = schema.execute_stream(request);
    let mut next = async || -> Result<Value> {
        let event = events.next().await.context("subscription ended")?;
        ensure!(event.errors.is_empty(), "{:?}", event.errors);
        Ok(event.data.into_json()?["reads"].take())
    };
    assert_eq!(next().await?, format!("{READER} true"));
    host.edit_permissions(|auth| {
        auth.revoke(&sealed, READER);
    })
    .await?;
    assert_eq!(next().await?, format!("{READER} false"));
    drop(events);
    site.server.stop().await
}

#[tokio::test]
async fn subscriptions_in_one_process_keep_their_own_caller() -> Result<()> {
    let site = Site::start(AuthorizationPolicy::DocumentPermissions, None).await?;
    let url = site.server.url();
    let sealed = site.document("Sealed").await?;
    let query = format!(r#"subscription{{changes(id:"{sealed}")}}"#);
    let seen = |frame: Value| parsed(&frame["payload"], "changes");
    let mut sockets = vec![];
    for (address, token, tenant) in [
        (ADMIN, &site.admin, "of the admin"),
        (READER, &site.reader, "of the reader"),
    ] {
        let sent = [("authorization", token.as_str()), ("x-tenant", tenant)];
        let mut socket = Socket::open(&url, &sent).await?;
        socket.start("1", &query).await?;
        let first = seen(socket.next("1").await?)?;
        let allowed = address == ADMIN;
        assert_eq!(first["address"], address);
        assert_eq!(first["tenant"], tenant);
        assert_eq!(first["read"], allowed.to_string(), "{first}");
        assert_eq!(first["name"] == r#""Sealed""#, allowed, "{first}");
        let filter = if allowed { "all" } else { "ids" };
        assert_eq!(first["filter"], format!("{filter:?}"));
        sockets.push(socket);
    }
    let client = &site.server.app.runtime.client;
    let key = ph_sdk::DocumentKey::main(&sealed);
    let rename = async |name: &str| client.rename(&key, name).await;
    // Only the administrator hears of a change that only they may read.
    for name in ["One", "Two"] {
        rename(name).await?;
        let change = seen(sockets[0].next("1").await?)?;
        assert_eq!(change["address"], ADMIN);
        assert_eq!(change["tenant"], "of the admin");
        ensure!(change["otherRead"].to_string().contains(OTHER_CALLER));
    }
    site.share(&sealed).await?;
    rename("Three").await?;
    let change = seen(sockets[1].next("1").await?)?;
    assert_eq!(change["address"], READER);
    assert_eq!(change["tenant"], "of the reader");
    assert_eq!(change["events"], 1, "{change}");
    assert_eq!(change["name"], r#""Three""#);
    ensure!(change["otherRead"].to_string().contains(OTHER_CALLER));
    drop(sockets);
    site.server.stop().await
}

#[tokio::test]
async fn an_index_lists_only_the_documents_of_its_caller() -> Result<()> {
    for policy in [
        AuthorizationPolicy::Open,
        AuthorizationPolicy::AdminOnly,
        AuthorizationPolicy::DocumentPermissions,
    ] {
        check_index(Site::start(policy, None).await?, policy).await?;
    }
    Ok(())
}
#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn an_index_in_postgres_lists_only_the_documents_of_its_caller() -> Result<()> {
    let pg = support::Cluster::start();
    let roles = [
        ("subgraph", "Access", json!({})),
        ("subgraph", "Files", json!({})),
    ];
    let policy = AuthorizationPolicy::DocumentPermissions;
    let site = Site::with(&roles, policy, None, Some(pg.url())).await?;
    check_index(site, policy).await
}
async fn check_index(site: Site, policy: AuthorizationPolicy) -> Result<()> {
    let files = |drive: &str| format!(r#"{{fileIndex{{files(drive:"{drive}")}}}}"#);
    let listed = |answer: &Value| answer["data"]["fileIndex"]["files"].clone();
    let (admin, reader) = (Some(site.admin.as_str()), Some(site.reader.as_str()));
    let client = &site.server.app.runtime.client;
    let drive = client.create_named(system_models::DRIVE, "Team").await?;
    // Grants are inherited through `child` only, also in TypeScript.
    let filed = client
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "In the drive", None)
        .await?
        .header
        .id;
    let inherited = site.document("Child").await?;
    let edge = ph_sdk::Relationship::new(&drive.key(), &inherited, "child");
    client
        .execute(&drive.key(), vec![edge.action("ADD_RELATIONSHIP")])
        .await?
        .document()
        .await?;
    let drive = drive.header.id;
    let (public, sealed) = (
        site.document("Public").await?,
        site.document("Sealed").await?,
    );
    site.share(&drive).await?;
    let host = &site.server.app.api.host;
    host.edit_permissions(|auth| auth.set_protected(&public, false))
        .await?;
    let mut all = [&filed, &inherited, &public, &sealed];
    all.sort();
    let index = format!("mutation{{index(ids:{})}}", json!(all));
    assert_eq!(site.ask(admin, &index).await?["data"]["index"], true);

    let everything = json!(all);
    let mut own = [&inherited, &public];
    own.sort();
    let (for_reader, for_public) = match policy {
        AuthorizationPolicy::Open => (everything.clone(), everything.clone()),
        AuthorizationPolicy::AdminOnly => (json!([]), json!([])),
        // An anonymous caller cannot read the drive that scopes the query.
        AuthorizationPolicy::DocumentPermissions => (json!(own), json!([])),
    };
    for (who, scope, expected) in [
        (admin, &drive, &everything),
        (reader, &drive, &for_reader),
        (None, &drive, &for_public),
    ] {
        let answer = site.ask(who, &files(scope)).await?;
        assert_eq!(&listed(&answer), expected, "{policy:?} {answer}");
    }
    if policy == AuthorizationPolicy::DocumentPermissions {
        let answer = site.ask(None, &files(&public)).await?;
        assert_eq!(listed(&answer), json!([public]), "{answer}");

        // A filter of one request is an error in another one.
        for (keeper, kind) in [(reader, "ids"), (admin, "all")] {
            assert_eq!(site.ask(keeper, "{keep}").await?["data"]["keep"], kind);
            for who in [reader, admin, None] {
                let answer = site.ask(who, "{reuse}").await?;
                ensure!(
                    answer["data"].is_null()
                        && answer["errors"].to_string().contains("not of this request"),
                    "{kind} {answer}"
                );
            }
        }
    }
    site.server.stop().await
}

#[tokio::test]
async fn a_host_that_cannot_answer_fails_the_query() -> Result<()> {
    let site = Site::start(AuthorizationPolicy::DocumentPermissions, Some(8192)).await?;
    let reader = Some(site.reader.as_str());
    let scope = site.document("Scope").await?;
    site.share(&scope).await?;
    let query = format!(r#"{{fileIndex{{files(drive:"{scope}")}}}}"#);
    let answer = site.ask(reader, &query).await?;
    assert_eq!(answer["data"]["fileIndex"]["files"], json!([]), "{answer}");
    let mut ids = vec![];
    for n in 0..220 {
        ids.push(site.document(&format!("Document {n}")).await?);
    }
    let host = &site.server.app.api.host;
    host.edit_permissions(|auth| {
        for id in &ids {
            auth.set_protected(id, false);
        }
    })
    .await?;
    let answer = site.ask(reader, &query).await?;
    ensure!(
        answer["data"].is_null() && answer["errors"].to_string().contains("too large"),
        "{answer}"
    );
    site.server.stop().await
}
