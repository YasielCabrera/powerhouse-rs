//! A server that somebody assembles from its parts, without a listener, files
//! or processes. A serverless host does this.
use crate::outage::Outage;
use anyhow::{Context, Result, bail, ensure};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use futures::FutureExt;
use ph_api::{Events, Host, RequestContext, SubscriptionPlace};
use ph_attachments::Service;
use ph_extensions::{
    ByteStream, CallScope, Code, HttpReply, NodeOptions, PackageEntry, PackageHost,
    isolate::{StartsLater, TriesLater},
};
use ph_identity::AuthorizationPolicy;
use ph_packages::{
    Artifact, ExtensionEntry, Folder, PackageFiles, PackageManifest, StoredFiles, bundle,
};
use ph_rt::duty::{Budget, CancellationToken, Duty, Next};
use ph_runtime::{AppKey, Approved, Aside, Claims, Models, Runtime, VerifiedPackage, now};
use ph_store::{MemoryStore, Store};
use ph_switchboard::{
    AccessMode, Config, Embedded, Number, Parts, Reports, Route, Services, Switchboard, Variables,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::Notify;
use tower::ServiceExt;

const ADMIN: &str = "0x00000000000000000000000000000000000000aa";
const INSTALL: &str = r#"mutation{Packages{installPackage(name:"notes"){package{name}}}}"#;

fn config() -> Config {
    let mut config = Config::default();
    config.node.memory = true;
    config.node.examples = true;
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.admins.push(ADMIN.into());
    config
}
async fn runtime(config: &Config) -> Result<Runtime> {
    let store = Arc::new(MemoryStore::default());
    let (key, node) = (AppKey::generate(), config.node.clone());
    let parts = ph_runtime::Parts::in_store(store, key, None, Default::default(), node).await?;
    Runtime::assemble(parts).await
}
fn variables(values: &[(&'static str, String)]) -> Variables {
    let values: BTreeMap<_, _> = values.iter().cloned().collect();
    Variables::new(move |name| values.get(name).map(Into::into))
}
async fn sign_in(services: &Embedded) -> Result<String> {
    sign_in_as(services, ADMIN).await
}
async fn sign_in_as(services: &Embedded, address: &str) -> Result<String> {
    let key = AppKey::generate();
    let account = Claims {
        address: address.into(),
        chain_id: 1,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    };
    let credentials = &services.api.host.credentials;
    credentials
        .change(move |all| all.grant(&account, None))
        .await?;
    Ok(key.bearer(address, "eip155", 1, now(), 3600, None)?)
}
async fn send(services: &Embedded, request: Request<Body>) -> Result<(StatusCode, String)> {
    let answer = services.router().oneshot(request).await?;
    let status = answer.status();
    let body = to_bytes(answer.into_body(), 1 << 20).await?;
    Ok((status, String::from_utf8(body.to_vec())?))
}
async fn get(services: &Embedded, path: &str) -> Result<(StatusCode, String)> {
    let request = Request::get(path).header("host", "localhost");
    send(services, request.body(Body::empty())?).await
}
async fn post(services: &Embedded, path: &str, token: &str, body: Value) -> Result<Value> {
    let request = Request::post(path)
        .header("host", "localhost")
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "application/json")
        .header("authorization", token)
        .body(Body::from(body.to_string()))?;
    let (status, text) = send(services, request).await?;
    ensure!(status == 200, "{status}: {text}");
    Ok(serde_json::from_str(&text)?)
}
async fn graphql(services: &Embedded, token: &str, query: &str) -> Result<Value> {
    let answer = post(services, "/graphql", token, json!({ "query": query })).await?;
    ensure!(answer["errors"].is_null(), "{answer}");
    Ok(answer["data"].clone())
}
fn names(services: &Embedded) -> BTreeSet<String> {
    let duties = services.duties();
    duties.iter().map(|duty| duty.name().to_owned()).collect()
}
/// What a host does after a request: call each duty until it has no more work.
async fn work(services: &Embedded) -> Result<()> {
    for duty in services.duties() {
        for _ in 0..1000 {
            if duty.pass(&Budget::new(10, 100)).await? != Next::Now {
                break;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_service_without_its_part_is_not_mounted() -> Result<()> {
    let config = config();
    let runtime = runtime(&config).await?;
    let services = Services::build(Parts::new(config.clone(), &runtime)).await?;
    ensure!(services.attachments.is_none() && services.connect.is_none());
    let duties = names(&services);
    ensure!(
        !duties.iter().any(|name| name.contains("attachments")),
        "{duties:?}"
    );
    services.close().await?;

    let mut parts = Parts::new(config.clone(), &runtime);
    parts.attachments = Some(Service::memory(runtime.reactor().clone()));
    let services = Services::build(parts).await?;
    let limits = services.attachments.as_ref().context("attachments")?;
    assert_eq!(limits.max_bytes, config.attachments.max_bytes);
    let more = names(&services);
    ensure!(
        more.is_superset(&duties) && more.len() > duties.len(),
        "{more:?}"
    );
    services.close().await?;
    runtime.close().await
}

/// Nobody knows who can send a request to such a host, so it never gets the
/// rights of a server on a loopback address.
#[tokio::test]
async fn it_counts_as_a_server_with_a_public_address() -> Result<()> {
    let refused = async |config: Config| -> Result<String> {
        let runtime = runtime(&config).await?;
        let built = Services::build(Parts::new(config, &runtime)).await;
        let error = built.err().context("the server must not start")?;
        runtime.close().await?;
        Ok(format!("{error:#}"))
    };
    let mut open = config();
    open.authorization.policy = AuthorizationPolicy::Open;
    open.authorization.admins.clear();
    ensure!(refused(open).await?.contains("OPEN"));

    let mut licensed = config();
    licensed.authorization.access.mode = AccessMode::Licensed;
    licensed.authorization.access.gate_url = Some("https://gate.example".into());
    // The secrets come from the host and not from the environment, where each
    // computer has this one.
    licensed.authorization.access.gate_token_env = "PATH".into();
    ensure!(
        refused(licensed)
            .await?
            .contains("missing Vetra licence gate token")
    );

    let mut files = config();
    files.attachments.directory = Some("files".into());
    ensure!(refused(files).await?.contains("attachment"));
    let mut site = config();
    site.server.connect = Some(Default::default());
    ensure!(refused(site).await?.contains("web application"));
    Ok(())
}

#[tokio::test]
async fn it_takes_its_secrets_from_the_host() -> Result<()> {
    let mut config = config();
    config.privacy = Some(Default::default());
    let runtime = runtime(&config).await?;
    let without = Services::build(Parts::new(config.clone(), &runtime)).await;
    let error = without.err().context("the server must not start")?;
    ensure!(format!("{error:#}").contains("PH_PRIVACY_DEPLOYMENT_SECRET"));

    let mut parts = Parts::new(config, &runtime);
    parts.variables = variables(&[("PH_PRIVACY_DEPLOYMENT_SECRET", "7".repeat(64))]);
    let services = Services::build(parts).await?;
    ensure!(services.api.routes().iter().any(|route| route == "privacy"));
    services.close().await?;
    runtime.close().await
}

/// The code of a package that is a part of the test.
#[derive(Default)]
struct InProcess {
    ticks: AtomicUsize,
    ended: AtomicUsize,
    /// How many starts still come too early or fail.
    early: AtomicUsize,
    /// The packages whose next start comes too early.
    late: Mutex<BTreeSet<String>>,
    failing: AtomicUsize,
    /// How many starts still find a failure of a moment ago.
    pausing: AtomicUsize,
    /// How many starts still wait for `release`.
    held: AtomicUsize,
    holds: Notify,
    release: Notify,
}
struct Hosted(Arc<InProcess>);
struct Export(Arc<InProcess>, Value);
#[ph_api::async_trait]
impl PackageHost for Hosted {
    async fn start(
        &self,
        entry: &PackageEntry,
        _: &NodeOptions,
        _: Option<&Host>,
    ) -> Result<Arc<dyn Code>> {
        let left = |count: &AtomicUsize| count.try_update(SeqCst, SeqCst, |n| n.checked_sub(1));
        let package = entry.package().context("no package")?;
        let is_late = self.0.late.lock().unwrap().remove(&package.name);
        if is_late || left(&self.0.early).is_ok() {
            return Err(StartsLater(entry.export().into()).into());
        }
        if left(&self.0.pausing).is_ok() {
            return Err(TriesLater("the platform was busy".into()).into());
        }
        if left(&self.0.held).is_ok() {
            self.0.holds.notify_one();
            self.0.release.notified().await;
        }
        ensure!(left(&self.0.failing).is_err(), "the platform is busy");
        let description = match entry.kind() {
            "scalars" => json!({"name":format!("scalars of {}", package.name),"fields":[],
                "sdl":"scalar Sku"}),
            // It needs the scalar of another package.
            "subgraph" if package.name == "goods" => json!({"name":"notes",
                "fields":["Query.stock"],"sdl":"type Query { stock(of: Sku): String! }"}),
            "subgraph" => json!({"name":"notes","fields":["Query.notes"],
                "sdl":"type Query { notes: String! }"}),
            "job" => json!({"name":format!("{}/clean", package.name)}),
            kind => bail!("no code for a {kind}"),
        };
        Ok(Arc::new(Export(self.0.clone(), description)))
    }
}
#[ph_api::async_trait]
impl Code for Export {
    fn description(&self) -> &Value {
        &self.1
    }
    async fn call(&self, request: Value, _: CallScope<'_>, _: Duration) -> Result<Value> {
        match request["method"].as_str() {
            Some("resolve") => Ok(json!("from an isolate")),
            Some("tick") => {
                self.0.ticks.fetch_add(1, SeqCst);
                Ok(Value::Null)
            }
            method => bail!("unexpected request {method:?}"),
        }
    }
    async fn http(
        &self,
        _: Value,
        _: RequestContext,
        _: bool,
        _: Option<ByteStream>,
    ) -> Result<HttpReply> {
        bail!("no route")
    }
    async fn subscribe(&self, _: Value, _: RequestContext, _: SubscriptionPlace) -> Result<Events> {
        bail!("no subscription")
    }
    async fn close(&self) -> Result<()> {
        Ok(())
    }
}
impl Drop for Export {
    fn drop(&mut self) {
        self.0.ended.fetch_add(1, SeqCst);
    }
}

/// A package that an administrator can install.
fn approved(folder: &Path, name: &str, kinds: &[&str]) -> Result<Approved> {
    std::fs::write(folder.join("entry.js"), "export const Entry = {};")?;
    let mut package = PackageManifest::new(name);
    let file = Artifact::capture(folder, "entry.js")?;
    package.artifacts.push(file);
    for kind in kinds {
        package.extensions.push(ExtensionEntry {
            kind: (*kind).into(),
            export: "Entry".into(),
            path: "entry.js".into(),
            options: json!({}),
        });
    }
    let manifest = folder.join("powerhouse.json");
    std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
    let mut approved = Approved::local(&manifest);
    approved.digest = Some(ph_packages::verify(&manifest)?.digest()?);
    Ok(approved)
}

/// The store takes a change of the packages, and its answer is lost.
#[tokio::test]
async fn a_package_change_without_an_answer_is_looked_up() -> Result<()> {
    const PACKAGES: &str = "runtime.packages";
    let folder = tempfile::tempdir()?;
    let mut config = config();
    let package = approved(folder.path(), "notes", &["subgraph"])?;
    config.node.catalog.push(package);
    let store = Outage::new();
    let (key, node) = (AppKey::generate(), config.node.clone());
    let parts = ph_runtime::Parts::in_store(store.clone(), key, None, Default::default(), node);
    let runtime = Runtime::assemble(parts.await?).await?;
    let mut parts = Parts::new(config, &runtime);
    parts.packages = Some(Arc::new(Hosted(Default::default())));
    let services = Services::build(parts).await?;
    let token = sign_in(&services).await?;
    let remove = r#"mutation{Packages{uninstallPackage(name:"notes")}}"#;
    let runs = async || graphql(&services, &token, "{notes}").await.is_ok();

    // The store still answers other questions, so the caller learns the end.
    store.lose(PACKAGES);
    graphql(&services, &token, INSTALL).await?;
    ensure!(runs().await);
    store.lose(PACKAGES);
    graphql(&services, &token, remove).await?;
    ensure!(!runs().await);

    // It is away for a while. The same request works then, and so does another.
    store.leaves.store(true, SeqCst);
    store.lose(PACKAGES);
    ensure!(graphql(&services, &token, INSTALL).await.is_err());
    store.heal();
    graphql(&services, &token, INSTALL).await?;
    ensure!(runs().await);
    store.lose(PACKAGES);
    ensure!(graphql(&services, &token, remove).await.is_err());
    store.heal();
    graphql(&services, &token, remove).await?;
    ensure!(!runs().await);
    store.lose(PACKAGES);
    ensure!(graphql(&services, &token, INSTALL).await.is_err());
    store.heal();
    graphql(&services, &token, remove).await?;
    ensure!(!runs().await);
    // This one arrives only after the server has looked for it.
    *store.late.lock().unwrap() = Some(PACKAGES);
    ensure!(graphql(&services, &token, INSTALL).await.is_err());
    *store.overtaken.lock().unwrap() = Some(PACKAGES);
    graphql(&services, &token, remove).await?;
    ensure!(!runs().await);
    // It never got this one.
    *store.unwritten.lock().unwrap() = (PACKAGES, 1);
    ensure!(graphql(&services, &token, INSTALL).await.is_err());
    ensure!(!runs().await);
    graphql(&services, &token, INSTALL).await?;
    ensure!(runs().await);
    services.close().await?;
    runtime.close().await
}

#[tokio::test]
async fn the_host_learns_about_the_work_of_an_installed_package() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut config = config();
    let package = approved(folder.path(), "notes", &["subgraph", "job"])?;
    config.node.catalog.push(package);
    let runtime = runtime(&config).await?;
    let code = Arc::new(InProcess::default());
    let mut parts = Parts::new(config, &runtime);
    parts.packages = Some(Arc::new(Hosted(code.clone())));
    let services = Services::build(parts).await?;
    let token = sign_in(&services).await?;
    let before = names(&services);
    let mut news = services.news().listen();
    ensure!(!news.has_changed()?);

    graphql(&services, &token, INSTALL).await?;
    ensure!(news.has_changed()?);
    news.mark_unchanged();
    let gained: Vec<_> = names(&services).difference(&before).cloned().collect();
    assert_eq!(gained, ["notes/clean"]);
    let answer = graphql(&services, &token, "{notes}").await?;
    assert_eq!(answer, json!({"notes":"from an isolate"}));
    // Nothing works until the host calls it.
    assert_eq!(code.ticks.load(SeqCst), 0);
    work(&services).await?;
    assert_eq!(code.ticks.load(SeqCst), 1);

    let remove = r#"mutation{Packages{uninstallPackage(name:"notes")}}"#;
    graphql(&services, &token, remove).await?;
    ensure!(news.has_changed()?);
    assert_eq!(names(&services), before);
    services.close().await?;
    assert_eq!(code.ended.load(SeqCst), 2);
    runtime.close().await
}

/// A package from a storage of the host, with these kinds of exports.
fn stored(name: &str, kinds: &[&str], requires: Value) -> Result<VerifiedPackage> {
    const CODE: &[u8] = b"export const Entry = {};";
    let mut package = PackageManifest::new(name);
    package.artifacts.push(Artifact {
        path: "entry.js".into(),
        sha256: ph_packages::sha256(CODE),
    });
    package.extensions = kinds
        .iter()
        .map(|kind| ExtensionEntry {
            kind: (*kind).into(),
            export: "Entry".into(),
            path: "entry.js".into(),
            options: json!({}),
        })
        .collect();
    let mut package = serde_json::to_value(package)?;
    package["requires"] = requires;
    let read = |_: &str| Ok(CODE.to_vec());
    let package = serde_json::to_vec(&package)?;
    Ok(ph_packages::verify_files(&package, read)?)
}
async fn with_packages(config: &Config, models: Models) -> Result<Runtime> {
    let store = Arc::new(MemoryStore::default());
    let (key, node) = (AppKey::generate(), config.node.clone());
    let parts = ph_runtime::Parts::with_models(store, key, None, models, node).await?;
    Runtime::assemble(parts).await
}
async fn ready(services: &Embedded) -> Result<Vec<String>> {
    let (status, text) = get(services, "/ready").await?;
    ensure!(status == 200, "{status}: {text}");
    Ok(text.lines().skip(1).map(str::to_owned).collect())
}

#[tokio::test]
async fn code_that_cannot_run_yet_starts_in_a_pass() -> Result<()> {
    let config = config();
    let models = Models {
        packages: vec![stored("notes", &["subgraph", "job"], json!([]))?],
        ..Default::default()
    };
    let runtime = with_packages(&config, models).await?;
    let code = Arc::new(InProcess::default());
    code.early.store(1, SeqCst);
    // Both of its exports.
    code.failing.store(2, SeqCst);
    let mut parts = Parts::new(config, &runtime);
    parts.packages = Some(Arc::new(Hosted(code.clone())));
    let services = Services::build(parts).await?;
    let token = sign_in(&services).await?;
    assert_eq!(
        ready(&services).await?,
        ["the code of notes has not started yet"]
    );
    let start = start_of(&services, "notes")?;
    // The first try fails, and the host decides when the next one comes.
    let error = start.pass(&Budget::new(1, 1)).await.err();
    let error = error.context("the start failed")?.to_string();
    ensure!(error.contains("notes did not start"), "{error}");
    // The server was busy for so long that this does not count as a failure.
    code.failing.store(2, SeqCst);
    let stop = CancellationToken::new();
    stop.cancel();
    let budget = Budget::new(1, 1).stopped_by(stop);
    let next = start.pass(&budget).await?;
    ensure!(matches!(next, Next::At(_)), "{next:?}");
    assert_eq!(
        ready(&services).await?,
        ["the code of notes is set aside, see the log"]
    );
    ensure!(graphql(&services, &token, "{notes}").await.is_err());
    let next = start.pass(&Budget::new(1, 1)).await?;
    assert_eq!(next, Next::Change(None));
    ensure!(ready(&services).await?.is_empty());
    let answer = graphql(&services, &token, "{notes}").await?;
    assert_eq!(answer, json!({"notes":"from an isolate"}));
    work(&services).await?;
    assert_eq!(code.ticks.load(SeqCst), 1);
    services.close().await?;
    runtime.close().await
}

/// The duty that starts this package after the server.
fn start_of(services: &Embedded, package: &str) -> Result<Arc<dyn Duty>> {
    let name = format!("powerhouse/packages/{package}/");
    let duties = services.duties().into_iter();
    let mut start = duties.filter(|duty| duty.name().starts_with(&name));
    start.next_back().context("the start of the package")
}

/// One of them needs the scalar of another one, and two have the same name.
#[tokio::test]
async fn the_order_in_which_packages_start_does_not_change_the_schema() -> Result<()> {
    let served = async |packages: [&str; 3], late: &[&str]| {
        let config = config();
        let stored = |name: &str| {
            let kind = match name {
                "units" => "scalars",
                _ => "subgraph",
            };
            stored(name, &[kind], json!([]))
        };
        let models = Models {
            packages: packages.into_iter().map(stored).collect::<Result<_>>()?,
            ..Default::default()
        };
        let runtime = with_packages(&config, models).await?;
        let code = Arc::new(InProcess::default());
        let names = late.iter().map(|name| (*name).to_owned());
        code.late.lock().unwrap().extend(names);
        let mut parts = Parts::new(config, &runtime);
        parts.packages = Some(Arc::new(Hosted(code)));
        let services = Services::build(parts).await?;
        // The plugins of a companion can wait for longer than all packages.
        let omitted = &services.api.host.omitted;
        omitted.wait("the host plugins");
        for package in late {
            let start = start_of(&services, package)?;
            assert_eq!(start.pass(&Budget::new(1, 1)).await?, Next::Change(None));
        }
        omitted.settle("the host plugins");
        let schema = services.api.schema("")?.sdl();
        let found = (schema, services.api.routes(), ready(&services).await?);
        services.close().await?;
        runtime.close().await?;
        anyhow::Ok(found)
    };
    let packages = ["goods", "notes", "units"];
    let expected = served(packages, &[]).await?;
    ensure!(expected.0.contains("stock(of: Sku)"), "{}", expected.0);
    assert_eq!(
        expected.2,
        ["subgraph Entry of notes is left out, see the log"]
    );
    let [a, b, c] = packages;
    for order in [
        [a, b, c],
        [a, c, b],
        [b, a, c],
        [b, c, a],
        [c, a, b],
        [c, b, a],
    ] {
        assert_eq!(served(packages, &order).await?, expected, "{order:?}");
    }
    // Only the scalar comes later, as after an update of its package.
    let packages = ["units", "goods", "notes"];
    assert_eq!(served(packages, &["units"]).await?, expected);
    Ok(())
}

#[tokio::test]
async fn an_installed_package_brings_back_a_subgraph_that_needs_it() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut config = config();
    let units = approved(folder.path(), "units", &["scalars"])?;
    config.node.catalog.push(units);
    let models = Models {
        packages: vec![
            stored("goods", &["subgraph"], json!([]))?,
            stored("notes", &["subgraph"], json!([]))?,
        ],
        ..Default::default()
    };
    let runtime = with_packages(&config, models).await?;
    let mut parts = Parts::new(config, &runtime);
    parts.packages = Some(Arc::new(Hosted(Default::default())));
    let services = Services::build(parts).await?;
    let token = sign_in(&services).await?;
    let left_out = |package: &str| format!("subgraph Entry of {package} is left out, see the log");
    assert_eq!(ready(&services).await?, [left_out("goods")]);
    graphql(&services, &token, "{notes}").await?;

    let install = r#"mutation{Packages{installPackage(name:"units"){package{name}}}}"#;
    graphql(&services, &token, install).await?;
    assert_eq!(ready(&services).await?, [left_out("notes")]);
    let answer = graphql(&services, &token, "{stock}").await?;
    assert_eq!(answer, json!({"stock":"from an isolate"}));
    services.close().await?;
    runtime.close().await
}

#[tokio::test]
async fn code_that_failed_a_moment_ago_gets_its_next_try() -> Result<()> {
    let config = config();
    let models = Models {
        packages: vec![stored("notes", &["job"], json!([]))?],
        ..Default::default()
    };
    let runtime = with_packages(&config, models).await?;
    let code = Arc::new(InProcess::default());
    code.pausing.store(1, SeqCst);
    let mut parts = Parts::new(config, &runtime);
    parts.packages = Some(Arc::new(Hosted(code)));
    let services = Services::build(parts).await?;
    let aside = "the code of notes is set aside, see the log";
    assert_eq!(ready(&services).await?, [aside]);
    let start = start_of(&services, "notes")?;
    assert_eq!(start.pass(&Budget::new(1, 1)).await?, Next::Change(None));
    ensure!(ready(&services).await?.is_empty());
    services.close().await?;
    runtime.close().await
}

#[tokio::test]
async fn one_package_that_fails_does_not_stop_the_others() -> Result<()> {
    let config = config();
    let unknown = json!([{"id":"test/unknown","version":1,"definitionSha256":"0".repeat(64)}]);
    let broken = Aside {
        package: "broken".into(),
        reason: anyhow::anyhow!("the storage has no file secret.js"),
    };
    let models = || -> Result<Models> {
        Ok(Models {
            packages: vec![
                stored("needy", &["job"], unknown.clone())?,
                stored("notes", &["subgraph", "job"], json!([]))?,
                // It has no code for a processor.
                stored("other", &["job", "processor"], json!([]))?,
                stored("hooks", &["plugin"], json!([]))?,
            ],
            ..Default::default()
        })
    };
    // Without the list, the first one stops the start.
    ensure!(with_packages(&config, models()?).await.is_err());
    let mut models = models()?;
    models.aside = Some(vec![broken]);
    let runtime = with_packages(&config, models).await?;
    let mut parts = Parts::new(config, &runtime);
    parts.packages = Some(Arc::new(Hosted(Default::default())));
    let services = Services::build(parts).await?;
    let mut lines = ready(&services).await?;
    lines.sort();
    let expected = [
        "plugin Entry of hooks is left out, see the log",
        "the code of other is set aside, see the log",
        "the package broken is set aside, see the log",
        "the package needy is set aside, see the log",
    ];
    assert_eq!(lines, expected);
    let token = sign_in(&services).await?;
    let answer = graphql(&services, &token, "{notes}").await?;
    assert_eq!(answer, json!({"notes":"from an isolate"}));
    ensure!(names(&services).contains("notes/clean"));
    services.close().await?;
    runtime.close().await
}

#[tokio::test]
async fn a_connected_drive_arrives_in_passes_of_the_host() -> Result<()> {
    let mut office = Config::default();
    office.node.memory = true;
    office.node.examples = true;
    office.server.port = 0;
    let office = Switchboard::start(office).await?;
    let client = &office.app.runtime.client;
    let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let note = client.drive(&drive);
    let note = note.create(ph_examples::SPRINT, "First", None).await?.key();

    let mut config = config();
    config.server.inspection_admin = true;
    config.mcp = Some(ph_switchboard::mcp::Options {
        allow_writes: Some(true),
        ..Default::default()
    });
    let runtime = runtime(&config).await?;
    let services = Services::build(Parts::new(config, &runtime)).await?;
    let token = sign_in(&services).await?;
    let before = names(&services);
    let mut news = services.news().listen();
    let link = format!("{}/d/{}", office.url(), drive.document_id);
    let call = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"addRemoteDrive","arguments":{"url":link}}});
    let connected = post(&services, "/mcp", &token, call).await?;
    ensure!(connected["result"]["isError"] != true, "{connected}");
    ensure!(news.has_changed()?);
    news.mark_unchanged();
    assert_eq!(names(&services).len(), before.len() + 1);
    let read = runtime.client.read();
    for _ in 0..200 {
        work(&services).await?;
        if read.get(&note).await?.is_some() {
            break;
        }
    }
    let copy = read
        .get(&note)
        .await?
        .context("the document did not arrive")?;
    assert_eq!(copy.header.name, "First");

    let end = format!(
        r#"mutation{{syncDisconnectRemoteDrive(driveId:"{}")}}"#,
        drive.document_id
    );
    graphql(&services, &token, &end).await?;
    ensure!(news.has_changed()?);
    assert_eq!(names(&services), before);
    services.close().await?;
    runtime.close().await?;
    office.stop().await
}

/// A host whose program ended itself.
struct Ended;
#[async_trait::async_trait]
impl ph_sdk::reactor::Restarts for Ended {
    fn last(&self) -> ph_sdk::reactor::Ending {
        ph_sdk::reactor::Ending::Crash {
            reason: "the model panicked".into(),
            work: Some("duty lab/broken".into()),
        }
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    fn runs(&self, _: Option<&str>) {}
}
#[tokio::test]
async fn an_operator_reads_what_ended_the_server() -> Result<()> {
    const QUERY: &str = "{ inspection { crashes {
        careful starts setAside { kind name documentId reason at }
    } } }";
    let store = Arc::new(MemoryStore::default());
    for start in 1..=4 {
        let config = config();
        let (key, node) = (AppKey::generate(), config.node.clone());
        let parts = ph_runtime::Parts::in_store(store.clone(), key, None, Default::default(), node);
        let mut parts = parts.await?;
        parts.restarts = Some(Arc::new(Ended));
        let runtime = Runtime::assemble(parts).await?;
        let services = Services::build(Parts::new(config, &runtime)).await?;
        let (status, ready) = get(&services, "/ready").await?;
        assert_eq!(status, 200);
        assert_eq!(ready.contains("one job at a time"), start > 1, "{ready}");
        let token = sign_in(&services).await?;
        let found = graphql(&services, &token, QUERY).await?;
        let crashes = &found["inspection"]["crashes"];
        assert_eq!(crashes["careful"], start > 1);
        assert_eq!(crashes["starts"], start);
        if start == 4 {
            let aside = &crashes["setAside"][0];
            assert_eq!(aside["name"], "lab/broken");
            assert_eq!(aside["reason"], "the model panicked");
        }
        // The program ends in the middle of this one.
        let pass = std::future::pending::<()>();
        let pass = runtime.reactor().watch_duty("lab/broken", pass);
        assert!(pass.now_or_never().is_none());
    }
    // A crash of a native server ends only one task, so nobody counts.
    let config = config();
    let runtime = runtime(&config).await?;
    let services = Services::build(Parts::new(config, &runtime)).await?;
    let token = sign_in(&services).await?;
    let found = graphql(&services, &token, QUERY).await?;
    assert!(found["inspection"]["crashes"].is_null());
    Ok(())
}

/// A storage of the host that can be away.
struct Storage {
    folder: Folder,
    away: AtomicBool,
}
impl Storage {
    fn there(&self) -> Result<&Folder> {
        ensure!(!self.away.load(SeqCst), "the storage is away");
        Ok(&self.folder)
    }
    async fn count(&self) -> Result<usize> {
        Ok(self.folder.list(None).await?.files.len())
    }
}
#[async_trait::async_trait]
impl PackageFiles for Storage {
    async fn read(&self, sha256: &str) -> Result<Option<Vec<u8>>> {
        self.there()?.read(sha256).await
    }
    async fn write(&self, sha256: &str, bytes: Vec<u8>) -> Result<()> {
        self.there()?.write(sha256, bytes).await
    }
    async fn remove(&self, sha256: &str) -> Result<()> {
        self.there()?.remove(sha256).await
    }
    async fn list(&self, after: Option<String>) -> Result<StoredFiles> {
        self.there()?.list(after).await
    }
}
/// The next start of a server that takes uploads.
async fn start_with(
    store: &Arc<impl Store + 'static>,
    storage: Option<&Arc<Storage>>,
) -> Result<(Runtime, Embedded)> {
    start_code(store, storage, Default::default()).await
}
async fn start_code(
    store: &Arc<impl Store + 'static>,
    storage: Option<&Arc<Storage>>,
    code: Arc<InProcess>,
) -> Result<(Runtime, Embedded)> {
    let config = config();
    let models = Models {
        aside: Some(vec![]),
        files: storage.map(|storage| storage.clone() as _),
        ..Default::default()
    };
    let (key, node) = (AppKey::generate(), config.node.clone());
    let parts = ph_runtime::Parts::with_models(store.clone(), key, None, models, node).await?;
    let runtime = Runtime::assemble(parts).await?;
    let mut parts = Parts::new(config, &runtime);
    parts.packages = Some(Arc::new(Hosted(code)));
    let services = Services::build(parts).await?;
    Ok((runtime, services))
}
/// The digest and the archive of a package.
fn packed(name: &str, kinds: &[&str]) -> Result<(String, Vec<u8>)> {
    let mut archive = vec![];
    let digest = bundle::write(&stored(name, kinds, json!([]))?, &mut archive)?;
    Ok((digest, archive))
}
async fn upload(
    services: &Embedded,
    token: Option<&str>,
    digest: &str,
    archive: &[u8],
) -> Result<(u16, String)> {
    let mut request = Request::put(format!("/operator/packages/{digest}"));
    request = request.header("host", "localhost");
    if let Some(token) = token {
        request = request.header("authorization", token);
    }
    // The bytes come in blocks, as over a network.
    let blocks: Vec<_> = archive.chunks(700).map(<[u8]>::to_vec).collect();
    let blocks = futures::stream::iter(blocks.into_iter().map(Ok::<_, std::io::Error>));
    let (status, text) = send(services, request.body(Body::from_stream(blocks))?).await?;
    Ok((status.as_u16(), text))
}

#[tokio::test]
async fn an_update_that_fails_after_a_lost_answer_is_an_error() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let storage = Arc::new(Storage {
        folder: Folder::new(folder.path().join("packages")),
        away: AtomicBool::new(false),
    });
    let store = Outage::new();
    let (runtime, services) = start_with(&store, Some(&storage)).await?;
    let token = sign_in(&services).await?;
    let (first, archive) = packed("notes", &["subgraph"])?;
    let (status, text) = upload(&services, Some(&token), &first, &archive).await?;
    assert_eq!(status, 200, "{text}");
    store.leaves.store(true, SeqCst);
    store.lose("runtime.packages");
    ensure!(graphql(&services, &token, INSTALL).await.is_err());
    store.heal();
    graphql(&services, &token, INSTALL).await?;

    let (second, archive) = packed("notes", &["subgraph", "job"])?;
    let (status, text) = upload(&services, Some(&token), &second, &archive).await?;
    assert_eq!(status, 200, "{text}");
    storage.remove(&second).await?;
    let answer = graphql(&services, &token, INSTALL).await;
    ensure!(answer.is_err(), "the first version again: {answer:?}");
    services.close().await?;
    runtime.close().await
}

#[tokio::test]
async fn a_start_that_fails_too_late_changes_nothing() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let storage = Arc::new(Storage {
        folder: Folder::new(folder.path().join("packages")),
        away: AtomicBool::new(false),
    });
    let store = Arc::new(MemoryStore::default());
    let (runtime, services) = start_with(&store, Some(&storage)).await?;
    let token = sign_in(&services).await?;
    let (digest, archive) = packed("notes", &["job"])?;
    let (status, text) = upload(&services, Some(&token), &digest, &archive).await?;
    assert_eq!(status, 200, "{text}");
    graphql(&services, &token, INSTALL).await?;
    services.close().await?;
    runtime.close().await?;

    let code = Arc::new(InProcess::default());
    for count in [&code.early, &code.held, &code.failing] {
        count.store(1, SeqCst);
    }
    let (runtime, services) = start_code(&store, Some(&storage), code.clone()).await?;
    let token = sign_in(&services).await?;
    let start = start_of(&services, "notes")?;
    let budget = Budget::new(1, 1);
    // An administrator removes the package before its code has failed.
    let removed = async {
        code.holds.notified().await;
        let remove = r#"mutation{Packages{uninstallPackage(name:"notes")}}"#;
        let removed = graphql(&services, &token, remove).await;
        code.release.notify_one();
        removed
    };
    let (started, removed) = tokio::join!(start.pass(&budget), removed);
    removed?;
    assert_eq!(started?, Next::Change(None));
    ensure!(ready(&services).await?.is_empty());
    services.close().await?;
    runtime.close().await
}

#[tokio::test]
async fn an_administrator_uploads_a_package() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let storage = Arc::new(Storage {
        folder: Folder::new(folder.path().join("packages")),
        away: AtomicBool::new(false),
    });
    let store = Arc::new(MemoryStore::default());
    let (runtime, services) = start_with(&store, Some(&storage)).await?;
    let token = sign_in(&services).await?;
    let (digest, archive) = packed("notes", &["subgraph", "job"])?;

    // Nothing of a refused upload stays.
    let stranger = "0x00000000000000000000000000000000000000bb";
    let stranger = sign_in_as(&services, stranger).await?;
    let (hooks, needs_node) = packed("hooks", &["plugin"])?;
    let mut changed = archive.clone();
    let last = changed
        .iter()
        .rposition(|byte| *byte != 0)
        .context("byte")?;
    changed[last] ^= 1;
    let half = &archive[..archive.len() / 2];
    for (token, digest, archive, status, reason) in [
        (None, &digest, &archive[..], 403, "FORBIDDEN"),
        (Some(&stranger), &digest, &archive, 403, "FORBIDDEN"),
        (
            Some(&"Bearer x".into()),
            &digest,
            &archive,
            401,
            "UNAUTHENTICATED",
        ),
        (
            Some(&token),
            &digest,
            &changed,
            400,
            "digest mismatch for entry.js",
        ),
        (Some(&token), &digest, half, 400, "the archive ended early"),
        (
            Some(&token),
            &hooks,
            &archive,
            400,
            "digest mismatch for powerhouse.json",
        ),
        (
            Some(&token),
            &hooks,
            &needs_node,
            400,
            "PackageNeedsNodeError",
        ),
    ] {
        let token = token.map(String::as_str);
        let (found, text) = upload(&services, token, digest, archive).await?;
        ensure!(found == status && text.contains(reason), "{found}: {text}");
        assert_eq!(storage.count().await?, 0, "{reason}");
    }
    let error = graphql(&services, &token, INSTALL).await.err();
    let error = error.context("nothing was uploaded")?.to_string();
    ensure!(
        error.contains("PackageNotApprovedError: nobody uploaded"),
        "{error}"
    );

    let (status, text) = upload(&services, Some(&token), &digest, &archive).await?;
    ensure!(status == 200 && text.contains(&digest), "{status}: {text}");
    assert_eq!(storage.count().await?, 2);
    // An upload starts nothing, and neither does a restart after it.
    services.close().await?;
    runtime.close().await?;
    let (runtime, services) = start_with(&store, Some(&storage)).await?;
    let token = sign_in(&services).await?;
    ensure!(graphql(&services, &token, "{notes}").await.is_err());
    graphql(&services, &token, INSTALL).await?;
    let answer = graphql(&services, &token, "{notes}").await?;
    assert_eq!(answer, json!({"notes":"from an isolate"}));
    let again = graphql(&services, &token, INSTALL).await.err();
    let again = again.context("it is installed")?.to_string();
    ensure!(again.contains("PackageAlreadyInstalledError"), "{again}");
    // Another package, whose files get lost.
    let (lost, archive) = packed("lost", &["job"])?;
    let (status, text) = upload(&services, Some(&token), &lost, &archive).await?;
    assert_eq!(status, 200, "{text}");
    graphql(&services, &token, &INSTALL.replace("notes", "lost")).await?;
    storage.remove(&lost).await?;
    services.close().await?;
    runtime.close().await?;

    // Without its files the server still starts, and knows the package.
    let aside = ["lost", "notes"];
    let aside = aside.map(|name| format!("the package {name} is set aside, see the log"));
    let (runtime, services) = start_with(&store, None).await?;
    assert_eq!(ready(&services).await?, aside);
    let (status, _) = upload(&services, None, &digest, &archive).await?;
    assert_eq!(status, 404);
    services.close().await?;
    runtime.close().await?;
    storage.away.store(true, SeqCst);
    let (runtime, services) = start_with(&store, Some(&storage)).await?;
    let token = sign_in(&services).await?;
    assert_eq!(ready(&services).await?, aside);
    let repair = services.duties().into_iter();
    let mut repair = repair.filter(|duty| duty.name() == "powerhouse/packages/aside");
    let repair = repair.next().context("the work that tries it again")?;
    ensure!(repair.pass(&Budget::new(1, 1)).await.is_err());
    storage.away.store(false, SeqCst);
    // The lost one does not hold up the others.
    let error = repair.pass(&Budget::new(1, 1)).await.err();
    let error = format!("{:#}", error.context("a package is lost")?);
    ensure!(error.contains("the package lost"), "{error}");
    assert_eq!(ready(&services).await?, aside[..1]);
    let remove = r#"mutation{Packages{uninstallPackage(name:"lost")}}"#;
    graphql(&services, &token, remove).await?;
    repair.pass(&Budget::new(1, 1)).await?;
    ensure!(ready(&services).await?.is_empty());
    let answer = graphql(&services, &token, "{notes}").await?;
    assert_eq!(answer, json!({"notes":"from an isolate"}));

    // A new version replaces the old one while the server runs.
    let (next, archive) = packed("notes", &["subgraph"])?;
    let (status, text) = upload(&services, Some(&token), &next, &archive).await?;
    assert_eq!(status, 200, "{text}");
    ensure!(names(&services).contains("notes/clean"));
    graphql(&services, &token, INSTALL).await?;
    ensure!(!names(&services).contains("notes/clean"));
    let remove = r#"mutation{Packages{uninstallPackage(name:"notes")}}"#;
    graphql(&services, &token, remove).await?;
    ensure!(graphql(&services, &token, "{notes}").await.is_err());
    services.close().await?;
    runtime.close().await
}

/// A host whose program ends often keeps the counters itself.
#[tokio::test]
async fn the_counters_go_on_and_the_host_learns_the_route() -> Result<()> {
    const TOKEN: &str = "a-token-that-only-the-scraper-has";
    let mut config = config();
    config.telemetry = Some(Default::default());
    let runtime = runtime(&config).await?;
    let refused = Services::build(Parts::new(config.clone(), &runtime)).await;
    let refused = refused.err().context("nobody sends the telemetry")?;
    ensure!(refused.to_string().contains("telemetry"), "{refused}");

    let size = || Number {
        name: "powerhouse_database_size_bytes",
        help: "The size",
        counts: false,
        value: 5.,
    };
    let mut totals = None;
    for round in 1..3 {
        let reports = Reports::open(&config, move || vec![size()])?;
        if let Some(totals) = &totals {
            reports.restore(totals);
        }
        let mut parts = Parts::new(config.clone(), &runtime);
        parts.variables = variables(&[("PH_METRICS_TOKEN", TOKEN.into())]);
        parts.reports = Some(reports.clone());
        parts.notice = Some(Arc::new(|| async { Some("nearly full".into()) }.boxed()));
        let services = Services::build(parts).await?;
        let (_, ready) = get(&services, "/ready").await?;
        ensure!(ready.ends_with("\nnearly full"), "{ready}");
        for (path, route) in [
            ("/health", Some("/health")),
            ("/attachments/a-secret", None),
            ("/a-secret", None),
        ] {
            let request = Request::get(path).body(Body::empty())?;
            let answer = services.router().oneshot(request).await?;
            let found = answer.extensions().get::<Route>().map(Route::pattern);
            ensure!(found == route, "{path}: {found:?}");
        }
        ensure!(reports.telemetry_waits().is_some(), "the requests are news");
        let request = Request::get("/metrics").header("authorization", format!("Bearer {TOKEN}"));
        let (status, text) = send(&services, request.body(Body::empty())?).await?;
        ensure!(status == StatusCode::OK, "{status}: {text}");
        for line in [
            format!("powerhouse_http_requests_total {}", round * 5),
            "powerhouse_database_size_bytes 5.0".into(),
        ] {
            ensure!(text.lines().any(|one| one == line), "{line}: {text}");
        }
        totals = reports.totals();
        services.close().await?;
    }
    Ok(())
}
