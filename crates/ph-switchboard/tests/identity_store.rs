//! A server that keeps its account, its owner and the accepted credentials in
//! its store, as on a host without a disk.
use anyhow::{Context, Result, ensure};
use ph_api::Host;
use ph_identity::{Authorization, AuthorizationPolicy, Claims, Credentials, Wallet};
use ph_runtime::{AppKey, IdentityStore, now};
use ph_store::Store;
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Output, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::timeout,
};
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;

/// The names of all files that belong to an identity.
const FILES: [&str; 5] = [
    "app-key",
    "credentials.json",
    "member.json",
    "owner.json",
    "offline-credentials.json",
];

struct Account {
    key: AppKey,
    address: String,
    credential: Value,
}
impl Account {
    fn new() -> Result<Self> {
        let folder = tempfile::tempdir()?;
        let wallet = Wallet::create(folder.path().join("wallet.json"), "password")?;
        let key = AppKey::generate();
        Ok(Self {
            credential: wallet.delegate(key.did(), "test", 1, 7)?,
            address: wallet.address(),
            key,
        })
    }
    fn bearer(&self) -> Result<String> {
        let (address, now) = (&self.address, now());
        Ok(self.key.bearer(address, "eip155", 1, now, 3600, None)?)
    }
    /// What the server answers on this route.
    async fn ask(&self, url: &str, route: &str, body: Value) -> Result<(u16, Value)> {
        let request = reqwest::Client::new()
            .post(format!("{url}/graphql{route}"))
            .header("authorization", self.bearer()?)
            .json(&body);
        let response = request.send().await?;
        let status = response.status().as_u16();
        Ok((status, response.json().await.unwrap_or_default()))
    }
    async fn status(&self, url: &str) -> Result<u16> {
        Ok(self.ask(url, "", json!({"query":"{__typename}"})).await?.0)
    }
    async fn administer(&self, url: &str, query: &str, variables: Value) -> Result<Value> {
        let body = json!({"query":query,"variables":variables});
        Ok(self.ask(url, "/identity-admin", body).await?.1)
    }
    async fn grant(&self, url: &str, other: &Self) -> Result<Value> {
        let query = "mutation($c:JSONObject!){identityGrantCredential(credential:$c){address appDid chainId expiresAt}}";
        self.administer(url, query, json!({"c":other.credential}))
            .await
    }
    async fn revoke(&self, url: &str, other: &Self) -> Result<Value> {
        let query =
            "mutation($a:String!,$d:String!){identityRevokeCredential(address:$a,appDid:$d)}";
        let named = json!({"a":other.address,"d":other.key.did()});
        self.administer(url, query, named).await
    }
}

fn config(folder: &Path, admin: &Account) -> Config {
    let mut config = Config::default();
    config.node.data_dir = folder.into();
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    config.authorization.admins = vec![admin.address.clone()];
    config.authorization.require_authenticated_caller = true;
    config
}
/// The names of all files in a folder and its folders.
fn names(folder: &Path) -> Result<Vec<String>> {
    let mut found = vec![];
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        match entry.file_type()?.is_dir() {
            true => found.extend(names(&entry.path())?),
            false => found.push(entry.file_name().to_string_lossy().into_owned()),
        }
    }
    Ok(found)
}

#[tokio::test]
async fn an_administrator_changes_the_credentials_of_a_running_server() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let (admin, other) = (Account::new()?, Account::new()?);
    let mut config = config(folder.path(), &admin);

    // An existing server with files moves to its store.
    let server = Switchboard::start(config.clone()).await?;
    let did = server.app.runtime.key.did().to_owned();
    let files = config.node.credentials()?;
    files.grant_credential(&admin.credential, now())?;
    assert_eq!(admin.status(&server.url()).await?, 200);
    // This graph is only for a store. `ph-rs identity` can change the file.
    let (status, _) = admin
        .ask(
            &server.url(),
            "/identity-admin",
            json!({"query":"{__typename}"}),
        )
        .await?;
    assert_eq!(status, 404);
    server.stop().await?;

    config.node.identity_store = IdentityStore::Store;
    let server = Switchboard::start(config.clone()).await?;
    let url = &server.url();
    assert_eq!(server.app.runtime.key.did(), did);
    assert!(!folder.path().join("credentials.json").exists());
    assert!(folder.path().join("credentials.json.moved").is_file());
    assert_eq!(admin.status(url).await?, 200);
    assert_eq!(other.status(url).await?, 401);

    let granted = admin.grant(url, &other).await?;
    let row = &granted["data"]["identityGrantCredential"];
    assert_eq!(row["appDid"], other.key.did(), "{granted}");
    assert_eq!(other.status(url).await?, 200);
    let list = "{identityCredentials{address appDid}}";
    let list = admin.administer(url, list, json!({})).await?;
    let rows = list["data"]["identityCredentials"].as_array();
    assert_eq!(rows.context("no list")?.len(), 2, "{list}");

    // Only an administrator may read or change them.
    for answer in [
        other.revoke(url, &admin).await?,
        other.grant(url, &other).await?,
        other
            .administer(url, "{identityCredentials{address}}", json!({}))
            .await?,
    ] {
        let code = &answer["errors"][0]["extensions"]["code"];
        assert_eq!(code, "FORBIDDEN", "{answer}");
    }

    // The next request is refused, and a restart does not forget it.
    let revoked = admin.revoke(url, &other).await?;
    assert_eq!(revoked["data"]["identityRevokeCredential"], true);
    assert_eq!(other.status(url).await?, 401);
    server.stop().await?;
    let server = Switchboard::start(config.clone()).await?;
    assert_eq!(other.status(&server.url()).await?, 401);
    assert_eq!(admin.status(&server.url()).await?, 200);
    server.stop().await?;

    // Without the setting, the server must not start as somebody else, or with
    // the old copy of the credentials.
    config.node.identity_store = IdentityStore::File;
    let error = Switchboard::start(config)
        .await
        .err()
        .context("it started")?;
    assert!(
        error.to_string().contains("node.identityStore"),
        "{error:#}"
    );
    Ok(())
}

fn command(folder: &Path, env: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
    let system = ["PATH", "SystemRoot", "TEMP"];
    let system = system.map(|name| Some((name, std::env::var_os(name)?)));
    command
        .current_dir(folder)
        .env_clear()
        .envs(system.into_iter().flatten())
        .env("PH_IDENTITY_STORE", "store")
        .envs(env.iter().copied())
        .args(["--data-dir", "data", "--port", "0"])
        .kill_on_drop(true);
    command
}
async fn start(folder: &Path, env: &[(&str, &str)]) -> Result<(Child, String)> {
    let mut child = command(folder, env).stdout(Stdio::piped()).spawn()?;
    let mut output = BufReader::new(child.stdout.take().context("stdout")?);
    let mut ready = String::new();
    timeout(Duration::from_secs(60), output.read_line(&mut ready)).await??;
    let ready: Value = serde_json::from_str(&ready).context("the server did not start")?;
    Ok((child, ready["url"].as_str().context("url")?.to_owned()))
}
async fn refused(folder: &Path, env: &[(&str, &str)]) -> Result<String> {
    let run = command(folder, env).stdin(Stdio::null()).output();
    let output: Output = timeout(Duration::from_secs(60), run).await??;
    ensure!(!output.status.success(), "it started");
    Ok(String::from_utf8_lossy(&output.stderr).into_owned())
}
fn pair(key: &AppKey) -> (String, String) {
    let mut private = key.public_jwk();
    let secret = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        key.signing_key().to_bytes(),
    );
    private["d"] = json!(secret);
    let pair = json!({"publicKey": key.public_jwk(), "privateKey": private});
    (pair.to_string(), secret)
}

#[tokio::test]
async fn a_server_without_a_disk_leaves_no_identity_in_its_folder() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let own = Account::new()?;
    let (key, secret) = pair(&own.key);
    let account = own.credential.to_string();
    let policy = ("PH_SWITCHBOARD_AUTH_POLICY", "ADMIN_ONLY");
    let admins = ("ADMINS", &*own.address);

    let error = refused(folder.path(), &[policy, admins]).await?;
    assert!(error.contains("PH_RENOWN_PRIVATE_KEY"), "{error}");
    let key = ("PH_RENOWN_PRIVATE_KEY", &*key);
    for broken in [&account[1..], r#"{"private":"text"}"#] {
        let given = ("PH_ACCOUNT_CREDENTIAL", broken);
        let error = refused(folder.path(), &[policy, admins, key, given]).await?;
        assert!(error.contains("PH_ACCOUNT_CREDENTIAL"), "{error}");
        assert!(!error.contains(&broken[..12]), "{error}");
    }
    // The credential of another key does not become the account.
    let other = Account::new()?.credential.to_string();
    let given = ("PH_ACCOUNT_CREDENTIAL", &*other);
    let error = refused(folder.path(), &[policy, admins, key, given]).await?;
    assert!(error.contains("another app key"), "{error}");

    let given = ("PH_ACCOUNT_CREDENTIAL", &*account);
    let (mut child, url) = start(folder.path(), &[policy, admins, key, given]).await?;
    assert_eq!(reqwest::get(format!("{url}/health")).await?.status(), 200);
    child.kill().await?;
    let found = names(folder.path())?;
    assert!(found.iter().any(|name| name.starts_with("reactor.")));
    for name in &found {
        let identity = FILES.iter().any(|own| name.starts_with(own));
        assert!(!identity, "{found:?}");
    }
    // The key is in none of the files either.
    for entry in std::fs::read_dir(folder.path().join("data"))? {
        let path = entry?.path();
        if path.is_file() {
            let bytes = std::fs::read(&path)?;
            let raw = own.key.signing_key().to_bytes();
            let has = |part: &[u8]| bytes.windows(part.len()).any(|found| found == part);
            assert!(!has(secret.as_bytes()) && !has(&raw), "{path:?}");
        }
    }
    Ok(())
}

/// A server that shares only the database with the others.
async fn host(store: Arc<dyn Store>) -> Result<Host> {
    let credentials = Credentials::in_store(store).await?;
    let reactor = ph_sdk::Reactor::memory(Default::default())?;
    let rules = Authorization::new(AuthorizationPolicy::AdminOnly, ["0x1".to_owned()], false);
    Ok(Host::new(reactor, rules, credentials))
}
async fn accepts(host: &Host, account: &Account) -> Result<bool> {
    let identity = host.authenticate_request(Some(&account.bearer()?)).await;
    Ok(match identity {
        Ok(identity) => host.admit(&identity).await.is_ok(),
        Err(_) => false,
    })
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_revocation_counts_on_every_server_of_a_postgres_database() -> Result<()> {
    let pg = support::Cluster::start();
    let folder = tempfile::tempdir()?;
    let (admin, other) = (Account::new()?, Account::new()?);
    let connect = async || anyhow::Ok(Arc::new(ph_store_pg::PgStore::connect(&pg.url()).await?));
    let first = host(connect().await?).await?;
    let second = host(connect().await?).await?;
    let grant = |account: &Account| {
        let credential = account.credential.clone();
        move |all: &Credentials| all.grant_credential(&credential, now())
    };
    first.credentials.change(grant(&admin)).await?;
    first.credentials.change(grant(&other)).await?;
    for host in [&first, &second] {
        assert!(accepts(host, &other).await?);
        assert!(accepts(host, &admin).await?);
    }
    // An open connection keeps its identity, so it asks again too.
    let open = second.authenticate_request(Some(&other.bearer()?)).await?;
    let claims: Claims = open.claims().context("no account")?.clone();
    let revoked = first
        .invalidate_credential(&claims.address, Some(1), Some(&claims.app_key))
        .await?;
    assert_eq!(revoked, 1);
    assert!(second.admit(&open).await.is_err());
    for host in [&first, &second] {
        assert!(!accepts(host, &other).await?);
        assert!(accepts(host, &admin).await?);
    }

    // The same with a complete server, which has the records in memory.
    let (key, _) = pair(&AppKey::generate());
    let url = pg.url();
    let (mut child, address) = start(
        folder.path(),
        &[
            ("PH_REACTOR_DATABASE_URL", &url),
            ("PH_RENOWN_PRIVATE_KEY", &key),
            ("PH_SWITCHBOARD_AUTH_POLICY", "ADMIN_ONLY"),
            ("REQUIRE_AUTHENTICATED_CALLER", "true"),
            ("ADMINS", &admin.address),
        ],
    )
    .await?;
    assert_eq!(other.status(&address).await?, 401);
    admin.grant(&address, &other).await?;
    assert_eq!(other.status(&address).await?, 200);
    assert!(accepts(&second, &other).await?);
    admin.revoke(&address, &other).await?;
    assert_eq!(other.status(&address).await?, 401);
    assert!(!accepts(&second, &other).await?);
    child.kill().await?;
    Ok(())
}
