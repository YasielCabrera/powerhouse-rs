//! Servers with `node.instances` "many" on one PostgreSQL database.
use crate::support::Cluster;
use anyhow::{Context, Result, ensure};
use ph_identity::{Claims, Credentials};
use ph_runtime::{AppKey, IdentityStore, Instances, Role, now};
use ph_store::Store;
use ph_store_pg::PgStore;
use ph_switchboard::{Builder, Config, Switchboard};
use serde_json::{Value, json};
use std::{path::Path, process::Stdio, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::{sleep, timeout},
};

/// The first start of a package reads many npm modules. On a slow disk that
/// alone can take a minute.
pub const LIMIT: Duration = Duration::from_secs(180);
const TOKEN: &str = "a-token-for-the-timer-of-a-platform";
pub const READ: &str = "query($id:String!){document(identifier:$id){document{id state}}}";

pub struct User {
    pub address: &'static str,
    pub key: AppKey,
    pub client: reqwest::Client,
}
impl User {
    pub fn new(address: &'static str) -> Self {
        let (key, client) = (AppKey::generate(), reqwest::Client::new());
        Self {
            address,
            key,
            client,
        }
    }
    pub fn claims(&self) -> Claims {
        Claims {
            address: self.address.into(),
            app_key: self.key.did().into(),
            network_id: "eip155".into(),
            chain_id: 1,
            expires_at: None,
        }
    }
    pub async fn post(&self, url: String, body: Value) -> Result<Value> {
        let bearer = self
            .key
            .bearer(self.address, "eip155", 1, now(), 3600, None)?;
        let request = self.client.post(url).header("authorization", bearer);
        let request = request
            .header("accept", "application/json, text/event-stream")
            .json(&body);
        let reply = timeout(LIMIT, request.send()).await;
        let reply = reply.with_context(|| format!("no answer to {body}"))??;
        Ok(reply.json().await?)
    }
    pub async fn answer(&self, url: &str, query: &str, variables: Value) -> Result<Value> {
        let body = json!({"query":query,"variables":variables});
        self.post(format!("{url}/graphql"), body).await
    }
    pub async fn ask(&self, url: &str, query: &str, variables: Value) -> Result<Value> {
        let mut reply = self.answer(url, query, variables).await?;
        ensure!(reply["errors"].is_null(), "{}", reply["errors"]);
        Ok(reply["data"].take())
    }
    pub async fn create(&self, url: &str, kind: &str) -> Result<String> {
        let query = "mutation($kind:String!){createEmptyDocument(documentType:$kind){id}}";
        let made = self.ask(url, query, json!({"kind":kind})).await?;
        let id = made["createEmptyDocument"]["id"].as_str();
        Ok(id.context("no ID")?.to_owned())
    }
    /// Whether this user can read the document now.
    pub async fn reads(&self, url: &str, id: &str) -> Result<bool> {
        let answer = self.answer(url, READ, json!({"id":id})).await?;
        Ok(answer["data"]["document"]["document"]["id"] == id)
    }
}

/// What all servers of a group share.
pub struct Group {
    // The servers stop before their database.
    pub folder: TempDir,
    pub admin: User,
    pub reader: User,
    pub key: String,
    pub settings: Value,
    pub pg: Cluster,
}
impl Group {
    pub async fn new() -> Result<Self> {
        let (admin, reader) = (
            User::new("0x00000000000000000000000000000000000000a1"),
            User::new("0x00000000000000000000000000000000000000b2"),
        );
        let key = AppKey::generate();
        let mut private = key.public_jwk();
        private["d"] = json!(base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            key.signing_key().to_bytes(),
        ));
        let pair = json!({"publicKey":key.public_jwk(),"privateKey":private});
        let root = dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
        let group = Self {
            // A package needs the npm modules of the checkout.
            folder: tempfile::tempdir_in(root.join("target"))?,
            settings: json!({
                "workflowDocuments": true,
                "attachments": {"enabled": false},
                "server": {"requestSeconds": LIMIT.as_secs()},
                "node": {"examples": true},
                "authorization": {"policy": "DOCUMENT_PERMISSIONS", "protectedByDefault": true,
                    "admins": [admin.address]},
            }),
            admin,
            reader,
            key: pair.to_string(),
            pg: Cluster::start(),
        };
        let credentials = Credentials::in_store(group.store().await?).await?;
        for user in [&group.admin, &group.reader] {
            let claims = user.claims();
            let grant = move |all: &Credentials| all.grant(&claims, None);
            credentials.change(grant).await?;
        }
        Ok(group)
    }
    pub async fn store(&self) -> Result<Arc<dyn Store>> {
        Ok(Arc::new(PgStore::connect(&self.pg.url()).await?))
    }
    pub fn command(&self, place: &str) -> Result<Command> {
        let folder = self.folder.path().join(place);
        std::fs::create_dir_all(&folder)?;
        std::fs::write(folder.join("settings.json"), self.settings.to_string())?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
        let system = ["PATH", "SystemRoot", "TEMP"];
        let system = system.map(|name| Some((name, std::env::var_os(name)?)));
        command
            .current_dir(&folder)
            .env_clear()
            .envs(system.into_iter().flatten())
            .env("PH_REACTOR_DATABASE_URL", self.pg.url())
            .env("PH_INSTANCES", "many")
            .env("PH_IDENTITY_STORE", "store")
            .env("PH_RENOWN_PRIVATE_KEY", &self.key)
            .env("PH_WORKFLOWS_SECRETS_MASTER_KEY", "a".repeat(64))
            .args(["--data-dir", "data", "--port", "0"])
            .args(["--config", "settings.json"])
            .kill_on_drop(true);
        Ok(command)
    }
    /// A started server, and the address from its first line of output.
    pub async fn start_as(&self, place: &str, role: &str) -> Result<(Child, String)> {
        let mut command = self.command(place)?;
        command.env("PH_ROLE", role).env("PH_RUN_DUE_TOKEN", TOKEN);
        Self::started(command).await
    }
    pub async fn started(mut command: Command) -> Result<(Child, String)> {
        let mut child = command.stdout(Stdio::piped()).spawn()?;
        let mut output = BufReader::new(child.stdout.take().context("stdout")?);
        let mut ready = String::new();
        let started = timeout(LIMIT, output.read_line(&mut ready)).await;
        started.context("a server is not ready")??;
        let ready: Value = serde_json::from_str(&ready).context("the server did not start")?;
        let url = ready["url"].as_str().context("url")?.to_owned();
        Ok((child, url))
    }
    /// A server in this process. All of them have the same folder.
    pub async fn inside(&self, role: Role) -> Result<Switchboard> {
        let folder = self.folder.path().join("inside");
        let mut config: Config = serde_json::from_value(self.settings.clone())?;
        config.workflow_documents = false;
        config.server.port = 0;
        config.node.data_dir = folder;
        config.node.instances = Instances::Many;
        config.node.identity_store = IdentityStore::Store;
        config.node.role = role;
        let mut builder = Builder::new(config);
        builder.runtime = builder.runtime.store(self.store().await?);
        Box::pin(builder.start()).await
    }
    /// Call `/operator/run-due` as the timer of a platform does.
    pub async fn run_due(&self, url: &str) -> Result<Value> {
        let request = self.admin.client.post(format!("{url}/operator/run-due"));
        let reply = timeout(LIMIT, request.bearer_auth(TOKEN).send()).await??;
        ensure!(reply.status().is_success(), "{}", reply.text().await?);
        Ok(reply.json().await?)
    }
    /// The answer of `/ready`, which is 200.
    pub async fn ready(&self, url: &str) -> Result<String> {
        let reply = self.admin.client.get(format!("{url}/ready")).send().await?;
        ensure!(reply.status().is_success(), "{}", reply.text().await?);
        Ok(reply.text().await?)
    }
}
pub async fn until<F: Future<Output = Result<bool>>>(
    what: &str,
    mut done: impl FnMut() -> F,
) -> Result<()> {
    let wait = async {
        while !done().await? {
            sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    };
    timeout(LIMIT, wait)
        .await
        .with_context(|| what.to_owned())?
}
