//! The document commands on a running server. They use its GraphQL API, so its
//! policy and its key apply, and no local store is open.
use crate::{Command, Document as Task, Drive, batch, shared::Shared};
use anyhow::{Context, Result, bail, ensure};
use ph_http::Url;
use ph_remote::{Client, Document, DocumentKey, Filter, Graphql, Parent, Propagation, drive};
use ph_sync_graphql::Refused;
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};

const PAGE: u32 = 100;

/// A server that the caller named, and the token for it.
pub struct Server {
    base: Url,
    /// The value of the Authorization header. Never print it.
    authorization: Option<String>,
}

const PLAIN: &str = "use an https address in `--url`. Plain http works only on this computer, such as http://localhost:4001";

impl Server {
    pub fn selected(shared: &Shared) -> Result<Option<Self>> {
        let Some(url) = &shared.server_url else {
            return Ok(None);
        };
        Self::new(url, shared.server_token_env.as_deref()).map(Some)
    }
    pub fn for_mcp(shared: &Shared) -> Result<Self> {
        Self::selected(shared)?.context("name the running server with `--url`, such as `ph-rs mcp --url http://localhost:4001`. For a store that no server uses, run `ph-mcp`")
    }
    pub fn new(url: &str, token_env: Option<&str>) -> Result<Self> {
        Self::with_token(url, token_env, "--token-env")
    }
    /// `option` is the one of the command that names the variable.
    pub fn with_token(url: &str, token_env: Option<&str>, option: &str) -> Result<Self> {
        let peer = Graphql::for_peer(url, true).context("`--url` needs the address of a server")?;
        ensure!(!peer.is_insecure(), PLAIN);
        let mut base = Url::parse(peer.endpoint())?;
        // People copy the address of an endpoint too.
        let path = base.path().trim_end_matches('/');
        let ends = ["/graphql/r", "/graphql", "/mcp"];
        let path = ends.iter().find_map(|end| path.strip_suffix(end));
        let path = path.unwrap_or(base.path()).trim_end_matches('/').to_owned();
        base.set_path(&path);
        let authorization = token_env.map(|name| token(name, option)).transpose()?;
        Ok(Self {
            base,
            authorization,
        })
    }
    pub fn endpoint(&self, path: &str) -> Url {
        let mut url = self.base.clone();
        url.set_path(&format!("{}{path}", self.base.path().trim_end_matches('/')));
        url
    }
    /// Its address, for the operator.
    pub fn name(&self) -> &str {
        self.base.as_str()
    }
    pub fn mcp(&self) -> Url {
        self.endpoint("/mcp")
    }
    pub fn authorization(&self) -> Option<&str> {
        self.authorization.as_deref()
    }
    fn client(&self) -> Result<Client> {
        let url = self.endpoint("/graphql/r");
        let peer = Graphql::with_timeout(url.as_str(), Duration::from_secs(60))?;
        Ok(match self.authorization.clone() {
            Some(value) => peer.authenticated(move || Ok(value.clone())),
            None => peer,
        }
        .into())
    }
    /// A client for the other endpoints. It follows no redirect, because the
    /// token is only for this address.
    pub fn http(&self) -> Result<reqwest::ClientBuilder> {
        ph_http::use_ring();
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(300))
            .pool_idle_timeout(ph_http::IDLE)
            .redirect(reqwest::redirect::Policy::none());
        // A proxy from the environment would get the token in plain text.
        Ok(match ph_sync_graphql::is_loopback(&self.base) {
            true => client.no_proxy(),
            false => client,
        })
    }
    /// Ask the graph that changes the accepted credentials.
    pub async fn identity(&self, call: &str, variables: Value, field: &str) -> Result<Value> {
        let token = self.authorization.clone();
        let token = token.context("name the variable with the token of an administrator with `--token-env`. `ph-rs access-token` prints a token")?;
        let endpoint = self.endpoint("/graphql/identity-admin");
        let client = Graphql::with_timeout(endpoint.as_str(), Duration::from_secs(60))?
            .authenticated(move || Ok(token.clone()));
        let answer = client.request(call, variables, field).await;
        answer.map_err(|error: anyhow::Error| {
            let Some(refused) = error.downcast_ref::<Refused>() else {
                return error;
            };
            let advice = match (refused.code.as_deref(), refused.status) {
                (Some("FORBIDDEN"), _) => "the account must be one of the administrators of the server",
                (Some("UNAUTHENTICATED"), _) | (_, 401) => "the server refused the token",
                (_, 404) => "this server does not keep its own list of credentials in the store. For one with files, run the command in its folder without `--url`",
                _ => return error,
            };
            error.context(advice)
        })
    }
    /// The graph with the levers of an administrator.
    pub fn admin(&self) -> Result<Admin> {
        self.admin_with(self.authorization.clone())
    }
    pub fn admin_with(&self, authorization: Option<String>) -> Result<Admin> {
        let missing = "the server does not serve this. Set server.inspectionAdmin or INSPECTION_ADMIN_ENABLED to true";
        self.graph("/graphql/inspection-admin", authorization, missing)
    }
    /// The graph that shows the parts of the server.
    pub fn inspection(&self) -> Result<Admin> {
        let missing =
            "the server does not serve this. Set server.inspection or INSPECTION_ENABLED to true";
        self.graph("/graphql/inspection", self.authorization.clone(), missing)
    }
    fn graph(
        &self,
        path: &str,
        authorization: Option<String>,
        missing: &'static str,
    ) -> Result<Admin> {
        let endpoint = self.endpoint(path);
        let client = Graphql::with_timeout(endpoint.as_str(), Duration::from_secs(60))?;
        let client = client.with_reasons();
        Ok(Admin {
            token: authorization.is_some(),
            client: match authorization {
                Some(value) => client.authenticated(move || Ok(value.clone())),
                None => client,
            },
            missing,
        })
    }
    /// What the caller can do about a refusal of the server.
    pub fn advice(&self, status: u16) -> Option<&'static str> {
        match status {
            401 | 403 if self.authorization.is_some() => Some(
                "the server refused the token in the variable of `--token-env`. It can have ended, or its account has no permission",
            ),
            401 | 403 => Some(
                "the server needs a token. Put one in an environment variable, and add `--token-env` with the name of that variable. `ph-rs access-token` prints a token",
            ),
            404 => {
                Some("this address has no such endpoint. Give `--url` the address of the server")
            }
            300..=399 => Some(
                "the server sent a redirect. No command follows it, because the token is only for the address in `--url`. Use the final address",
            ),
            _ => None,
        }
    }
}

/// A graph that only an administrator can use.
pub struct Admin {
    client: Graphql,
    token: bool,
    /// What to do if the server does not have the graph.
    missing: &'static str,
}
impl Admin {
    pub async fn ask(
        &self,
        operation: &str,
        field: &str,
        call: &str,
        answer: &str,
    ) -> Result<Value> {
        let document = format!("{operation} {{ {field}{call} {answer} }}");
        self.send(&document, json!({}), field).await
    }
    pub async fn send(&self, document: &str, variables: Value, field: &str) -> Result<Value> {
        let answer = self.client.request(document, variables, field).await;
        answer.map_err(|error: anyhow::Error| {
            let Some(refused) = error.downcast_ref::<Refused>() else {
                return error.context("no answer from the server. Is the address in `--url` right?");
            };
            let code = refused.code.as_deref();
            let advice = match (code, refused.status) {
                (Some("FORBIDDEN" | "UNAUTHENTICATED"), _) | (_, 401) if !self.token => {
                    "the server needs the token of an administrator. Put one in an environment variable, and add `--token-env` with the name of that variable. `ph-rs access-token` prints a token"
                }
                (Some("FORBIDDEN"), _) => "the account must be one of the administrators of the server",
                (Some("UNAUTHENTICATED"), _) | (_, 401) => "the server refused the token",
                (_, 404) | (Some("GRAPHQL_VALIDATION_FAILED"), _) => self.missing,
                _ => return error,
            };
            error.context(advice)
        })
    }
}

/// Never repeat the argument in an error. It can be the token itself.
fn token(variable: &str, option: &str) -> Result<String> {
    let mut letters = variable.bytes();
    ensure!(
        letters
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
            && letters.all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        "`{option}` takes the name of an environment variable, not a token"
    );
    let value = std::env::var(variable)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .with_context(|| format!("the environment variable that `{option}` names has no value"))?;
    let value = value.trim();
    let scheme = value.get(..7).filter(|s| s.eq_ignore_ascii_case("bearer "));
    let token = scheme.map_or(value, |_| value[7..].trim());
    ensure!(
        !token.is_empty() && token.bytes().all(|c| c.is_ascii_graphic()),
        "the environment variable that `{option}` names has no valid token"
    );
    Ok(format!("Bearer {token}"))
}

fn header(doc: &Document, branch: &str) -> Value {
    let revision = doc.revisions_list.iter();
    let revision = revision.map(|r| (r.scope.clone(), json!(r.revision)));
    json!({
        "id": doc.id,
        "documentType": doc.document_type,
        "branch": branch,
        "name": doc.name,
        "slug": doc.slug,
        "meta": doc.meta,
        "protocolVersions": doc.protocol_versions,
        "createdAtUtcIso": doc.created_at_utc_iso,
        "lastModifiedAtUtcIso": doc.last_modified_at_utc_iso,
        "revision": revision.collect::<serde_json::Map<_, _>>(),
    })
}

/// Refuses what only a local store can do.
pub fn check(command: &Command, branch: &str) -> Result<()> {
    let options: &[(bool, &str)] = match command {
        Command::Document(Task::Create {
            protected, version, ..
        }) => &[
            (*protected, "--protected"),
            (version.is_some(), "--version"),
        ],
        Command::Document(Task::List { deleted, .. }) => &[(*deleted, "--deleted")],
        Command::Document(Task::Apply { group, .. }) => &[(*group, "--group")],
        Command::Document(Task::History { effective, .. }) => &[(*effective, "--effective")],
        Command::Document(Task::Delete {
            cascade_files,
            keep_slug,
            ..
        }) => &[
            (*cascade_files, "--cascade-files"),
            (*keep_slug, "--keep-slug"),
        ],
        Command::Drive(Drive::Create { protected, .. }) => &[(*protected, "--protected")],
        Command::Drive(Drive::Remove { delete_files, .. }) => &[(*delete_files, "--delete-files")],
        Command::Drive(Drive::Copy { .. }) => &[(true, "drive copy")],
        Command::Doctor { attachments } => &[(*attachments, "--attachments")],
        Command::Rebuild
        | Command::Compact
        | Command::Processors(_)
        | Command::Workflow(_)
        | Command::Drive(_)
        | Command::Document(Task::Get { .. })
        | Command::Document(Task::Undo { .. })
        | Command::Document(Task::Redo { .. })
        | Command::Document(Task::Upgrade { .. })
        | Command::Document(Task::Rename { .. }) => &[],
        _ => &[(true, "this command")],
    };
    if let Some((_, name)) = options.iter().find(|(used, _)| *used) {
        bail!("`{name}` needs the local store, so it cannot be used with `--url`");
    }
    let main = matches!(
        command,
        Command::Document(Task::Create { .. })
            | Command::Document(Task::Delete { .. })
            | Command::Drive(_)
    );
    ensure!(
        !main || branch == "main",
        "this command uses only the branch main with `--url`"
    );
    Ok(())
}

pub async fn run(server: &Server, command: Command, branch: &str) -> Result<Value> {
    check(&command, branch)?;
    let error = match change(&server.client()?, command, branch).await {
        Ok(value) => return Ok(value),
        Err(error) => error,
    };
    if let Some(refused) = error.downcast_ref::<Refused>() {
        let status = match refused.code.as_deref() {
            Some("UNAUTHENTICATED") => 401,
            Some("FORBIDDEN") => 403,
            _ => refused.status,
        };
        return Err(match server.advice(status) {
            Some(advice) => error.context(advice),
            None => error,
        });
    }
    if let Some(ph_http::Error::Unreachable(..)) = error.downcast_ref() {
        return Err(error.context(format!("no server answers at {}", server.base)));
    }
    Err(error)
}

async fn change(client: &Client, command: Command, branch: &str) -> Result<Value> {
    let key = |id: &str| DocumentKey::new(id, branch);
    let writer = client.writer();
    let doc = match command {
        Command::Document(Task::Create {
            model,
            name,
            drive,
            folder,
            ..
        }) => match drive {
            Some(drive) => {
                let drive = writer.drive(&drive);
                drive.create(&model, &name, folder.as_deref()).await?
            }
            None => create(client, &model, &name).await?,
        },
        Command::Drive(command) => {
            return drive_command(client, command).await;
        }
        Command::Document(Task::Get { id }) => client.get(&key(&id)).await?,
        Command::Document(Task::List { model, parent, .. }) => {
            // A server refuses a search without a type and a parent.
            let searches = match (model, &parent) {
                (None, None) => types(client).await?.into_iter().map(Some).collect(),
                (model, _) => vec![model],
            };
            let mut documents = vec![];
            for model in searches {
                let (model, parent) = (model.as_deref(), parent.as_deref());
                let mut cursor = String::new();
                loop {
                    let page = client.find(model, parent, branch, &cursor, PAGE).await?;
                    documents.extend(page.items.iter().map(|doc| header(doc, branch)));
                    let Some(next) = page.next(&cursor)?.map(str::to_owned) else {
                        break;
                    };
                    cursor = next;
                }
            }
            return Ok(json!(documents));
        }
        Command::Document(Task::Apply {
            id,
            kind,
            input,
            scope,
            actions,
            ..
        }) => {
            let actions = batch(kind, input, &scope, actions)?;
            writer.execute(&key(&id), actions).await?
        }
        Command::Document(Task::Undo { id, scope }) => writer.undo(&key(&id), &scope).await?,
        Command::Document(Task::Redo { id, scope }) => writer.redo(&key(&id), &scope).await?,
        Command::Document(Task::History { id, scope, .. }) => {
            let filter = Filter {
                scopes: scope.map(|scope| vec![scope]),
                ..Default::default()
            };
            let mut operations = vec![];
            let mut cursor = String::new();
            loop {
                let page = client.operations(&key(&id), &filter, &cursor, PAGE).await?;
                let next = page.next(&cursor)?.map(str::to_owned);
                operations.extend(page.items);
                let Some(next) = next else {
                    return Ok(json!(operations));
                };
                cursor = next;
            }
        }
        Command::Document(Task::Upgrade { id, version }) => {
            let options = Default::default();
            writer.upgrade(&key(&id), version, options).await?
        }
        Command::Document(Task::Rename { id, name }) => writer.rename(&key(&id), &name).await?,
        Command::Document(Task::Delete { id, cascade, .. }) => {
            let mode = if cascade {
                Propagation::Cascade
            } else {
                Propagation::Orphan
            };
            return Ok(json!({"deleted":client.delete(&id, mode).await?}));
        }
        _ => bail!("this command needs the local store"),
    };
    Ok(json!({"header":header(&doc, branch),"state":doc.state}))
}

/// The document types of the server. It lists each version of a type.
async fn types(client: &Client) -> Result<BTreeSet<String>> {
    let mut types = BTreeSet::new();
    let mut cursor = String::new();
    loop {
        let page = client.models(None, &cursor, PAGE).await?;
        let next = page.next(&cursor)?.map(str::to_owned);
        types.extend(page.items.into_iter().map(|model| model.id));
        let Some(next) = next else {
            return Ok(types);
        };
        cursor = next;
    }
}

async fn create(client: &Client, model: &str, name: &str) -> Result<Document> {
    let id = client.create_empty(model, None).await?.id;
    let named = client.writer().rename(&DocumentKey::main(&id), name).await;
    named.with_context(|| format!("document {id} exists, but it did not get its name"))
}

async fn drive_command(client: &Client, command: Drive) -> Result<Value> {
    let drive = |id: &str| client.writer().drive(id);
    Ok(match command {
        Drive::Create { name, .. } => {
            let doc = create(client, drive::DRIVE, &name).await?;
            json!({"header":header(&doc, "main"),"state":doc.state})
        }
        Drive::List { drive: id, folder } => {
            let doc = client.get(&DocumentKey::main(&id)).await?;
            let parent = folder.as_deref().map_or(Parent::Any, Parent::Folder);
            let mut nodes = Vec::<drive::Node>::new();
            let mut cursor = String::new();
            loop {
                let page = client.drive_nodes(&doc.id, parent, None, &cursor, PAGE);
                let page = page.await?;
                nodes.extend(page.results.into_iter().map(Into::into));
                match page.next_cursor.filter(|_| page.has_more) {
                    Some(next) if next != cursor => cursor = next,
                    Some(_) => bail!("the server repeated a page of the drive"),
                    None => break json!(nodes),
                }
            }
        }
        Drive::Mkdir {
            drive: id,
            name,
            parent,
        } => json!(drive(&id).mkdir(&name, parent.as_deref()).await?),
        Drive::Add {
            drive: parent,
            id,
            folder,
        } => json!(drive(&parent).add(&id, folder.as_deref()).await?),
        Drive::Move {
            drive: parent,
            id,
            folder,
        } => json!(drive(&parent).move_node(&id, folder.as_deref()).await?),
        Drive::Rename {
            drive: parent,
            id,
            name,
        } => json!(drive(&parent).rename(&id, &name).await?),
        Drive::Remove {
            drive: parent, id, ..
        } => {
            json!({"removed":drive(&parent).detach(&id).await?})
        }
        Drive::Copy { .. } => bail!("this command needs the local store"),
    })
}
