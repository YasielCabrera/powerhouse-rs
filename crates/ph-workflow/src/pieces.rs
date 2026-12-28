//! Approved JavaScript packages providing Powerhouse or Activepieces blocks.
//! Connections, granted Reactor methods and index routes come from the host.
//! Neither a step input nor a package can grant itself a client.
use crate::{
    Action, Builder, Call, Effect, Failure, Limits, Outcome, Result, Retry, RunResponse, Services,
    Step, Value, async_trait, documents::Documents, installed::PieceName, json, redact::Known,
};
use anyhow::{Context, ensure};
use futures::FutureExt;
use ph_api::{Api, RequestContext, WeakApi};
use ph_extensions::{Node, NodeOptions, Output, PackageEntry, PieceCall, PieceProcess};
use ph_sdk::{Subject, reactor::Observation};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
    sync::{Arc, OnceLock},
    time::Duration,
};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Grant {
    /// The connection that the pieces of the workflow can use.
    pub connection_id: Option<String>,
    /// Let the pieces change documents.
    pub write: bool,
    /// The package routes that the pieces can query.
    pub indexes: BTreeSet<String>,
}

#[derive(Clone)]
pub struct Access {
    api: Arc<OnceLock<WeakApi>>,
    /// Set if the workflows of documents also run.
    documents: Arc<OnceLock<Documents>>,
    token: Arc<dyn Fn() -> Result<String> + Send + Sync>,
    grants: Arc<BTreeMap<String, Grant>>,
}
impl Access {
    pub fn new(
        grants: BTreeMap<String, Grant>,
        token: impl Fn() -> Result<String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            api: Default::default(),
            documents: Default::default(),
            token: Arc::new(token),
            grants: Arc::new(grants),
        }
    }
    pub fn attach(&self, api: &Api) -> Result<()> {
        for grant in self.grants.values() {
            for route in &grant.indexes {
                ensure!(
                    !route.is_empty()
                        && !matches!(
                            route.as_str(),
                            "workflow" | "workflow-runtime" | "inspection-admin" | "identity-admin"
                        ),
                    "invalid workflow index route"
                );
                api.schema(route)?;
            }
        }
        ensure!(
            self.api.set(api.downgrade()).is_ok(),
            "workflow host is already bound"
        );
        Ok(())
    }
    /// From now on, documents have the access of their publisher.
    pub(crate) fn run_documents(&self, documents: &Documents) {
        let _ = self.documents.set(documents.clone());
    }
    fn documents(&self, id: &str) -> Option<&Documents> {
        self.documents.get().filter(|docs| docs.covers(id))
    }
    fn grant(&self, id: &str, write: bool) -> Result<&Grant> {
        let g = self
            .grants
            .get(id)
            .context("workflow has no Reactor grant")?;
        ensure!(!write || g.write, "workflow has no Reactor write grant");
        Ok(g)
    }
    /// What the person who edits a workflow document can read. The connection
    /// has to be one that this person can use.
    async fn editing(&self, editing: &crate::Editing<'_>) -> Result<RequestContext> {
        let docs = self.documents.get().context("no workflow documents")?;
        if let Some(id) = editing.connection {
            docs.reactor(editing.person, Some(id), false).await?;
        }
        docs.acting_for(editing.person).await
    }
    /// What a block of this workflow may use, and whether it may write. Only
    /// workflow documents have a connection to look at. Without a person, a
    /// block acts for the publisher of the current version.
    pub(crate) async fn authorize(
        &self,
        id: &str,
        person: Option<&Subject>,
        write: bool,
        connection: Option<&str>,
    ) -> Result<(RequestContext, bool)> {
        if let Some(docs) = self.documents(id) {
            let publisher = || docs.entry(id).map(|entry| entry.publisher.clone());
            let person = person.cloned().or_else(publisher).unwrap_or_default();
            return docs.reactor(&person, connection, write).await;
        }
        let grant = self.grant(id, write)?;
        let weak = self.api.get().context("no workflow host")?;
        let api = weak.upgrade().context("workflow host unavailable")?;
        let bearer = (self.token)()?;
        let identity = api.host.authenticate_request(Some(&bearer)).await?;
        api.host.admit(&identity).await?;
        let ctx = api.host.request(identity);
        ctx.valid()?;
        let ctx = ctx.with_indexes(weak.clone(), grant.indexes.clone());
        Ok((ctx, write))
    }
}

/// What a hook of a [`PieceTrigger`] works with.
pub struct TriggerCall<'a> {
    pub workflow_id: &'a str,
    /// The settings of the trigger in this workflow.
    pub input: &'a Value,
    pub credential: Option<&'a crate::Secret>,
    /// The request of a delivery, with `body`, `headers` and `queryParams`.
    /// None for a poll.
    pub payload: Option<&'a Value>,
    /// Where the provider sends its events to a webhook trigger.
    pub webhook_url: Option<&'a str>,
    /// Only for `enable`: the trigger was on until now, and it has another
    /// connection, version or time between two polls. It keeps its values, so
    /// it must go on from its position.
    pub republish: bool,
    pub now_ms: u64,
    pub services: &'a Services<'a>,
}
/// A trigger that the host has in Rust. [`Builder::trigger`] registers it.
#[async_trait]
pub trait PieceTrigger: Send + Sync + 'static {
    /// What the editor reads, as for an [`Action`], with `sampleData`. The
    /// `strategy` is `POLLING`, or `WEBHOOK` for a trigger that also gets
    /// deliveries. A trigger in Rust has no `renew` and no `handshake`.
    fn descriptor(&self) -> Value {
        json!({})
    }
    /// A workflow with this trigger was switched on or changed. Its earlier
    /// values are gone, except if the call is a `republish`.
    async fn enable(&self, _call: TriggerCall<'_>) -> std::result::Result<(), Failure> {
        Ok(())
    }
    /// The workflow was switched off or changed.
    async fn disable(&self, _call: TriggerCall<'_>) -> std::result::Result<(), Failure> {
        Ok(())
    }
    /// The new items. Each one starts a run. The values that this call sets
    /// are stored together with the items, or not at all.
    async fn run(&self, call: TriggerCall<'_>) -> std::result::Result<Vec<Value>, Failure>;
    /// Items for a test in the editor. It has values of its own.
    async fn test(&self, call: TriggerCall<'_>) -> std::result::Result<Vec<Value>, Failure> {
        self.run(call).await
    }
}

/// Who answers the calls of a block.
#[derive(Clone)]
enum Runner {
    Node(Node),
    Rust(Arc<dyn PieceTrigger>),
}
#[derive(Clone)]
pub(crate) struct Block {
    runner: Runner,
    /// Whose code it is, in an error.
    package: String,
    piece: Arc<Value>,
    pub(crate) descriptor: Value,
    /// The hooks that the author of the trigger wrote.
    hooks: Vec<String>,
    pub(crate) access: Access,
    version: String,
    pub(crate) name: String,
    pub(crate) kind: &'static str,
    effect: Effect,
    /// A general HTTP request, whose method says whether it only reads.
    request: bool,
}
/// The longest time for the check of a connection.
const CHECK: Duration = Duration::from_secs(30);
/// The name of the failure of a call that found no place and did not begin.
pub(crate) const CROWDED: &str = "NoPlace";
/// The longest time for one attempt of a step.
pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(86_400);
/// The published piece for HTTP requests, and its action that sends one.
const REQUEST: (&str, &str) = ("@activepieces/piece-http", "send_request");
/// As in TypeScript, a trigger cannot run when nobody can tell the time of its
/// renewal. Its provider would drop the registration at some point.
fn refuse_renewal(trigger: &mut Value) {
    let Some(expression) = trigger["renew"]["cronExpression"].as_str() else {
        return;
    };
    if crate::sources::cron(expression, "UTC").is_ok() {
        return;
    }
    let cron = json!(expression);
    let reason = format!(
        "renewConfiguration cron {cron} is invalid (https://github.com/powerhouse-inc/powerhouse/issues/3090)"
    );
    trigger.as_object_mut().unwrap().remove("renew");
    if trigger["unsupported"].is_null() {
        trigger["unsupported"] =
            json!({"feature":"renewConfiguration","issue":3090,"reason":reason});
    }
}
impl Block {
    /// Why this block cannot run here.
    pub(crate) fn unsupported(&self) -> Option<&str> {
        self.descriptor["unsupported"]["reason"].as_str()
    }
    /// Refuse a workflow whose every run would fail with this.
    pub(crate) fn check_piece(&self, piece: &str) -> Result<()> {
        let reason = self.piece["unsupported"]["reason"].as_str();
        if let Some(reason) = reason {
            anyhow::bail!("the piece \"{piece}\" cannot run here: {reason}");
        }
        Ok(())
    }
    /// A credential in the form that this piece reads. One with an API key gets
    /// only the token of a sign-in.
    pub(crate) fn reads<'a>(&self, secret: &'a crate::Secret) -> &'a str {
        let auth = &self.piece["auth"];
        let methods = auth
            .as_array()
            .map_or(std::slice::from_ref(auth), |all| all);
        match methods.iter().any(|method| method["type"] == "OAUTH2") {
            true => secret.for_piece(),
            false => secret.expose(),
        }
    }
    fn allows(&self, effect: Effect) -> bool {
        self.declaration() != Some("write")
            || matches!(effect, Effect::Idempotent | Effect::External)
    }
    fn declaration(&self) -> Option<&str> {
        self.descriptor["requireReactor"].as_str()
    }
    pub(crate) fn check(&self, id: &str, connection: Option<&str>) -> Result<()> {
        if self.access.documents(id).is_some() {
            // The access of the publisher is checked for each run.
            ensure!(
                self.declaration().is_none() || connection.is_some(),
                crate::documents::UNBOUND
            );
        } else if let Some(access) = self.declaration() {
            let grant = self.access.grant(id, access == "write")?;
            ensure!(
                connection.is_none_or(|c| Some(c) == grant.connection_id.as_deref()),
                "unregistered Reactor connection"
            );
        } else {
            ensure!(
                connection.is_none(),
                "piece does not declare a Reactor client"
            );
        }
        Ok(())
    }
    pub(crate) fn hook(&self, name: &str) -> bool {
        self.hooks.iter().any(|hook| hook == name)
    }
    /// The whole piece, as its worker described it to the editor.
    pub(crate) fn piece(&self) -> &Value {
        &self.piece
    }
    /// When the registration of the trigger with its provider has to be renewed.
    pub(crate) fn renewal(&self) -> Option<&str> {
        self.descriptor["renew"]["cronExpression"].as_str()
    }
    pub(crate) fn webhook(&self) -> bool {
        self.descriptor["strategy"] == "WEBHOOK"
    }
    pub(crate) async fn check_auth(
        &self,
        secret: Option<&crate::Secret>,
    ) -> std::result::Result<Value, Failure> {
        let context = json!({"credential":secret.map(|secret| self.reads(secret))});
        let arguments =
            json!({"task":"connection","kind":self.kind,"name":self.name,"context":context});
        let Runner::Node(node) = &self.runner else {
            return Ok(json!({"ok":true}));
        };
        let reply = node
            .piece(PieceCall {
                arguments,
                timeout: Some(CHECK),
                ..Default::default()
            })
            .await
            .map_err(|error| {
                let refusal = error.downcast_ref::<ph_api::Refusal>();
                Failure::new(
                    "WorkerError",
                    match refusal.is_some_and(|r| r.code() == "TIMEOUT") {
                        true => format!("Connection check timed out after {}s", CHECK.as_secs()),
                        false => error.to_string(),
                    },
                )
            })?;
        if reply["ok"] == false && !reply["error"].is_null() {
            let text = |name: &str| reply["error"][name].as_str().unwrap_or("piece failed");
            return Err(Failure::new(text("name"), text("message")));
        }
        Ok(reply)
    }
    /// An indeterminate failure means that the worker never answered. Every
    /// other failure is the piece's own answer.
    pub(crate) async fn invoke(
        &self,
        task: &str,
        context: Value,
        property: Option<&str>,
        services: Option<&Services<'_>>,
        timeout: Option<Duration>,
        process: Option<PieceProcess>,
    ) -> std::result::Result<Reply, Failure> {
        let node = match &self.runner {
            Runner::Node(node) => node,
            Runner::Rust(trigger) => {
                return rust(trigger.as_ref(), task, &context, services, timeout).await;
            }
        };
        let mut write = task == "run" && self.declaration() == Some("write");
        let ctx = if self.declaration().is_some() && task != "onDisable" {
            let id = context["workflowId"].as_str().ok_or_else(|| {
                Failure::new("ReactorAccess", "workflowId required for a Reactor block")
            })?;
            let person = services.and_then(|s| s.person.as_ref());
            let connection = services.and_then(|s| s.connection);
            let ctx = self.access.authorize(id, person, write, connection).await;
            let (ctx, writes) = ctx.map_err(|e| Failure::new("ReactorAccess", e.to_string()))?;
            write = writes;
            Some(ctx)
        } else {
            None
        };
        let host = services.map(|s| s as &dyn ph_extensions::PieceHost);
        self.send(
            node,
            task,
            context,
            property,
            PieceCall {
                context: ctx.as_ref(),
                write,
                host,
                timeout,
                process,
                ..Default::default()
            },
        )
        .await
    }
    async fn send(
        &self,
        node: &Node,
        task: &str,
        mut context: Value,
        property: Option<&str>,
        call: PieceCall<'_>,
    ) -> std::result::Result<Reply, Failure> {
        context["version"] = json!(self.version);
        let timeout = call.timeout;
        let reply = node
            .piece(PieceCall {
                arguments: json!({"task":task,"kind":self.kind,"name":self.name,"context":context,"property":property}),
                ..call
            })
            .await
            .map_err(|error| {
                let refusal = error.downcast_ref::<ph_api::Refusal>();
                match timeout.filter(|_| refusal.is_some_and(|r| r.code() == "TIMEOUT")) {
                    Some(limit) => Failure::timeout(limit),
                    // The piece has not begun.
                    None if error.is::<ph_extensions::Crowded>() => {
                        Failure::new(CROWDED, error.to_string())
                    }
                    None => {
                        // The log of the server names the package too.
                        let message = match error.is::<ph_api::Consequence>() {
                            true => format!("{}: {error}", self.package),
                            false => error.to_string(),
                        };
                        Failure {
                            indeterminate: true,
                            ..Failure::new("WorkerError", message)
                        }
                    }
                }
            })?;
        if reply["ok"] == false {
            let text = |name: &str| reply["error"][name].as_str().unwrap_or("piece failed");
            return Err(Failure {
                // As in TypeScript: the write can still happen.
                indeterminate: text("name") == "ReactorJobPendingError",
                ..Failure::new(text("name"), text("message"))
            });
        }
        serde_json::from_value(reply).map_err(|e| Failure::new("InvalidPieceResult", e.to_string()))
    }
}
/// Call a trigger of the host, as [`Block::invoke`] calls one of a worker.
async fn rust(
    trigger: &dyn PieceTrigger,
    task: &str,
    context: &Value,
    services: Option<&Services<'_>>,
    timeout: Option<Duration>,
) -> std::result::Result<Reply, Failure> {
    let failed = |error: anyhow::Error| Failure::new("WorkerError", error.to_string());
    let services = services
        .context("a trigger needs its host")
        .map_err(failed)?;
    let now_ms = services.engine.store.now_ms().await;
    let call = TriggerCall {
        workflow_id: services.flow,
        input: &context["propsValue"],
        credential: services.secret,
        payload: Some(&context["payload"]).filter(|payload| !payload.is_null()),
        webhook_url: context["webhookUrl"].as_str(),
        republish: context["isRepublish"] == true,
        now_ms: now_ms.map_err(|error| failed(error.into()))?,
        services,
    };
    let work = async {
        Ok(match task {
            "onEnable" => trigger.enable(call).await.map(|()| Value::Null)?,
            "onDisable" => trigger.disable(call).await.map(|()| Value::Null)?,
            "run" => json!(trigger.run(call).await?),
            "test" => json!(trigger.test(call).await?),
            _ => {
                return Err(Failure::new(
                    "UnsupportedPieceFeatureError",
                    format!("a Rust trigger has no {task}"),
                ));
            }
        })
    };
    // Other workflows run in the same task. As with a worker that crashes, only
    // this call fails.
    let work = AssertUnwindSafe(work).catch_unwind().map(|done| {
        done.unwrap_or_else(|_| Err(Failure::new("WorkerError", "the trigger crashed")))
    });
    let value = match timeout {
        Some(limit) => ph_rt::time::timeout(limit, work)
            .await
            .unwrap_or_else(|_| Err(Failure::timeout(limit))),
        None => work.await,
    }?;
    Ok(Reply {
        value,
        ..Default::default()
    })
}
#[derive(Default, Deserialize)]
#[serde(default)]
pub(crate) struct Reply {
    pub value: Value,
    pub schedules: Vec<Value>,
    pub response: Option<RunResponse>,
    pub stop: bool,
    pub waitpoint: Option<String>,
}
#[async_trait]
impl Action for Block {
    fn descriptor(&self) -> Value {
        self.descriptor.clone()
    }
    fn validate(&self, id: &str, step: &Step) -> Result<()> {
        ensure!(
            step.effect.is_none_or(|effect| self.allows(effect)),
            "step \"{}\" writes to the Reactor, so its effect is IDEMPOTENT or EXTERNAL",
            step.key
        );
        self.check_piece(&step.piece_name)?;
        self.check(id, step.reactor_connection_id.as_deref())
    }
    fn effect(&self) -> Effect {
        self.effect
    }
    fn effect_for(&self, input: &Value) -> Effect {
        let method = input["method"].as_str().unwrap_or_default();
        let reads = ["GET", "HEAD"]
            .iter()
            .any(|m| m.eq_ignore_ascii_case(method));
        if self.request && reads {
            Effect::Idempotent
        } else {
            self.effect
        }
    }
    async fn prepare(&self) -> Result<Option<PieceProcess>> {
        match &self.runner {
            Runner::Node(node) => node.reserve().await.map(Some),
            Runner::Rust(_) => Ok(None),
        }
    }
    async fn options_for(
        &self,
        workflow: Option<&str>,
        property: &str,
        input: &Value,
        search: Option<&str>,
        secret: Option<&crate::Secret>,
        editing: Option<&crate::Editing<'_>>,
    ) -> Result<Option<Value>> {
        let Runner::Node(node) = &self.runner else {
            return Ok(None);
        };
        let context = json!({"workflowId":workflow,"propsValue":input,"searchValue":search,
            "credential":secret.map(|secret| self.reads(secret))});
        let reply = match editing {
            None => {
                self.invoke("options", context, Some(property), None, None, None)
                    .await
            }
            Some(editing) => {
                // It never writes, whatever the connection allows.
                let reactor = match self.declaration() {
                    Some(_) => Some(self.access.editing(editing).await?),
                    None => None,
                };
                let call = PieceCall {
                    context: reactor.as_ref(),
                    host: Some(editing),
                    ..Default::default()
                };
                self.send(node, "options", context, Some(property), call)
                    .await
            }
        };
        let known = secret.map_or_else(Known::default, |secret| secret.known().clone());
        match reply {
            Ok(reply) => Ok(Some(known.value(&reply.value))),
            Err(e) => anyhow::bail!("{}", known.text(&e.message)),
        }
    }
    fn reactor_access(&self) -> Option<&Access> {
        Some(&self.access)
    }
    /// What the piece leaves out has the values of TypeScript.
    fn default_retry(&self) -> Option<Retry> {
        let declared = &self.descriptor["defaultRetry"];
        let seconds = |name: &str| declared[name].as_f64();
        let cap = seconds("maxDelaySeconds");
        let first = cap.filter(|cap| *cap > 0.).map_or(5., |cap| cap.min(5.));
        let entries = declared["retryOn"].as_array().into_iter().flatten();
        Some(Retry {
            max_attempts: declared["maxAttempts"].as_f64()? as u32,
            initial_delay_seconds: seconds("initialDelaySeconds").unwrap_or(first),
            max_delay_seconds: cap.unwrap_or(300.),
            backoff: Some(declared["backoff"].as_str().unwrap_or("EXPONENTIAL").into()),
            retry_on: entries
                .filter_map(|e| Some(e.as_str()?.to_owned()))
                .collect(),
        })
    }
    fn default_timeout(&self) -> Option<Duration> {
        let seconds = self.descriptor["defaultTimeoutSeconds"].as_f64()?;
        Duration::try_from_secs_f64(seconds.min(MAX_TIMEOUT.as_secs_f64())).ok()
    }
    async fn execute(&self, c: Call<'_>) -> std::result::Result<Outcome, Failure> {
        let public = c.services.engine.public_url.as_deref();
        let message = json!({"workflowId":c.workflow_id,"runId":c.run_id,"stepPath":c.path,"attempt":c.attempt,
            "propsValue":c.input,"schemas":crate::dynamic::schemas(c.property_settings),"idempotencyKey":c.idempotency_key,
            "executionType":if c.resume.is_some(){"RESUME"}else{"BEGIN"},"resumePayload":c.resume,
            "credential":c.credential.map(|secret| self.reads(secret)),
            "canPause":c.services.sandbox.is_none(),
            "resumeBaseUrl":public.map(|url|format!("{url}/workflows/waitpoints")),
            "publicUrl":public,"maxFileBytes":c.services.engine.limits.file_bytes});
        let task = if c.services.sandbox.is_some() {
            "test"
        } else {
            "run"
        };
        // The worker's own limit answers first, so a slow piece is stopped
        // rather than left running behind a step that has already failed.
        let started = ph_rt::time::Instant::now();
        let reply = self
            .invoke(
                task,
                message,
                None,
                Some(c.services),
                Some(c.timeout),
                c.process,
            )
            .await;
        c.services.engine.observe(Observation::WorkflowPhase {
            phase: "worker.run",
            duration: started.elapsed(),
        });
        let reply = reply?;
        Ok(match reply {
            Reply {
                waitpoint: Some(waitpoint),
                value,
                response,
                ..
            } => Outcome::Suspend {
                waitpoint,
                value,
                response,
            },
            Reply {
                response: Some(response),
                value,
                stop,
                ..
            } => Outcome::Respond {
                value,
                response,
                stop,
            },
            Reply { value, .. } => Outcome::next(value),
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Package {
    name: String,
    version: String,
    #[serde(default)]
    effects: BTreeMap<String, Effect>,
    /// Private addresses this piece may connect to, as IPs or CIDR ranges.
    #[serde(default)]
    allow_addresses: Vec<String>,
}
impl Builder {
    /// What the editor shows about a piece whose blocks are in Rust, such as
    /// `displayName`, `description` and `auth`.
    pub fn describe(self, piece: &str, version: &str, descriptor: Value) -> Result<Self> {
        ensure!(
            piece != crate::CORE && descriptor.is_object(),
            "invalid or reserved piece"
        );
        let key = (piece.into(), version.into());
        self.0.installed.change(|installed| {
            ensure!(
                installed.described.insert(key, descriptor).is_none(),
                "duplicate piece"
            );
            Ok(())
        })?;
        Ok(self)
    }
    /// Add a trigger in Rust to a piece.
    pub fn trigger(
        self,
        piece: &str,
        version: &str,
        name: &str,
        trigger: impl PieceTrigger,
    ) -> Result<Self> {
        let mut descriptor = json!({"strategy":"POLLING"});
        let own = trigger.descriptor();
        for (key, value) in own.as_object().into_iter().flatten() {
            descriptor[key] = value.clone();
        }
        ensure!(
            ["POLLING", "WEBHOOK"].contains(&descriptor["strategy"].as_str().unwrap_or_default()),
            "the strategy of a trigger is POLLING or WEBHOOK"
        );
        for hook in ["renew", "handshake"] {
            ensure!(
                descriptor[hook].is_null(),
                "a trigger in Rust has no {hook}"
            );
        }
        let block = Block {
            runner: Runner::Rust(Arc::new(trigger)),
            package: piece.into(),
            piece: Default::default(),
            descriptor,
            hooks: vec!["onDisable".into()],
            access: Access::new(Default::default(), || anyhow::bail!("no Reactor grant")),
            version: version.into(),
            name: name.into(),
            kind: "trigger",
            effect: Effect::External,
            request: false,
        };
        let key = (piece.into(), version.into(), name.into());
        let block = Arc::new(block);
        self.0.installed.change(|now| now.trigger(key, block))?;
        Ok(self)
    }
    /// Add a piece that stays until the server stops.
    pub async fn piece(
        self,
        entry: PackageEntry,
        options: NodeOptions,
        access: Access,
    ) -> Result<Self> {
        let piece = Piece::open(entry, options, access, &self.0.limits).await?;
        self.0.installed.change(|now| now.add(None, piece))?;
        Ok(self)
    }
}
/// A piece of a package whose code can run.
#[derive(Clone)]
pub struct Piece {
    pub(crate) name: PieceName,
    pub(crate) node: Node,
    pub(crate) access: Access,
    pub(crate) blocks: Vec<Block>,
}
impl Piece {
    /// The name and the version that a package gives to its piece.
    pub fn name_of(options: &Value) -> Result<PieceName> {
        let package: Package = serde_json::from_value(options.clone())?;
        Ok((package.name, package.version))
    }
    pub async fn open(
        entry: PackageEntry,
        mut options: NodeOptions,
        access: Access,
        limits: &Limits,
    ) -> Result<Self> {
        ensure!(entry.kind() == "piece", "expected a workflow piece");
        let cfg: Package = serde_json::from_value(entry.options().clone())?;
        ensure!(
            !cfg.name.trim().is_empty()
                && cfg.name != crate::CORE
                && !cfg.version.trim().is_empty(),
            "invalid or reserved piece name"
        );
        // Output could have the credentials of a connection.
        options.output = Output::Discard;
        if let Some(mb) = limits.worker_memory_mb {
            options.heap_mb = mb;
        }
        options.max_requests = limits.worker_max_requests;
        let mut allowed = cfg.allow_addresses.clone();
        allowed.extend(limits.allow_addresses.iter().cloned());
        let entry = entry.option("allowAddresses", json!(allowed));
        let node = Node::open(entry, options).await?;
        let mut piece = node.description()["descriptor"].clone();
        for trigger in piece["triggers"].as_array_mut().into_iter().flatten() {
            refuse_renewal(trigger);
        }
        let piece = Arc::new(piece);
        let mut blocks: Vec<Block> = vec![];
        for (kind, list) in [("action", "actions"), ("trigger", "triggers")] {
            for item in piece[list]
                .as_array()
                .context("invalid piece description")?
            {
                let name = item["name"].as_str().context("unnamed block")?;
                let stated = cfg.effects.get(name).copied();
                let reactor = item["requireReactor"].as_str();
                let effect =
                    stated.unwrap_or_else(|| match (reactor, item["classification"].as_str()) {
                        (Some("read"), _) => Effect::Read,
                        (None, Some("READ" | "SEARCH")) => Effect::Idempotent,
                        _ => Effect::External,
                    });
                let block = Block {
                    runner: Runner::Node(node.clone()),
                    package: node.package().unwrap_or(&cfg.name).into(),
                    piece: piece.clone(),
                    descriptor: item.clone(),
                    hooks: serde_json::from_value(node.description()["hooks"][name].clone())
                        .unwrap_or_default(),
                    access: access.clone(),
                    kind,
                    name: name.into(),
                    version: cfg.version.clone(),
                    effect,
                    request: stated.is_none() && REQUEST == (cfg.name.as_str(), name),
                };
                ensure!(block.allows(effect), "invalid write effect");
                blocks.push(block);
            }
        }
        for name in cfg.effects.keys() {
            ensure!(
                blocks
                    .iter()
                    .any(|block| block.kind == "action" && block.name == *name),
                "unknown action effect"
            );
        }
        Ok(Self {
            name: (cfg.name, cfg.version),
            node,
            access,
            blocks,
        })
    }
}
impl crate::Engine {
    /// A block of the newest installed version of a piece. A connection names
    /// no version.
    pub(crate) fn newest(&self, piece: &str) -> Option<Arc<Block>> {
        let installed = self.installed();
        let versions = installed
            .pieces
            .iter()
            .filter(|((name, _), _)| name == piece);
        let newest = versions.max_by_key(|((_, version), _)| semver::Version::parse(version).ok());
        newest.map(|(_, block)| block.clone())
    }
}
