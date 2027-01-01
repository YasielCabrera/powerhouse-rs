use crate::http::{
    large::Handover,
    room::{Answer, Held, NoAnswer, Ticket, weigh},
};
use crate::{
    Host, Identity, OperationKind, ReactorGraph, RequestContext, Scalars, Unconfirmed,
    arguments::Inputs,
    codes::SERVER_CODES,
    direct::{self, Finished, Spot},
    info::{self, Types},
    paths::{Copies, changes},
    scalars::{Checks, Owners},
    unconfirmed,
};
use anyhow::{Context, Result, ensure};
use async_graphql::{
    Error, ErrorExtensions, Request, Response,
    dynamic::{
        self as gql, Field, FieldFuture, FieldValue, ResolverContext, SubscriptionFieldFuture,
        TypeRef,
    },
};
use async_graphql_parser::types::{
    BaseType, FieldDefinition, InputValueDefinition, Selection, Type, TypeDefinition, TypeKind,
    TypeSystemDefinition,
};
use async_graphql_value::{ConstValue, Name};
use async_trait::async_trait;
use futures::{Stream, StreamExt};
use ph_identity::IdentityError;
use ph_model::{DomainError, ModelError};
use ph_policy::PolicyError;
use ph_reactor::{Failure, ModelUnavailable, Observation};
use ph_signing::SignatureError;
use ph_store::{Store, StoreError};
use ph_wire::{Fault, Weight};
use serde_json::{Value, json};
use std::{
    any::TypeId,
    collections::{BTreeMap, BTreeSet, HashMap},
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock, RwLock, Weak,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};
use tokio::sync::OnceCell;

#[derive(Clone, Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldRequest {
    /// The kind of the whole operation. A field below `Mutation` can write too.
    pub operation: OperationKind,
    pub parent_type: String,
    pub field: String,
    pub arguments: Value,
    pub parent: Parent,
    pub selection: Value,
    /// More about the field and its types, see [`Subgraph::needs_info`].
    pub info: Value,
}
/// The object that a field belongs to, as a [`Value`]. All fields of an object
/// share it. A query can have many of them, and the object can be large.
#[derive(Clone, Default)]
pub struct Parent(Option<Shared>);
#[derive(Clone)]
enum Shared {
    Value(Arc<Value>),
    Item(Item),
}
impl std::ops::Deref for Parent {
    type Target = Value;
    fn deref(&self) -> &Value {
        match &self.0 {
            Some(Shared::Value(value)) => value,
            Some(Shared::Item(item)) => item.value(),
            None => &Value::Null,
        }
    }
}
impl From<Value> for Parent {
    fn from(value: Value) -> Self {
        Self(Some(Shared::Value(Arc::new(value))))
    }
}
impl std::fmt::Debug for Parent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        (**self).fmt(f)
    }
}
impl serde::Serialize for Parent {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (**self).serialize(serializer)
    }
}
pub type Events = Pin<Box<dyn Stream<Item = Result<Value>> + Send + 'static>>;

#[async_trait]
pub trait Subgraph: Send + Sync + 'static {
    /// Route component, for instance `projects` in `/graphql/projects`.
    fn name(&self) -> &str;
    /// The package that this subgraph comes from.
    fn package(&self) -> Option<&str> {
        None
    }
    fn sdl(&self) -> &str;
    /// Publish the code-first document types and federation service SDL
    /// in this standalone endpoint.
    fn document_catalog(&self) -> bool {
        false
    }
    /// Whether the schema may name the types that TypeScript adds to every
    /// package subgraph, without defining them.
    fn shared_types(&self) -> bool {
        false
    }
    fn concrete_type(&self, _abstract_name: &str, value: &Value) -> Option<String> {
        value["__typename"].as_str().map(str::to_owned)
    }
    fn custom_field(&self, _parent_type: &str, _field: &str) -> bool {
        false
    }
    /// Whether its resolvers read [`FieldRequest::info`].
    fn needs_info(&self) -> bool {
        false
    }
    /// Whether its code changes the values of this enum or scalar, for its
    /// resolvers and for the client.
    fn converts(&self, _leaf: &str) -> bool {
        false
    }
    /// Whether a subscription has a state that only its running code knows. It
    /// then cannot begin again after the host slept.
    fn holds_state(&self) -> bool {
        false
    }
    /// The code behind the scalars of its schema. Such a subgraph has nothing
    /// else, and no route. The other subgraphs can name its scalars without a
    /// definition.
    fn scalars(&self) -> Option<&dyn Scalars> {
        None
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value>;
    async fn subscribe(&self, _ctx: RequestContext, request: FieldRequest) -> Result<Events> {
        anyhow::bail!("unsupported subscription {}", request.field)
    }
}

type Lifetimes = BTreeMap<String, ph_sdk::CancellationToken>;
/// The record of the subgraphs that fit together.
const CHECKED: &str = "runtime.checked";
const SCHEMAS: &str = "schemas";
/// No client learns which record this is, because its key can name something.
const DAMAGED: &str =
    "The server cannot read a stored record, and only its operator can repair it.";
type Subgraphs = Vec<Arc<dyn Subgraph>>;
type Graphs = BTreeMap<String, Arc<dyn Subgraph>>;
#[derive(Clone)]
pub struct Api {
    /// Each request copies the `Api` several times, so it only refers to this.
    pub host: Arc<Host>,
    compiled: Arc<RwLock<Compiled>>,
    updates: Arc<tokio::sync::Mutex<()>>,
}

/// A mounted management subgraph needs a weak reference to its schema owner
/// so dropping the server also drops all approved package workers.
#[derive(Clone)]
pub struct WeakApi {
    host: Arc<Host>,
    compiled: Weak<RwLock<Compiled>>,
    updates: Arc<tokio::sync::Mutex<()>>,
}
impl WeakApi {
    pub fn upgrade(&self) -> Option<Api> {
        Some(Api {
            host: self.host.clone(),
            compiled: self.compiled.upgrade()?,
            updates: self.updates.clone(),
        })
    }
}
pub struct GraphChange {
    target: Arc<RwLock<Compiled>>,
    replacement: Compiled,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}
impl GraphChange {
    /// This is infallible once preparation succeeds. Call after the durable
    /// catalog transaction, with no await or cancellation point in between.
    pub fn publish(self) -> u64 {
        let revision = self.replacement.revision;
        let mut current = self.target.write().unwrap_or_else(|e| e.into_inner());
        for (route, old) in &current.graphs {
            if !self
                .replacement
                .graphs
                .get(route)
                .is_some_and(|next| Arc::ptr_eq(old, next))
            {
                current.lifetimes[route].cancel();
            }
        }
        *current = self.replacement;
        revision
    }
}
struct Compiled {
    lifetimes: Lifetimes,
    graphs: Graphs,
    schemas: Arc<Schemas>,
    revision: u64,
}
pub struct ApiBuilder {
    host: Host,
    graphs: Graphs,
}

impl ApiBuilder {
    pub fn new(host: Host) -> Self {
        let mut graphs = Graphs::new();
        graphs.insert("r".into(), Arc::new(ReactorGraph));
        graphs.insert("auth".into(), Arc::new(crate::AuthGraph));
        graphs.insert("system".into(), Arc::new(crate::SystemGraph));
        Self { host, graphs }
    }
    pub fn graph(mut self, subgraph: impl Subgraph) -> Result<Self> {
        self.mount(Arc::new(subgraph))?;
        Ok(self)
    }
    pub fn mount(&mut self, subgraph: Arc<dyn Subgraph>) -> Result<()> {
        mount(&mut self.graphs, subgraph)
    }
    pub fn build(self) -> Result<Api> {
        Ok(self.build_with(&[])?.0)
    }
    /// Also serve these subgraphs, but leave out each one that does not fit to
    /// the mounted ones and to those before it. The errors come with their
    /// position in the list.
    pub fn build_with(
        self,
        optional: &[Arc<dyn Subgraph>],
    ) -> Result<(Api, Vec<(usize, anyhow::Error)>)> {
        let checked = |graphs| {
            let compiled = self.compile(graphs);
            compiled.schemas.check(|_| false).map(|()| compiled)
        };
        let with = |graphs: &Graphs, more: &[Arc<dyn Subgraph>]| checked(add(graphs, more)?);
        let mut refused = vec![];
        let compiled = match with(&self.graphs, optional) {
            Ok(compiled) => compiled,
            Err(_) => {
                let mut compiled = checked(self.graphs.clone())?;
                // The others can name the scalars of these.
                let mut optional: Vec<_> = optional.iter().enumerate().collect();
                optional.sort_by_key(|(_, graph)| graph.scalars().is_none());
                for (index, graph) in optional {
                    match with(&compiled.graphs, std::slice::from_ref(graph)) {
                        Ok(next) => compiled = next,
                        Err(error) => refused.push((index, error)),
                    }
                }
                compiled
            }
        };
        Ok((self.finish(compiled), refused))
    }
    /// As [`ApiBuilder::build_with`], but the store remembers subgraphs that fit
    /// together. The next start with the same ones then builds the schema of a
    /// route at its first request.
    pub async fn build_stored(
        self,
        optional: &[Arc<dyn Subgraph>],
    ) -> Result<(Api, Vec<(usize, anyhow::Error)>)> {
        let digest = json!(self.digest(optional)?);
        let store = self.host.reactor.store().clone();
        let known = match store.get(CHECKED, SCHEMAS).await {
            // It only saves time, and the check below writes it again.
            Err(StoreError::Damaged(damage)) => {
                tracing::warn!("{damage}, so the start checks the schemas again");
                None
            }
            known => known?.value,
        };
        if known.as_ref() == Some(&digest) {
            return Ok((self.build_known(optional)?, vec![]));
        }
        let (api, refused) = self.build_with(optional)?;
        if refused.is_empty() {
            let mut batch = ph_store::Commit::default();
            batch.put(CHECKED, SCHEMAS, digest);
            // Without the record, only the next start takes longer.
            if let Err(error) = store.commit(batch).await {
                tracing::warn!("could not remember the check of the schemas: {error:#}");
            }
        }
        Ok((api, refused))
    }
    fn build_known(self, optional: &[Arc<dyn Subgraph>]) -> Result<Api> {
        let compiled = self.compile(add(&self.graphs, optional)?);
        Ok(self.finish(compiled))
    }
    /// Names everything that decides whether these subgraphs fit together: their
    /// schemas, the installed models, and the rules of this program.
    fn digest(&self, optional: &[Arc<dyn Subgraph>]) -> Result<String> {
        let registry = self.host.reactor.registry();
        let types = crate::shared_types(&registry)?;
        let graphs = self.graphs.values().chain(optional).map(|graph| {
            let custom = if graph.shared_types() {
                crate::shared::custom_fields(&types, graph.as_ref())?
            } else {
                vec![]
            };
            Ok(json!([
                graph.name(),
                graph.sdl(),
                graph.document_catalog(),
                graph.shared_types(),
                custom
            ]))
        });
        let graphs = graphs.collect::<Result<Vec<_>>>()?;
        ph_wire::digest(&json!([env!("PH_SCHEMA_RULES"), types, graphs]))
    }
    fn compile(&self, graphs: Graphs) -> Compiled {
        let registry = self.host.reactor.registry();
        let limits = &self.host.limits;
        Compiled::new(graphs, 1, Default::default(), &registry, limits)
    }
    fn finish(self, compiled: Compiled) -> Api {
        Api {
            host: Arc::new(self.host),
            compiled: Arc::new(RwLock::new(compiled)),
            updates: Default::default(),
        }
    }
}

fn add(graphs: &Graphs, more: &[Arc<dyn Subgraph>]) -> Result<Graphs> {
    let mut graphs = graphs.clone();
    for graph in more {
        mount(&mut graphs, graph.clone())?;
    }
    Ok(graphs)
}
fn mount(graphs: &mut Graphs, graph: Arc<dyn Subgraph>) -> Result<()> {
    let name = graph.name();
    if graph.scalars().is_none() {
        validate_route(name)?;
    }
    if let Some(other) = graphs.get(name) {
        let (graph, other) = (label(graph.as_ref()), label(other.as_ref()));
        anyhow::bail!("{graph} has the name of the mounted {other}");
    }
    graphs.insert(name.to_owned(), graph);
    Ok(())
}
/// The subgraphs that a client can ask on their own.
fn routes(graphs: &Graphs) -> impl Iterator<Item = &String> {
    let served = graphs.iter().filter(|(_, graph)| graph.scalars().is_none());
    served.map(|(route, _)| route)
}
fn validate_route(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() < 128
            && !matches!(
                name,
                "r" | "auth" | "system" | "subscriptions" | "explorer" | "stream"
            )
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
        "invalid or reserved subgraph route: {name:?}"
    );
    Ok(())
}
impl Api {
    pub fn new(host: Host) -> Result<Self> {
        ApiBuilder::new(host).build()
    }
    pub fn routes(&self) -> Vec<String> {
        self.compiled
            .read()
            .map(|c| routes(&c.graphs).cloned().collect())
            .unwrap_or_default()
    }
    /// Whether this request may subscribe to a graph that
    /// [holds a state](Subgraph::holds_state).
    pub fn holds_state(&self, request: &mut async_graphql::Request) -> bool {
        let Ok(document) = crate::text::parse(request) else {
            return false;
        };
        let mut names = BTreeSet::new();
        let operations = document.operations.iter();
        let mut open: Vec<_> = operations.map(|(_, o)| &o.node.selection_set).collect();
        let fragments = document.fragments.values();
        open.extend(fragments.map(|fragment| &fragment.node.selection_set));
        while let Some(set) = open.pop() {
            for selection in &set.node.items {
                match &selection.node {
                    Selection::Field(field) => {
                        names.insert(field.node.name.node.as_str());
                    }
                    Selection::InlineFragment(inline) => open.push(&inline.node.selection_set),
                    Selection::FragmentSpread(_) => {}
                }
            }
        }
        let compiled = self.compiled.read().unwrap_or_else(|e| e.into_inner());
        let mut graphs = compiled.graphs.values().filter(|graph| graph.holds_state());
        graphs.any(|graph| names.iter().any(|n| graph.custom_field("Subscription", n)))
    }
    /// The schema of this route. If no request built it yet, this builds it and
    /// holds up its thread meanwhile. A request uses [`Self::ready`].
    pub fn schema(&self, route: &str) -> Result<gql::Schema> {
        let schemas = self.schemas()?;
        schemas.logged(route, schemas.get(route))
    }
    /// The schema of this route. The first request of a route builds it, and the
    /// others wait for that. No thread of the runtime does.
    pub(crate) async fn ready(&self, route: &str) -> Result<gql::Schema> {
        let schemas = self.schemas()?;
        schemas.logged(route, schemas.ready(route).await)
    }
    pub(crate) fn has_route(&self, route: &str) -> bool {
        let schemas = self.schemas();
        schemas.is_ok_and(|schemas| schemas.built.contains_key(route))
    }
    fn schemas(&self) -> Result<Arc<Schemas>> {
        let compiled = self.compiled.read();
        let compiled = compiled.map_err(|_| anyhow::anyhow!("schema unavailable"))?;
        Ok(compiled.schemas.clone())
    }
    /// Return the source validated at mount time. Reprinting an SDL through
    /// the dynamic registry can lose escaping in quoted deprecation reasons.
    pub fn source(&self, route: &str) -> Result<String> {
        let schemas = self.schemas()?;
        let graph = schemas.graphs.get(route);
        let graph = graph.context("SubgraphNotFoundError")?;
        Ok(match schemas.shared()?.routes.get(route) {
            Some(shared) => {
                let shared = crate::shared::missing(shared.sdl(), graph.sdl())?;
                format!("{}\n{shared}", graph.sdl())
            }
            None => graph.sdl().to_owned(),
        })
    }
    pub async fn execute(
        &self,
        route: &str,
        identity: Identity,
        request: impl Into<Request>,
    ) -> Result<Response> {
        if let Err(err) = self.host.admit_graphql(&identity, route, "").await {
            return Ok(Response::from_errors(vec![
                graphql_error(err).into_server_error(Default::default()),
            ]));
        }
        self.execute_admitted(route, identity, request.into(), None)
            .await
    }
    pub(crate) async fn execute_admitted(
        &self,
        route: &str,
        identity: Identity,
        request: Request,
        origin: Option<String>,
    ) -> Result<Response> {
        let mut ctx = self.host.request(identity).one_request();
        ctx.origin = origin;
        let mut request = request.data(ctx.clone());
        if !request.data.contains_key(&TypeId::of::<Answer>()) {
            // Without a client, all that have no account share one place.
            let caller = ctx.identity.subject().address.unwrap_or_default();
            request = request.data(self.host.answer(&caller.to_ascii_lowercase()));
        }
        let mut response = self.ready(route).await?.execute(request).await;
        ctx.name_accepted(&mut response);
        Ok(response)
    }
    pub fn downgrade(&self) -> WeakApi {
        WeakApi {
            host: self.host.clone(),
            compiled: Arc::downgrade(&self.compiled),
            updates: self.updates.clone(),
        }
    }
    pub fn replace(&self, graph: Arc<dyn Subgraph>) -> Result<u64> {
        Ok(self
            .prepare(&[], vec![graph], true, &self.host.reactor.registry())?
            .publish())
    }
    pub fn remove(&self, name: &str) -> Result<u64> {
        Ok(self.stage(&[name.to_string()], vec![])?.publish())
    }
    /// Compile every standalone route and the aggregate before any of them
    /// go live. Reject route capture by a second package.
    pub fn stage(&self, remove: &[String], add: Vec<Arc<dyn Subgraph>>) -> Result<GraphChange> {
        self.stage_with_models(remove, add, &self.host.reactor.registry())
    }
    /// Validate model discovery and new route schemas together, before
    /// publishing the staged package registry.
    pub fn stage_with_models(
        &self,
        remove: &[String],
        add: Vec<Arc<dyn Subgraph>>,
        registry: &ph_model::Registry,
    ) -> Result<GraphChange> {
        self.prepare(remove, add, false, registry)
    }
    fn prepare(
        &self,
        remove: &[String],
        add: Vec<Arc<dyn Subgraph>>,
        replace: bool,
        registry: &ph_model::Registry,
    ) -> Result<GraphChange> {
        let guard = self
            .updates
            .clone()
            .try_lock_owned()
            .context("another schema update is in progress")?;
        let (mut graphs, revision, mut lifetimes, running) = {
            let current = self
                .compiled
                .read()
                .map_err(|_| anyhow::anyhow!("schema unavailable"))?;
            (
                current.graphs.clone(),
                current.revision,
                current.lifetimes.clone(),
                current.schemas.clone(),
            )
        };
        let validate = |name: &str| -> Result<()> {
            validate_route(name)?;
            ensure!(
                !matches!(
                    name,
                    "inspection"
                        | "inspection-admin"
                        | "packages"
                        | "workflows"
                        | "privacy"
                        | "analytics"
                ),
                "reserved subgraph route"
            );
            Ok(())
        };
        for name in remove {
            let old = graphs.remove(name).context("SubgraphNotFoundError")?;
            if old.scalars().is_none() {
                validate(name)?;
            }
        }
        for graph in add {
            let name = graph.name().to_owned();
            if graph.scalars().is_none() {
                validate(&name)?;
            }
            if !replace {
                mount(&mut graphs, graph)?;
                lifetimes.remove(&name);
                continue;
            }
            if !graphs
                .get(&name)
                .is_some_and(|prior| Arc::ptr_eq(prior, &graph))
            {
                lifetimes.remove(&name);
            }
            graphs.insert(name, graph);
        }
        let replacement =
            Compiled::new(graphs, revision + 1, lifetimes, registry, &self.host.limits);
        // Clients use these routes now, so their next request finds a schema.
        replacement.schemas.check(|route| running.has(route))?;
        Ok(GraphChange {
            target: self.compiled.clone(),
            replacement,
            _guard: guard,
        })
    }
}

impl Compiled {
    fn new(
        graphs: Graphs,
        revision: u64,
        mut lifetimes: Lifetimes,
        registry: &ph_model::Registry,
        limits: &crate::Limits,
    ) -> Self {
        lifetimes.retain(|route, _| graphs.contains_key(route));
        for route in graphs.keys() {
            lifetimes.entry(route.clone()).or_default();
        }
        let routes = routes(&graphs).cloned().chain([String::new()]);
        let schemas = Arc::new(Schemas {
            built: routes.map(|route| (route, OnceCell::new())).collect(),
            graphs: graphs.clone(),
            lifetimes: lifetimes.clone(),
            registry: registry.clone(),
            cost: limits.max_query_cost,
            shared: OnceLock::new(),
        });
        Self {
            graphs,
            lifetimes,
            schemas,
            revision,
        }
    }
}

/// The schemas of one set of subgraphs, each from its first use.
struct Schemas {
    graphs: Graphs,
    lifetimes: Lifetimes,
    registry: ph_model::Registry,
    cost: u64,
    shared: OnceLock<SharedTypes>,
    /// Two first requests at the same time need only one build.
    built: BTreeMap<String, OnceCell<gql::Schema>>,
}
/// The document types that the subgraphs of packages name.
#[derive(Default)]
struct SharedTypes {
    routes: BTreeMap<String, Arc<dyn Subgraph>>,
    common: Option<Arc<dyn Subgraph>>,
    scalars: Owners,
}
impl Schemas {
    /// Build all of them, to find the ones that do not fit together. Only these
    /// stay, because many servers never need most of them.
    fn check(&self, stays: impl Fn(&str) -> bool) -> Result<()> {
        let routes = routes(&self.graphs).map(String::as_str);
        let shared = self.shared()?;
        for route in routes.chain([""]) {
            let schema = self.build(route, shared)?;
            if let Some(built) = self.built.get(route).filter(|_| stays(route)) {
                let _ = built.set(schema);
            }
        }
        Ok(())
    }
    fn get(&self, route: &str) -> Result<gql::Schema> {
        let built = self.built.get(route).context("SubgraphNotFoundError")?;
        if let Some(schema) = built.get() {
            return Ok(schema.clone());
        }
        let schema = self.build(route, self.shared()?)?;
        // A request can build it at the same time. Both are the same.
        let _ = built.set(schema.clone());
        Ok(schema)
    }
    async fn ready(self: &Arc<Self>, route: &str) -> Result<gql::Schema> {
        let built = self.built.get(route).context("SubgraphNotFoundError")?;
        let build = || async {
            let (all, route) = (self.clone(), route.to_owned());
            let build = move || all.build(&route, all.shared()?);
            ph_rt::spawn_blocking(build).await?
        };
        built.get_or_try_init(build).await.cloned()
    }
    /// Whether a request built the schema of this route.
    fn has(&self, route: &str) -> bool {
        self.built.get(route).is_some_and(OnceCell::initialized)
    }
    fn logged(&self, route: &str, schema: Result<gql::Schema>) -> Result<gql::Schema> {
        if let Err(error) = &schema
            && self.built.contains_key(route)
        {
            tracing::error!(route, "a schema could not be built: {error:#}");
        }
        schema
    }
    /// The subgraphs of packages, and the others. The aggregate has one
    /// definition of each type. A model graph already defines the types of its
    /// own model.
    fn parts(&self) -> (Subgraphs, Subgraphs) {
        let graphs = self
            .graphs
            .values()
            .filter(|graph| graph.scalars().is_none());
        graphs.cloned().partition(|graph| graph.shared_types())
    }
    fn shared(&self) -> Result<&SharedTypes> {
        if let Some(shared) = self.shared.get() {
            return Ok(shared);
        }
        let mut shared = SharedTypes::default();
        let (packages, hosted) = self.parts();
        let scalars: Subgraphs = self.graphs.values().cloned().collect();
        let scalars = scalars.into_iter().filter(|g| g.scalars().is_some());
        let scalars: Subgraphs = scalars.collect();
        if !packages.is_empty() || !scalars.is_empty() {
            let mut types = crate::shared::Shared::new(&self.registry)?;
            shared.scalars = types.admit(&scalars)?;
            let mut all = BTreeSet::new();
            for graph in &packages {
                let names = types.needed(graph.as_ref())?;
                all.extend(names.iter().cloned());
                if let Some(source) = types.source(graph.name(), names, std::iter::empty())? {
                    shared.routes.insert(graph.name().to_owned(), source);
                }
            }
            shared.common = types.source("", all, hosted.iter())?;
        }
        Ok(self.shared.get_or_init(|| shared))
    }
    fn build(&self, route: &str, shared: &SharedTypes) -> Result<gql::Schema> {
        let Some(graph) = self.graphs.get(route) else {
            let (packages, hosted) = self.parts();
            let all = hosted.into_iter().chain(shared.common.clone());
            let all = all.chain(packages);
            return compile(all, &self.lifetimes, None, self.cost, &shared.scalars);
        };
        let discovery = graph
            .document_catalog()
            .then(|| crate::discovery::Discovery::new(graph.as_ref(), &self.registry))
            .transpose()?;
        let own = shared.routes.get(route).into_iter().chain([graph]).cloned();
        compile(own, &self.lifetimes, discovery, self.cost, &shared.scalars)
            .with_context(|| format!("{} has an invalid schema", label(graph.as_ref())))
    }
}

fn type_ref(ty: &Type) -> TypeRef {
    let inner = match &ty.base {
        BaseType::Named(name) => TypeRef::named(name.to_string()),
        BaseType::List(value) => TypeRef::List(Box::new(type_ref(value))),
    };
    if ty.nullable {
        inner
    } else {
        TypeRef::NonNull(Box::new(inner))
    }
}

fn deprecated(
    directives: &[async_graphql_parser::Positioned<async_graphql_parser::types::ConstDirective>],
) -> Option<Option<&str>> {
    let directive = directives
        .iter()
        .find(|v| v.node.name.node.as_str() == "deprecated")?;
    Some(
        directive
            .node
            .arguments
            .iter()
            .find_map(|(key, arg)| match &arg.node {
                ConstValue::String(s) if key.node.as_str() == "reason" => Some(s.as_str()),
                _ => None,
            }),
    )
}

fn input(arg: &InputValueDefinition) -> gql::InputValue {
    let mut v = gql::InputValue::new(arg.name.node.to_string(), type_ref(&arg.ty.node));
    if let Some(default) = &arg.default_value {
        v = v.default_value(default.node.clone())
    }
    if let Some(description) = &arg.description {
        v = v.description(&description.node)
    }
    if let Some(reason) = deprecated(&arg.directives) {
        v = v.deprecation(reason);
    }
    v
}

fn selection(field: async_graphql::SelectionField<'_>) -> Value {
    let mut result = vec![];
    for f in field.selection_set() {
        let args: serde_json::Map<_, _> = f
            .arguments()
            .unwrap_or_default()
            .into_iter()
            .map(|(k, v)| (k.to_string(), json!(v)))
            .collect();
        result.push(
            json!({"name":f.name(),"alias":f.alias(),"arguments":args,"selection":selection(f)}),
        );
    }
    Value::Array(result)
}

/// A field with a resolver.
struct Resolved {
    parent: String,
    name: String,
    ty: Type,
    arguments: Vec<InputValueDefinition>,
}
impl Resolved {
    fn new(parent: String, def: &FieldDefinition) -> Self {
        Self {
            parent,
            name: def.name.node.to_string(),
            ty: def.ty.node.clone(),
            arguments: def.arguments.iter().map(|arg| arg.node.clone()).collect(),
        }
    }
}
fn context(
    ctx: &ResolverContext<'_>,
    field: &Resolved,
    catalog: &Catalog,
    owner: &Owner,
) -> async_graphql::Result<(RequestContext, FieldRequest)> {
    let caller = ctx.data::<RequestContext>()?;
    let mut context = match OperationKind::of(ctx) {
        // It can stay open for days, and each event has its own answer.
        OperationKind::Subscription => caller.one_request(),
        _ => caller.within_request(),
    };
    if let Some(headers) = ctx.data_opt::<crate::Headers>() {
        context.headers = headers.clone();
    }
    context.drive = ctx.data_opt::<crate::http::Drive>().cloned();
    context.handover = ctx.data_opt::<Arc<Handover>>().cloned();
    // A large push begins with this check, and then runs in many pieces.
    if context.handover.is_none() {
        // An earlier field of the operation can have written.
        let valid = context.valid();
        valid.map_err(|error| graphql_error(context.with_accepted(error)))?;
    }
    let (selection, info) = match catalog.types.as_ref().filter(|_| owner.graph.needs_info()) {
        Some(types) => {
            let graph = owner.graph.as_ref();
            let (selection, types) = types.selection(ctx, &field.ty, &catalog.inputs, graph);
            let info = info::describe(ctx, &context.operation, &field.ty, types, &owner.inputs);
            (selection, info)
        }
        None => (selection(ctx.field()), Value::Null),
    };
    let arguments = (catalog.inputs).resolve(ctx, &field.arguments, owner.graph.as_ref())?;
    Ok((
        context,
        FieldRequest {
            operation: OperationKind::of(ctx),
            parent_type: field.parent.clone(),
            field: field.name.clone(),
            arguments: Value::Object(arguments),
            parent: Parent(
                (ctx.parent_value.downcast_ref::<Item>()).map(|item| Shared::Item(item.clone())),
            ),
            selection,
            info,
        },
    ))
}

const INTERNAL: &str = "INTERNAL_SERVER_ERROR";
/// The server has no lease of its store now. HTTP answers have the status 503.
pub const STORE_UNAVAILABLE: &str = "STORE_UNAVAILABLE";
/// The server lost its store during a write. The write can be done, so a client
/// must not simply repeat it. `jobId` has the job to look for, and `documentIds`
/// the new documents.
pub const WRITE_UNCONFIRMED: &str = "WRITE_UNCONFIRMED";
/// Why a write is refused while the server has no lease on its store.
const NOT_WRITABLE: &str = "The server cannot check permissions or write now, because it lost the connection to its store. Try again later.";
/// Why it is refused while the database has no room.
const FULL: &str = "The server cannot check permissions or write now, because the disk of its store is full. Try again later.";
/// The text for a client while `store` takes no writes.
pub fn not_writable(store: &dyn Store) -> &'static str {
    match store.outage().is_some_and(|error| error.is_full()) {
        true => FULL,
        false => NOT_WRITABLE,
    }
}

/// The store of the server moved to another one. HTTP answers have the status
/// 421, and `movedTo` has the address.
pub const STORE_MOVED: &str = "STORE_MOVED";

/// An error with the text, the code and the other fields that a client receives.
#[derive(Clone, Debug)]
pub struct Refusal {
    message: String,
    extensions: serde_json::Map<String, Value>,
    /// Nobody chose this answer: package code threw, or a library failed.
    unexpected: bool,
}
impl Refusal {
    fn new(code: &str, message: String) -> Self {
        let extensions = [("code".to_owned(), json!(code))].into_iter().collect();
        Self {
            message,
            extensions,
            unexpected: false,
        }
    }
    /// A change on a server whose store moved to this address.
    pub fn moved(to: &str) -> Self {
        let mut refusal = Self::new(
            STORE_MOVED,
            format!(
                "This server takes no changes any more, because its store moved to {to}. Send the request there. This server only answers what reads."
            ),
        );
        refusal.extensions.insert("movedTo".into(), json!(to));
        refusal
    }
    pub fn extensions(&self) -> &serde_json::Map<String, Value> {
        &self.extensions
    }
    pub(crate) fn unconfirmed(known: &Unconfirmed, error: &anyhow::Error) -> Self {
        let mut chain = error.chain().filter_map(|cause| cause.downcast_ref());
        let full = chain.any(StoreError::is_full);
        let mut refusal = Self::new(WRITE_UNCONFIRMED, known.text(full));
        refusal.extensions.extend(known.fields());
        refusal
    }
    /// The same failure with a text that says more.
    pub(crate) fn wrapped(self, message: String) -> Self {
        let unexpected = self.unexpected;
        Self {
            unexpected,
            ..Self::new(INTERNAL, message)
        }
    }
    /// What a client may know about an error. The rest is for the log.
    pub fn of(error: &anyhow::Error) -> Self {
        if let Some(refusal) = error.downcast_ref::<Self>() {
            return refusal.clone();
        }
        if let Some(known) = unconfirmed(error) {
            tracing::warn!("nobody knows the end of a write, {known:?}: {error:#}");
            return Self::unconfirmed(&known, error);
        }
        let mut chain = error.chain();
        if let Some(to) = chain.find_map(|cause| match cause.downcast_ref()? {
            StoreError::Moved(to) => Some(to),
            _ => None,
        }) {
            return Self::moved(to);
        }
        if let Some(reason) = store_unavailable(error) {
            tracing::warn!("a request failed, because the store is not available: {error:#}");
            return Self::new(STORE_UNAVAILABLE, reason.into());
        }
        if let Some(damage) = ph_sdk::reactor::damage(error) {
            tracing::error!("a request failed: {damage}. Run `ph-rs doctor`");
            return Self {
                unexpected: true,
                ..Self::new(Fault::RECORD_DAMAGED.name(), DAMAGED.into())
            };
        }
        let Some(fault) = Fault::of(error) else {
            let message = own_text(error).unwrap_or_else(|| "Internal server error".into());
            // The first text of an error with `Kept` is that of the second.
            let known = usize::from(error.is::<Kept>());
            let causes = error.chain().skip(known).map(ToString::to_string);
            let full = causes.collect::<Vec<_>>().join(": ");
            let hidden = full != message;
            if hidden {
                tracing::warn!("a request failed: {full}");
            }
            // The host of a model reports the end of its process itself.
            let host = error.chain().any(|e| {
                matches!(
                    e.downcast_ref(),
                    Some(ModelError::Host(_) | ModelError::Stopped(_) | ModelError::TimedOut(_))
                )
            });
            let reported = host || error.is::<Consequence>();
            return Self {
                unexpected: hidden && !reported,
                ..Self::new(INTERNAL, message)
            };
        };
        let is = |kind: Fault| kind.name() == fault.name();
        let (code, default) = if is(Fault::DOCUMENT_NOT_FOUND) {
            ("NOT_FOUND", "Document not found")
        } else if is(Fault::REMOTE_NOT_FOUND) {
            ("NOT_FOUND", "Remote not found")
        } else if is(Fault::REDUCER) {
            ("OPERATION_REJECTED", "Operation rejected")
        } else if is(Fault::ACTION_DENIED) || is(Fault::FORBIDDEN) {
            ("FORBIDDEN", "Forbidden: insufficient permissions")
        } else if is(Fault::UNAUTHENTICATED) {
            (fault.name(), "Forbidden: authentication required")
        } else if is(Fault::BAD_USER_INPUT) {
            (fault.name(), "Invalid input")
        } else if is(Fault::INTERNAL) {
            (INTERNAL, "Internal server error")
        } else if is(Fault::RECORD_DAMAGED) {
            (fault.name(), DAMAGED)
        } else if is(Fault::MODEL_UNAVAILABLE) || is(Fault::REACTOR_BUSY) || is(Fault::JOB_TIMEOUT)
        {
            // Clients and peers read these names in the text.
            return Self::new(INTERNAL, fault.to_string());
        } else {
            (fault.name(), fault.name())
        };
        let signature = || {
            error
                .chain()
                .find_map(|e| e.downcast_ref::<SignatureError>())
        };
        let bare = is(Fault::INTERNAL) && fault.detail().is_none();
        if bare {
            tracing::warn!("a request failed: {error:#}");
        }
        let message = match (fault.detail(), signature()) {
            (Some(detail), _) => detail.into(),
            (None, Some(cause)) => cause.to_string(),
            (None, None) => default.into(),
        };
        let mut refusal = Self::new(code, message);
        refusal.unexpected = bare;
        // As in TypeScript, where only this error has the mark.
        if is(Fault::WORKFLOW_SYNCING) {
            refusal.extensions.insert("retryable".into(), json!(true));
        }
        refusal
    }
    /// An error that package code threw. Like any error without a code, one
    /// with a code of the server is an `INTERNAL_SERVER_ERROR`.
    pub fn thrown(message: String, mut extensions: serde_json::Map<String, Value>) -> Self {
        let code = extensions.entry("code").or_insert(Value::Null);
        if code.is_null() || code.as_str().is_some_and(|c| SERVER_CODES.contains(&c)) {
            *code = json!(INTERNAL);
        }
        let unexpected = *code == INTERNAL;
        if unexpected {
            tracing::warn!("package code failed: {message}");
        }
        Self {
            message,
            extensions,
            unexpected,
        }
    }
    /// An error of this server that comes back through package code. A failed
    /// job has the name of its fault instead of a code. `known` is what a client
    /// has to look for.
    pub fn returned(message: String, code: &str, known: Option<Unconfirmed>) -> Self {
        if let Some(fault) = Fault::named(code) {
            let named = message.strip_prefix(code);
            let detail = named.and_then(|text| text.strip_prefix(": "));
            return Self::of(&fault.because(detail.unwrap_or(&message)).into());
        }
        let own = ["NOT_FOUND", "OPERATION_REJECTED"].contains(&code);
        let code = if own || SERVER_CODES.contains(&code) {
            code
        } else {
            INTERNAL
        };
        let mut refusal = Self::new(code, message);
        if let Some(known) = known {
            refusal.extensions.extend(known.fields());
        }
        refusal
    }
    /// Package code did not answer in its time.
    pub fn timeout(message: String) -> Self {
        Self::new("TIMEOUT", message)
    }
    /// The caller may ask again after this time, and `retryAfterMs` has it.
    pub fn too_many_requests(message: String, after: std::time::Duration) -> Self {
        let mut refusal = Self::new("TOO_MANY_REQUESTS", message);
        let millis = after.as_micros().div_ceil(1000) as u64;
        refusal
            .extensions
            .insert("retryAfterMs".into(), json!(millis));
        refusal
    }
    pub(crate) fn too_many_subscriptions(message: String) -> Self {
        Self::new("TOO_MANY_SUBSCRIPTIONS", message)
    }
    pub fn code(&self) -> &str {
        self.extensions["code"].as_str().unwrap_or_default()
    }
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Refusal {}

/// An error that somebody else reports, such as the end of the process of a
/// package. The resolver that waited for it is not another failure.
#[derive(Debug)]
pub struct Consequence(pub String);
impl std::fmt::Display for Consequence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Consequence {}

/// The error of a job that failed, with the text that the job has.
#[derive(Debug)]
pub struct FailedJob {
    pub id: String,
    reason: String,
}
impl FailedJob {
    pub fn of(id: &str, error: anyhow::Error) -> anyhow::Error {
        let failed = Self {
            id: id.to_owned(),
            reason: error.to_string(),
        };
        match Fault::of(&error).is_some() {
            true => error.context(failed),
            false => failed.into(),
        }
    }
}
impl std::fmt::Display for FailedJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}
impl std::error::Error for FailedJob {}

/// What this server keeps of a request that failed. The text is that of the
/// error, so only a caller that looks for this learns it.
#[derive(Debug, Default)]
pub struct Kept {
    /// The documents that the request created.
    pub created: Vec<String>,
    /// A job that the server accepted, and whose end the request did not learn.
    pub job: Option<String>,
    reason: String,
}
impl Kept {
    pub fn with_created(error: anyhow::Error, ids: &[String]) -> anyhow::Error {
        if ids.is_empty() {
            return error;
        }
        Self::add(error, |kept| {
            for id in ids {
                if !kept.created.contains(id) {
                    kept.created.push(id.clone());
                }
            }
        })
    }
    pub fn with_job(error: anyhow::Error, id: &str) -> anyhow::Error {
        Self::add(error, |kept| kept.job = Some(id.to_owned()))
    }
    /// The same, but only if the request lost the store after it had the job.
    pub fn with_lost(error: anyhow::Error, id: &str) -> anyhow::Error {
        match store_unavailable(&error) {
            Some(_) => Self::with_job(error, id),
            None => error,
        }
    }
    /// The answer for a copy that stopped. It keeps its code, and names the
    /// documents that can be without a place in the drive.
    pub fn unplaced(error: anyhow::Error) -> anyhow::Error {
        let kept = error.downcast_ref::<Self>();
        let Some(kept) = kept.filter(|kept| !kept.created.is_empty()) else {
            return error;
        };
        // This answer has them already.
        if unconfirmed(&error).is_some() {
            return error;
        }
        let mut refusal = Refusal::of(&error);
        refusal.message = format!(
            "{}. These documents of the copy can be without a place in the drive: {}",
            refusal.message.trim_end_matches('.'),
            kept.created.join(", ")
        );
        error.context(refusal)
    }
    fn add(mut error: anyhow::Error, change: impl FnOnce(&mut Self)) -> anyhow::Error {
        if let Some(kept) = error.downcast_mut::<Self>() {
            change(kept);
            return error;
        }
        let mut kept = Self {
            reason: error.to_string(),
            ..Self::default()
        };
        change(&mut kept);
        error.context(kept)
    }
}
impl std::fmt::Display for Kept {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}
impl std::error::Error for Kept {}

/// Where a resolver error happened, in the names of the schema.
struct Place<'a> {
    graph: &'a dyn Subgraph,
    parent: &'a str,
    field: &'a str,
}
impl Place<'_> {
    /// Answer the client, and report an error that this server did not choose
    /// as its answer. The log has the text of each error that is reported.
    fn failed(&self, host: &Host, error: anyhow::Error) -> Error {
        let refusal = Refusal::of(&error);
        if refusal.unexpected {
            host.reactor
                .observe(Observation::Failure(Failure::Resolver {
                    graph: self.graph.name(),
                    package: self.graph.package(),
                    parent: self.parent,
                    field: self.field,
                }));
        }
        client_error(refusal)
    }
}

/// Why a request failed that can succeed after an outage of the store. The
/// text of the database is for the log, not for a client.
pub fn store_unavailable(error: &anyhow::Error) -> Option<&'static str> {
    error.chain().find_map(|cause| match cause.downcast_ref()? {
        error if error.is_full() => Some(FULL),
        StoreError::LeaseLost(_) => Some(NOT_WRITABLE),
        StoreError::Backend(_) | StoreError::Unwritten(_) => {
            Some("The server lost the connection to its store. Try again later.")
        }
        _ => None,
    })
}
/// The code and the text of an answer to a caller whom nobody can check now.
/// The credential can still be valid, so the client must keep it.
pub fn undecided(error: &anyhow::Error) -> Option<(&'static str, &'static str)> {
    if Fault::TRUST_UNAVAILABLE.caused(error) {
        let text = "The server cannot check the token now, and it can still be valid. Keep it and try again later.";
        return Some((Fault::TRUST_UNAVAILABLE.name(), text));
    }
    if let Some(damage) = ph_sdk::reactor::damage(error) {
        tracing::error!("nobody can check a token: {damage}. Run `ph-rs doctor`");
        return Some((Fault::RECORD_DAMAGED.name(), DAMAGED));
    }
    Some((STORE_UNAVAILABLE, store_unavailable(error)?))
}
/// Whether the same request can succeed soon. The answer has the status 503,
/// which every sync client tries again.
pub(crate) fn is_temporary(error: &anyhow::Error) -> bool {
    let moved = |cause: &(dyn std::error::Error + 'static)| {
        matches!(cause.downcast_ref(), Some(StoreError::Moved(_)))
    };
    store_unavailable(error).is_some()
        || error.chain().any(moved)
        || Fault::TRUST_UNAVAILABLE.caused(error)
        || Fault::SERVER_BUSY.caused(error)
}
/// The text of an error, if this workspace wrote it. A library or a database
/// can name paths, addresses and tables.
fn own_text(error: &anyhow::Error) -> Option<String> {
    let model = matches!(
        error.downcast_ref(),
        Some(
            ModelError::Domain(_)
                | ModelError::Invalid(_)
                | ModelError::Unavailable(_)
                | ModelError::Restarting(_)
        )
    );
    let identity = error.downcast_ref::<IdentityError>();
    let identity = identity.is_some_and(|error| !matches!(error, IdentityError::Permissions(_)));
    let own = error.is::<&'static str>()
        || error.is::<String>()
        || error.is::<Consequence>()
        || error.is::<FailedJob>()
        || error.is::<ModelUnavailable>()
        || error.is::<PolicyError>()
        || error.is::<SignatureError>()
        || error.is::<DomainError>()
        || model
        || identity;
    own.then(|| error.to_string())
}
pub(crate) fn graphql_error(error: anyhow::Error) -> Error {
    client_error(Refusal::of(&error))
}
fn client_error(refusal: Refusal) -> Error {
    Error::new(refusal.message).extend_with(|_, e| {
        for (name, value) in refusal.extensions {
            if let Ok(value) = ConstValue::from_json(value) {
                e.set(name, value);
            }
        }
    })
}

/// The name of a subgraph in an error.
pub(crate) fn label(graph: &dyn Subgraph) -> String {
    match graph.package() {
        Some(package) => format!("subgraph {} of {package}", graph.name()),
        None => format!("subgraph {}", graph.name()),
    }
}
pub(crate) fn same(a: &Arc<dyn Subgraph>, b: &Arc<dyn Subgraph>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

/// What a resolver returned, and the subgraph that it belongs to. Several
/// packages can define the same type, and each one resolves its own values.
pub(crate) struct Source {
    value: Value,
    pub graph: Arc<dyn Subgraph>,
    /// Its place in the answer.
    held: Option<Held>,
    /// What the large values in it weigh, by their address. A query can ask for
    /// the same one many times.
    weights: Mutex<HashMap<usize, usize>>,
    /// See [`Self::is_ordinary`].
    ordinary: AtomicBool,
}
impl Source {
    /// One that is so small is weighed again each time.
    pub const SMALL: usize = 4 * 1024;
    fn new(value: Value, graph: Arc<dyn Subgraph>, held: Option<Held>) -> Self {
        Self {
            value,
            graph,
            held,
            weights: Mutex::default(),
            ordinary: AtomicBool::new(false),
        }
    }
    /// Whether the library has to run all fields, because something is wrong with
    /// this value. Then nobody tries [`direct::answer`] for its parts again.
    pub fn is_ordinary(&self) -> bool {
        self.ordinary.load(Relaxed)
    }
    pub fn runs_all(&self) {
        self.ordinary.store(true, Relaxed);
    }
    /// What this part of the value weighs. It stays at its address.
    pub fn weigh(&self, part: &Value) -> usize {
        let weights = || self.weights.lock().unwrap_or_else(|e| e.into_inner());
        let at = std::ptr::from_ref(part).addr();
        if let Some(known) = weights().get(&at) {
            return *known;
        }
        let weight = weigh(part);
        if weight > Self::SMALL {
            weights().insert(at, weight);
        }
        weight
    }
}
/// An object inside of such a value. The fields of a large document need no
/// copy of it.
#[derive(Clone)]
pub(crate) struct Item {
    pub source: Arc<Source>,
    path: Vec<Step>,
}
#[derive(Clone)]
enum Step {
    Field(Arc<str>),
    Entry(usize),
}
impl Item {
    fn weigh(&self) -> usize {
        self.source.weigh(self.value())
    }
    pub fn value(&self) -> &Value {
        let steps = self.path.iter();
        steps.fold(&self.source.value, |value, step| match step {
            Step::Field(name) => &value[&**name],
            Step::Entry(n) => &value[*n],
        })
    }
    fn at(&self, step: Step) -> Self {
        let mut item = self.clone();
        item.path.push(step);
        item
    }
}
/// Count a value in the answer.
fn hold(
    answer: Option<&Answer>,
    value: &Value,
    weigh: impl FnOnce() -> usize,
) -> async_graphql::Result<Option<Held>> {
    let answer = answer.filter(|_| !value.is_null());
    let held = answer.map(|answer| answer.hold(weigh)).transpose();
    held.map_err(no_place)
}
/// The same for what a resolver returned.
fn returned(answer: Option<&Answer>, value: &Value) -> Result<Option<Held>, NoAnswer> {
    let answer = answer.filter(|_| !value.is_null());
    answer.map(|a| a.returned(weigh(value))).transpose()
}
fn no_place(full: NoAnswer) -> Error {
    let refusal = full.error();
    let mut error = Error::new(refusal.message);
    error.extensions = refusal.extensions;
    error.source = refusal.source;
    error
}
/// What each object of this field weighs in the answer without its values. Its
/// fields can have long names, and one that repeats a small value costs more
/// than the value.
struct Below<'a> {
    answer: Option<&'a Answer>,
    weight: usize,
}
impl<'a> Below<'a> {
    fn new(answer: Option<&'a Answer>, ctx: &ResolverContext<'_>) -> Self {
        let mut weight = Weight::OBJECT;
        if answer.is_some() {
            let set = &ctx.item.node.selection_set.node;
            weight += direct::names(&ctx.query_env.fragments, set);
        }
        Self { answer, weight }
    }
    fn count(&self) -> async_graphql::Result<()> {
        self.add(self.weight)
    }
    fn add(&self, weight: usize) -> async_graphql::Result<()> {
        let added = self.answer.map(|answer| answer.add(weight));
        added.transpose().map(drop).map_err(no_place)
    }
    /// Count a part that goes into the answer. The whole value can go too.
    fn leaf(&self, item: &Item) -> async_graphql::Result<()> {
        // Each item of a list is a value of its own.
        if matches!(item.path.last(), Some(Step::Entry(_))) {
            self.add(Weight::VALUE)?;
        }
        match &item.source.held {
            Some(held) if item.path.is_empty() => held.keep(),
            _ => {
                let held = hold(self.answer, item.value(), || item.weigh())?;
                held.iter().for_each(Held::keep);
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Catalog {
    objects: BTreeSet<String>,
    enums: BTreeSet<String>,
    abstracts: BTreeMap<String, Vec<Arc<dyn Subgraph>>>,
    inputs: Inputs,
    /// Only for subgraphs that need them.
    types: Option<Types>,
    /// The fields of each object, by both names.
    members: OnceLock<HashMap<String, HashMap<String, Arc<Member>>>>,
}
/// A field of an object, and the subgraphs that define it.
pub(crate) struct Member {
    pub name: String,
    pub ty: TypeRef,
    owners: Vec<Owner>,
}
impl Member {
    /// The subgraph that a value belongs to, or else the first one.
    pub fn owner(&self, graph: Option<&Arc<dyn Subgraph>>) -> &Owner {
        let own = graph.and_then(|graph| self.owners.iter().find(|own| same(&own.graph, graph)));
        own.unwrap_or(&self.owners[0])
    }
}
impl Catalog {
    /// Whether this type is an object, an interface or a union.
    pub fn has_fields(&self, ty: &str) -> bool {
        self.objects.contains(ty) || self.abstracts.contains_key(ty)
    }
    pub fn member(&self, object: &str, field: &str) -> Option<&Member> {
        Some(&**self.members.get()?.get(object)?.get(field)?)
    }
    /// The subgraphs that know the objects of this interface or union.
    pub fn owners_of(&self, ty: &str) -> Option<&[Arc<dyn Subgraph>]> {
        self.abstracts.get(ty).map(Vec::as_slice)
    }
    fn field(
        &self,
        ty: &TypeRef,
        item: Item,
        below: &Below<'_>,
    ) -> async_graphql::Result<FieldValue<'static>> {
        let value = item.value();
        if value.is_null() {
            return Ok(FieldValue::value(ConstValue::Null));
        }
        match ty {
            TypeRef::NonNull(inner) => self.field(inner, item, below),
            TypeRef::List(inner) => {
                let Value::Array(list) = value else {
                    return Err(Error::new("expected list"));
                };
                Ok(FieldValue::list(
                    (0..list.len())
                        .map(|n| self.field(inner, item.at(Step::Entry(n)), below))
                        .collect::<async_graphql::Result<Vec<_>>>()?,
                ))
            }
            TypeRef::Named(name) if self.abstracts.contains_key(name.as_ref()) => {
                let graphs = &self.abstracts[name.as_ref()];
                let graph = graphs.iter().find(|graph| same(graph, &item.source.graph));
                let ty = graph
                    .unwrap_or(&graphs[0])
                    .concrete_type(name, value)
                    .ok_or_else(|| Error::new("missing abstract type discriminator"))?;
                below.count()?;
                Ok(FieldValue::owned_any(item).with_type(ty))
            }
            TypeRef::Named(name) if self.objects.contains(name.as_ref()) => {
                below.count()?;
                Ok(FieldValue::owned_any(item))
            }
            TypeRef::Named(name) if self.enums.contains(name.as_ref()) => {
                let text = value
                    .as_str()
                    .ok_or_else(|| Error::new("expected enum name"))?;
                below.leaf(&item)?;
                Ok(FieldValue::value(ConstValue::Enum(Name::new(text))))
            }
            _ => {
                below.leaf(&item)?;
                Ok(FieldValue::value(ConstValue::from_json(value.clone())?))
            }
        }
    }
}

/// Whether the operation has no other field at its root.
fn is_alone(ctx: &ResolverContext<'_>) -> bool {
    let operation = &ctx.ctx.query_env.operation.node;
    let items = &operation.selection_set.node.items;
    matches!(&items[..], [item] if matches!(item.node, Selection::Field(_)))
}

/// A subgraph that defines a field.
pub(crate) struct Owner {
    graph: Arc<dyn Subgraph>,
    /// Whether it has a resolver for the field.
    pub custom: bool,
    /// See [`Inputs::conversions`].
    inputs: Value,
}
impl Owner {
    fn new(graph: Arc<dyn Subgraph>, custom: bool, field: &Resolved, catalog: &Catalog) -> Self {
        let converts = |leaf: &str| graph.converts(leaf);
        let inputs = match graph.needs_info() {
            true => catalog.inputs.conversions(&field.arguments, &converts),
            false => Value::Null,
        };
        Self {
            graph,
            custom,
            inputs,
        }
    }
}

fn field(
    parent: String,
    def: &FieldDefinition,
    owners: Vec<Arc<dyn Subgraph>>,
    catalog: Arc<Catalog>,
) -> (Arc<Member>, Field) {
    let name = def.name.node.to_string();
    let ty = type_ref(&def.ty.node);
    let root = matches!(parent.as_str(), "Query" | "Mutation");
    let resolved = Arc::new(Resolved::new(parent, def));
    let owners = owners
        .into_iter()
        .map(|graph| {
            let custom = root || graph.custom_field(&resolved.parent, &name);
            Owner::new(graph, custom, &resolved, &catalog)
        })
        .collect();
    let step: Arc<str> = name.as_str().into();
    let member = Arc::new(Member {
        name: name.clone(),
        ty: ty.clone(),
        owners,
    });
    let known = member.clone();
    let mut field = Field::new(name, ty, move |ctx| {
        let step = step.clone();
        let member = member.clone();
        let resolved = resolved.clone();
        let catalog = catalog.clone();
        FieldFuture::new(async move {
            let item = ctx.parent_value.downcast_ref::<Item>();
            let owner = member.owner(item.map(|item| &item.source.graph));
            let (graph, ty) = (&owner.graph, &member.ty);
            let answer = ctx.data_opt::<Answer>();
            let item = if owner.custom {
                // An answer has many fields without this part, and it is large.
                let result = Box::pin(async {
                    let Resolved { parent, name, .. } = &*resolved;
                    let (session, request) = context(&ctx, &resolved, &catalog, owner)?;
                    let mutation = request.operation == OperationKind::Mutation;
                    let writes = changes(mutation, ctx.path_node.as_ref());
                    // Each row of a list can have a copy of these at the same
                    // time. Those of a root field are a part of the request.
                    let _asked = match root || writes {
                        true => None,
                        false => {
                            let own = |value| hold(answer, value, || weigh(value));
                            // Code outside of this program gets the object too.
                            let parent = item.filter(|_| graph.needs_info());
                            let copy = |item: &Item| hold(answer, item.value(), || item.weigh());
                            Some((
                                own(&request.arguments)?,
                                own(&request.selection)?,
                                own(&request.info)?,
                                parent.map(copy).transpose()?,
                            ))
                        }
                    };
                    // Before it does anything outside of the store.
                    if parent == "Mutation"
                        && let Some(to) = session.host.reactor.store().moved_to()
                    {
                        return Err(graphql_error(Refusal::moved(&to).into()));
                    }
                    let answer = answer.filter(|_| mutation);
                    if let Some(answer) = answer {
                        answer.changes();
                        if writes {
                            answer.begins();
                        }
                    }
                    let result = graph.resolve(&session, request).await;
                    // If another server can have the lease, a read can miss what
                    // the caller may see. A write that is done stays done, wherever
                    // its field is, and nobody repeats it because of a field below it.
                    let sure = result.is_ok() && mutation;
                    let result = if sure || session.host.reactor.store().readable() {
                        result
                    } else {
                        // Only an error about a write of this caller stays.
                        let own = result.err();
                        let own = own.filter(|error| unconfirmed(error).is_some());
                        Err(own.unwrap_or_else(|| {
                            let store = session.host.reactor.store();
                            let known = store.outage();
                            known
                                .unwrap_or_else(|| {
                                    StoreError::LeaseLost("before the answer".into())
                                })
                                .into()
                        }))
                    };
                    let result = result.map_err(|error| session.with_accepted(error));
                    let place = Place {
                        graph: graph.as_ref(),
                        parent,
                        field: name,
                    };
                    let value = result.map_err(|error| place.failed(&session.host, error))?;
                    // The change is done, and only its answer needs memory.
                    if let Some(ticket) = ctx.data_opt::<Ticket>()
                        && parent == "Mutation"
                        && is_alone(&ctx)
                    {
                        ticket.ease();
                    }
                    let held = match returned(ctx.data_opt(), &value) {
                        // The parts that the client asked for can be small.
                        Err(_) if writes => None,
                        held => held.map_err(no_place)?,
                    };
                    // Nothing refused this field before it ran.
                    if let Some(answer) = answer
                        && writes
                        && let Some(fields) = Copies::of(ctx.data_opt(), &ctx.item.node)
                    {
                        answer.runs(fields).map_err(no_place)?;
                    }
                    let graph = graph.clone();
                    let source = Arc::new(Source::new(value, graph, held));
                    Ok(Item {
                        source,
                        path: vec![],
                    })
                })
                .await;
                match result {
                    Ok(item) => item,
                    Err(err) if !matches!(ty, TypeRef::NonNull(_)) => {
                        ctx.add_error(ctx.set_error_path(err.into_server_error(ctx.item.pos)));
                        return Ok(None);
                    }
                    Err(err) => return Err(err),
                }
            } else {
                let item = ctx.parent_value.try_downcast_ref::<Item>()?;
                // Code outside of this program gives each alias its own value.
                let own = ctx.field().alias().map(|alias| format!("{alias}:{step}"));
                match own.filter(|own| item.value().get(own).is_some()) {
                    Some(own) => item.at(Step::Field(own.into())),
                    None => item.at(Step::Field(step)),
                }
            };
            if item.value().is_null() {
                return Ok(None);
            }
            if let Some(finished) = ctx.data_opt::<Finished>()
                && let Some(path) = &ctx.ctx.path_node
                && catalog.has_fields(ty.type_name())
                && let Some(answer) =
                    Box::pin(direct::answer(ctx.ctx, finished, &catalog, ty, &item, None)).await
            {
                finished.put(Spot::Field(std::ptr::from_ref(path).addr()), answer);
                // The extension has the answer. An empty list is no error.
                let list = ty.to_string().trim_end_matches('!').ends_with(']');
                return Ok(list.then(|| FieldValue::list(Vec::<FieldValue<'_>>::new())));
            }
            Ok(Some(catalog.field(ty, item, &Below::new(answer, &ctx))?))
        })
    });
    if let Some(description) = &def.description {
        field = field.description(&description.node);
    }
    for arg in &def.arguments {
        field = field.argument(input(&arg.node));
    }
    if let Some(reason) = deprecated(&def.directives) {
        field = field.deprecation(reason);
    }
    (known, field)
}

/// Tells when all fields of a subscription listen. Put it into the request.
#[derive(Clone, Default)]
pub(crate) struct Listening(Arc<Mutex<(usize, usize)>>);
struct Beginning(Listening);
impl Listening {
    fn counts(&self) -> std::sync::MutexGuard<'_, (usize, usize)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn begin(&self) -> Beginning {
        self.counts().0 += 1;
        Beginning(self.clone())
    }
    pub fn all(&self) -> bool {
        let (begun, done) = *self.counts();
        begun > 0 && begun == done
    }
}
impl Drop for Beginning {
    fn drop(&mut self) {
        self.0.counts().1 += 1;
    }
}

/// Why the server ends a subscription.
fn ended(code: &str) -> Error {
    graphql_error(Refusal::new(code, code.into()).into())
}
fn subscription(
    def: &FieldDefinition,
    graph: Arc<dyn Subgraph>,
    catalog: Arc<Catalog>,
    lifetime: ph_sdk::CancellationToken,
) -> gql::SubscriptionField {
    let name = def.name.node.to_string();
    let ty = type_ref(&def.ty.node);
    let resolved = Resolved::new("Subscription".into(), def);
    let owner = Owner::new(graph.clone(), true, &resolved, &catalog);
    let field_of = Arc::new((resolved, owner));
    let mut field = gql::SubscriptionField::new(name.clone(), ty.clone(), move |ctx| {
        let graph = graph.clone();
        let field_of = field_of.clone();
        let name = name.clone();
        let ty = ty.clone();
        let catalog = catalog.clone();
        let lifetime = lifetime.clone();
        SubscriptionFieldFuture::new(async move {
            let listening = ctx.data_opt::<Listening>().map(Listening::begin);
            let (session, request) = context(&ctx, &field_of.0, &catalog, &field_of.1)?;
            let failed = {
                let (graph, field, host) = (graph.clone(), name.clone(), session.host.clone());
                move |error| {
                    let place = Place {
                        graph: graph.as_ref(),
                        parent: "Subscription",
                        field: &field,
                    };
                    place.failed(&host, error)
                }
            };
            // Retire only the affected package when a schema changes.
            // An already running query may finish against its old snapshot.
            let answer = ctx.data_opt::<Answer>().cloned();
            let weight = Below::new(answer.as_ref(), &ctx).weight;
            let stream = tokio::select! {
                biased;
                _=session.host.shutdown.cancelled()=>return Err(ended("SERVER_SHUTDOWN")),
                _=lifetime.cancelled()=>return Err(ended("SUBGRAPH_RETIRED")),
                result=graph.subscribe(session.clone(),request)=>result.map_err(&failed)?,
            };
            let stream = stream
                .take_until(lifetime.child_token().cancelled_owned())
                .take_until(session.host.shutdown.child_token().cancelled_owned());
            drop(listening);
            let ctx = ctx.ctx;
            Ok(async_stream::try_stream! {
                let mut stream = std::pin::pin!(stream);
                let finished = ctx.data_opt::<Finished>();
                let mut plan = None;
                while let Some(result) = stream.next().await {
                    session.valid().map_err(graphql_error)?;
                    let value = result.map_err(&failed)?;
                    let held = returned(answer.as_ref(), &value).map_err(no_place)?;
                    let source = Arc::new(Source::new(value, graph.clone(), held));
                    let item = Item { source, path: vec![] };
                    if let Some(finished) = finished
                        && !item.value().is_null()
                        && let Some(answer) = direct::answer(ctx, finished, &catalog, &ty, &item, Some(&mut plan)).await
                    {
                        finished.put(Spot::Event(std::ptr::from_ref(&ctx.item.node).addr()), answer);
                        yield FieldValue::value(ConstValue::Null);
                        continue;
                    }
                    let answer = answer.as_ref();
                    yield catalog.field(&ty, item, &Below { answer, weight })?;
                }
            })
        })
    });
    for arg in &def.arguments {
        field = field.argument(input(&arg.node));
    }
    field
}

type Definition = (TypeDefinition, Arc<dyn Subgraph>);

fn is_root(name: &str) -> bool {
    matches!(name, "Query" | "Mutation" | "Subscription")
}

/// What a client can see of a type, without the order and the descriptions.
#[derive(Default, PartialEq)]
struct Shape {
    kind: &'static str,
    interfaces: BTreeSet<String>,
    members: BTreeMap<String, String>,
}
impl Shape {
    fn new<'a>(definitions: impl Iterator<Item = &'a TypeDefinition>) -> Self {
        let argument = |v: &InputValueDefinition| match &v.default_value {
            Some(default) => format!("{} = {}", v.ty.node, default.node),
            None => v.ty.node.to_string(),
        };
        let mut shape = Self::default();
        for definition in definitions {
            let (kind, fields, interfaces) = match &definition.kind {
                TypeKind::Object(o) => ("object", &o.fields[..], &o.implements[..]),
                TypeKind::Interface(i) => ("interface", &i.fields[..], &i.implements[..]),
                TypeKind::Scalar => ("scalar", &[][..], &[][..]),
                TypeKind::Union(union) => {
                    let names = union.members.iter().map(|m| m.node.to_string());
                    shape.members.extend(names.map(|n| (n, String::new())));
                    ("union", &[][..], &[][..])
                }
                TypeKind::Enum(items) => {
                    let names = items.values.iter().map(|v| v.node.value.node.to_string());
                    shape.members.extend(names.map(|n| (n, String::new())));
                    ("enum", &[][..], &[][..])
                }
                TypeKind::InputObject(object) => {
                    let fields = object.fields.iter().map(|f| &f.node);
                    let fields = fields.map(|f| (f.name.node.to_string(), argument(f)));
                    shape.members.extend(fields);
                    ("input", &[][..], &[][..])
                }
            };
            shape.kind = kind;
            shape
                .interfaces
                .extend(interfaces.iter().map(|i| i.node.to_string()));
            for field in fields.iter().map(|f| &f.node) {
                let arguments = field.arguments.iter().map(|a| &a.node);
                let arguments: BTreeMap<_, _> = arguments
                    .map(|a| (a.name.node.to_string(), argument(a)))
                    .collect();
                let text = format!("{} {arguments:?}", field.ty.node);
                shape.members.insert(field.name.node.to_string(), text);
            }
        }
        shape
    }
}

/// Check that these definitions of one type fit together, and put the complete
/// ones before the extensions.
fn reconcile(name: &str, entries: &mut [Definition]) -> Result<()> {
    if !is_root(name) {
        entries.sort_by_key(|(def, _)| def.extend);
    }
    if let Some((def, graph)) = entries.iter().find(|(def, _)| {
        entries.len() > 1 && def.extend && !matches!(def.kind, TypeKind::Object(_))
    }) {
        let kind = Shape::new([def].into_iter()).kind;
        anyhow::bail!(
            "{} extends the {kind} {name} of another subgraph, which is possible only for object types",
            label(graph.as_ref())
        );
    }
    let all = |graph: &Arc<dyn Subgraph>| {
        let own = entries.iter().filter(|(_, other)| same(graph, other));
        Shape::new(own.map(|(def, _)| def))
    };
    let (first, rest) = entries.split_first().context("undefined type")?;
    for (def, graph) in rest {
        if is_root(name) || def.extend || matches!(def.kind, TypeKind::Scalar) {
            ensure!(
                Shape::new([def].into_iter()).kind == Shape::new([&first.0].into_iter()).kind,
                "{} and {} use the name {name} for different kinds of GraphQL types",
                label(first.1.as_ref()),
                label(graph.as_ref())
            );
            continue;
        }
        ensure!(
            !same(&first.1, graph),
            "{} defines the GraphQL type {name} twice",
            label(graph.as_ref())
        );
        ensure!(
            all(&first.1) == all(graph),
            "{} and {} have different definitions of the GraphQL type {name}",
            label(first.1.as_ref()),
            label(graph.as_ref())
        );
    }
    Ok(())
}
type SharedField<'a> = (&'a FieldDefinition, Vec<Arc<dyn Subgraph>>);

/// The fields of an object, each with all subgraphs that define it.
fn fields<'a>(name: &str, entries: &'a [Definition]) -> Result<Vec<SharedField<'a>>> {
    let complete = |graph: &Arc<dyn Subgraph>| {
        let mut entries = entries.iter();
        !is_root(name) && entries.any(|(def, other)| !def.extend && same(graph, other))
    };
    let mut fields: Vec<SharedField<'_>> = vec![];
    for (def, graph) in entries {
        let TypeKind::Object(object) = &def.kind else {
            continue;
        };
        for field in &object.fields {
            let field = &field.node;
            let known = fields
                .iter_mut()
                .find(|(f, _)| f.name.node == field.name.node);
            let Some((_, owners)) = known else {
                fields.push((field, vec![graph.clone()]));
                continue;
            };
            // Each package has the whole type, so it can have each field once.
            ensure!(
                owners
                    .iter()
                    .all(|other| !same(other, graph) && complete(other))
                    && complete(graph),
                "{} and {} both define the GraphQL field {name}.{}",
                label(owners[0].as_ref()),
                label(graph.as_ref()),
                field.name.node
            );
            owners.push(graph.clone());
        }
    }
    Ok(fields)
}

fn compile(
    graphs: impl IntoIterator<Item = Arc<dyn Subgraph>>,
    lifetimes: &Lifetimes,
    discovery: Option<crate::discovery::Discovery>,
    max_cost: u64,
    scalars: &Owners,
) -> Result<gql::Schema> {
    let mut definitions: BTreeMap<String, Vec<Definition>> = BTreeMap::new();
    let mut catalog = Catalog::default();
    let service = discovery.as_ref().map(|d| d.service());
    let graphs: Subgraphs = graphs.into_iter().chain(service).collect();
    if graphs.iter().any(|graph| graph.needs_info()) {
        catalog.types = Some(Types::default());
    }
    let mut checks = Checks::new(scalars.clone());
    for graph in graphs {
        // A package can bring its own code for a scalar.
        let own = checks.own(graph.as_ref());
        let parsed = crate::text::parse_schema(graph.sdl())
            .with_context(|| format!("invalid schema of {}", label(graph.as_ref())))?;
        let types = parsed
            .definitions
            .into_iter()
            .filter_map(|item| match item {
                TypeSystemDefinition::Type(ty) => Some(ty.node),
                _ => None,
            });
        let types = crate::extend::merge(types.collect())
            .with_context(|| format!("invalid schema of {}", label(graph.as_ref())))?;
        for def in types {
            checks.insert(&def, &own);
            let name = def.name.node.to_string();
            if let Some(types) = &mut catalog.types {
                types.insert(&def, graph.as_ref());
            }
            match &def.kind {
                TypeKind::Object(_) => {
                    catalog.objects.insert(name.clone());
                }
                TypeKind::Interface(_) | TypeKind::Union(_) => {
                    let graphs = catalog.abstracts.entry(name.clone()).or_default();
                    graphs.push(graph.clone());
                }
                TypeKind::Enum(_) => {
                    catalog.enums.insert(name.clone());
                }
                TypeKind::InputObject(object) => catalog.inputs.insert(&name, &object.fields),
                TypeKind::Scalar => (),
            }
            let entries = definitions.entry(name).or_default();
            entries.push((def, graph.clone()));
        }
    }
    for (name, entries) in &mut definitions {
        reconcile(name, entries)?;
    }
    catalog.inputs.check()?;
    let catalog = Arc::new(catalog);
    let mut schema = gql::Schema::build(
        "Query",
        definitions.contains_key("Mutation").then_some("Mutation"),
        definitions
            .contains_key("Subscription")
            .then_some("Subscription"),
    )
    .extension(crate::weight::QueryWeight {
        max_cost,
        checks: Arc::new(checks),
    })
    .extension(crate::pace::Pace)
    .extension(crate::paths::Paths)
    .extension(crate::unions::UnionFragments)
    .limit_depth(32)
    .limit_complexity(crate::weight::MAX_SELECTIONS)
    .limit_recursive_depth(crate::weight::MAX_NESTING)
    .limit_directives(64);
    if let Some(discovery) = discovery {
        schema = schema.extension(discovery);
    }
    if !definitions.contains_key("Query") {
        schema = schema.register(gql::Object::new("Query").field(Field::new(
            "_ready",
            TypeRef::named_nn("Boolean"),
            |_| FieldFuture::from_value(Some(true.into())),
        )));
    }
    let mut members: HashMap<String, HashMap<_, _>> = HashMap::new();
    for (name, entries) in definitions {
        let def = &entries[0].0;
        match &def.kind {
            TypeKind::Scalar => {
                if !matches!(name.as_str(), "String" | "Int" | "ID" | "Float" | "Boolean") {
                    let mut scalar = gql::Scalar::new(name);
                    let mut texts = entries
                        .iter()
                        .filter_map(|(def, _)| def.description.as_ref());
                    if let Some(description) = texts.next() {
                        scalar = scalar.description(&description.node);
                    }
                    schema = schema.register(scalar);
                }
            }
            TypeKind::Enum(items) => {
                let mut en = gql::Enum::new(&name);
                if let Some(description) = &def.description {
                    en = en.description(&description.node);
                }
                for v in &items.values {
                    let mut item = gql::EnumItem::new(v.node.value.node.to_string());
                    if let Some(description) = &v.node.description {
                        item = item.description(&description.node);
                    }
                    if let Some(reason) = deprecated(&v.node.directives) {
                        item = item.deprecation(reason);
                    }
                    en = en.item(item)
                }
                schema = schema.register(en);
            }
            TypeKind::Union(union) => {
                let mut u = gql::Union::new(name);
                if let Some(description) = &def.description {
                    u = u.description(&description.node);
                }
                for item in &union.members {
                    u = u.possible_type(item.node.to_string());
                }
                schema = schema.register(u);
            }
            TypeKind::InputObject(object) => {
                let mut input_type = gql::InputObject::new(name);
                if let Some(description) = &def.description {
                    input_type = input_type.description(&description.node);
                }
                for f in &object.fields {
                    input_type = input_type.field(input(&f.node));
                }
                schema = schema.register(input_type);
            }
            TypeKind::Interface(interface) => {
                let mut iface = gql::Interface::new(name);
                if let Some(description) = &def.description {
                    iface = iface.description(&description.node);
                }
                for f in &interface.fields {
                    let mut sf = gql::InterfaceField::new(
                        f.node.name.node.to_string(),
                        type_ref(&f.node.ty.node),
                    );
                    if let Some(description) = &f.node.description {
                        sf = sf.description(&description.node);
                    }
                    for arg in &f.node.arguments {
                        sf = sf.argument(input(&arg.node));
                    }
                    iface = iface.field(sf);
                }
                schema = schema.register(iface);
            }
            TypeKind::Object(_) => {
                let mut obj = gql::Object::new(&name);
                if let Some(description) = &def.description {
                    obj = obj.description(&description.node);
                }
                let mut sub = gql::Subscription::new(&name);
                if let Some(description) = &def.description {
                    sub = sub.description(&description.node);
                }
                let interfaces = entries.iter().filter_map(|(def, _)| match &def.kind {
                    TypeKind::Object(object) => Some(&object.implements),
                    _ => None,
                });
                let mut names = BTreeSet::new();
                for interface in interfaces.flatten().map(|i| i.node.to_string()) {
                    if names.insert(interface.clone()) {
                        obj = obj.implement(interface);
                    }
                }
                for (def, owners) in fields(&name, &entries)? {
                    if name == "Subscription" {
                        let lifetime = lifetimes[owners[0].name()].clone();
                        let graph = owners[0].clone();
                        sub = sub.field(subscription(def, graph, catalog.clone(), lifetime));
                    } else {
                        let (member, field) = field(name.clone(), def, owners, catalog.clone());
                        let all = members.entry(name.clone()).or_default();
                        all.insert(member.name.clone(), member);
                        obj = obj.field(field);
                    }
                }
                if name == "Subscription" {
                    schema = schema.register(sub);
                } else {
                    schema = schema.register(obj);
                }
            }
        }
    }
    let _ = catalog.members.set(members);
    Ok(schema.finish()?)
}
