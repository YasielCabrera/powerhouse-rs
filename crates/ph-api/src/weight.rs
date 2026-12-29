//! Bound the work in a query before async-graphql sees it. The library
//! follows every copy of a fragment when it checks its own limits, so a
//! short query can ask for 2^30 visits. Measure each fragment once instead.
use crate::{
    http::{large::Handover, room::Answer},
    paths::Copies,
    scalars::{Checks, Found, Literals, Parsed, Uses},
    text::parse,
};
use async_graphql::{
    ErrorExtensionValues, Pos, Positioned, Request, Response, ServerError, ServerResult,
    ValidationResult, Value, Variables,
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextExecute, NextParseQuery,
        NextPrepareRequest, NextValidation,
    },
    registry::{MetaField, MetaType, Registry},
};
use async_graphql_parser::types::{
    ExecutableDocument, Field, OperationDefinition, OperationType, Selection, SelectionSet,
};
use async_graphql_value::{Name, Value as Input};
use async_trait::async_trait;
use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock},
};

/// Fields, fragments and spreads in one request after expansion.
pub(crate) const MAX_SELECTIONS: usize = 20_000;
/// Nested selection sets, counted through fragments.
pub(crate) const MAX_NESTING: usize = 64;

/// Bytes of arguments that a query may repeat. The library copies a variable
/// for each field that uses it. The values that a request contains are free.
const MAX_REPEATED: u64 = 64 * 1024 * 1024;
/// Cost of a field that calls a resolver. A plain field of its result is 1.
const RESOLVER: u64 = 100;
/// Cost of finding the rows of a list, before the rows themselves.
const LISTING: u64 = 2_000;
/// Cost of a field that looks at the channels of all peers, or of all peers of
/// a drive.
const CHANNELS: u64 = 20_000;
/// The fields of a query that do so.
const OF_CHANNELS: [&str; 2] = ["peerAgreement", "syncHolds"];
/// Rows to expect from a list without a page size.
const PAGE: u64 = 100;
/// The largest page that a resolver returns.
const MAX_PAGE: u64 = 10_000;

/// The standard codes for a request that never runs.
pub(crate) const PARSE_FAILED: &str = "GRAPHQL_PARSE_FAILED";
pub(crate) const VALIDATION_FAILED: &str = "GRAPHQL_VALIDATION_FAILED";
pub(crate) const BAD_USER_INPUT: &str = "BAD_USER_INPUT";
pub(crate) const RESOLUTION_FAILED: &str = "OPERATION_RESOLUTION_FAILURE";

pub(crate) struct QueryWeight {
    pub max_cost: u64,
    pub checks: Arc<Checks>,
}
impl ExtensionFactory for QueryWeight {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Admission {
            max_cost: self.max_cost,
            unusable: OnceLock::new(),
            checks: self.checks.clone(),
            scalars: OnceLock::new(),
            parsed: Parsed::default(),
        })
    }
}
struct Admission {
    max_cost: u64,
    /// Why a valid document cannot run: it has no operation of the requested
    /// name, or the variables do not fit.
    unusable: OnceLock<Vec<ServerError>>,
    checks: Arc<Checks>,
    /// The values of package scalars, and what is wrong in the text of the
    /// others.
    scalars: OnceLock<(Vec<Found>, Vec<ServerError>)>,
    parsed: Parsed,
}
#[async_trait]
impl Extension for Admission {
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        let mut request = next.run(ctx, request).await?;
        let variables = std::mem::take(&mut request.variables);
        let name = request.operation_name.clone();
        let handover = request.data.get(&TypeId::of::<Arc<Handover>>());
        let handover = handover
            .and_then(|h| h.downcast_ref::<Arc<Handover>>())
            .cloned();
        let doc = parse(&mut request)?;
        let mut copies = HashMap::new();
        let mutation =
            operation(doc, name.as_deref()).is_ok_and(|o| o.ty == OperationType::Mutation);
        aside(|| {
            let registry = &ctx.schema_env.registry;
            let result = check(doc, registry, &variables, self.max_cost, &mut copies);
            let _ = self.unusable.set(match operation(doc, name.as_deref()) {
                Ok(operation) => {
                    let mut literals = Literals {
                        registry,
                        operation,
                        variables: &variables,
                        checks: &self.checks,
                        uses: Uses::new(),
                        runs: true,
                        found: vec![],
                        errors: vec![],
                    };
                    // A document that is too large never runs.
                    if result.is_ok() {
                        literals.read(doc);
                    }
                    let mut found = literals.found;
                    let unusable = crate::variables::check(
                        operation,
                        &variables,
                        registry,
                        handover.as_deref(),
                        &self.checks.owners,
                        &literals.uses,
                        &mut found,
                    );
                    let _ = self.scalars.set((found, literals.errors));
                    unusable
                }
                Err(error) => vec![error],
            });
            result
        })?;
        request.variables = variables;
        request = request.data(Copies {
            fields: Arc::new(copies),
            mutation,
        });
        let answer = request.data.get(&TypeId::of::<Answer>());
        if let Some(answer) = answer.and_then(|answer| answer.downcast_ref::<Answer>())
            && crate::discovery::introspects(&request.query)
        {
            answer.expect(described(&ctx.schema_env.registry));
        }
        if self
            .scalars
            .get()
            .is_some_and(|(found, _)| !found.is_empty())
        {
            request = request.data(self.parsed.clone());
        }
        Ok(request)
    }
    async fn parse_query(
        &self,
        ctx: &ExtensionContext<'_>,
        query: &str,
        variables: &Variables,
        next: NextParseQuery<'_>,
    ) -> ServerResult<ExecutableDocument> {
        // The text is already parsed. What fails here is a limit.
        let parsed = next.run(ctx, query, variables).await;
        parsed.map_err(|error| coded(error, "QUERY_TOO_COMPLEX"))
    }
    async fn validation(
        &self,
        ctx: &ExtensionContext<'_>,
        next: NextValidation<'_>,
    ) -> Result<ValidationResult, Vec<ServerError>> {
        let unusable = self.unusable.get().cloned().unwrap_or_default();
        match aside(|| futures::executor::block_on(next.run(ctx))) {
            Ok(_) if !unusable.is_empty() => Err(unusable),
            Ok(result) => {
                let Some((found, errors)) = self.scalars.get() else {
                    return Ok(result);
                };
                let mut errors = errors.clone();
                if errors.is_empty() && !found.is_empty() {
                    errors = self.parsed.fill(found, &self.checks.owners).await;
                }
                errors.truncate(crate::variables::MAX_ERRORS);
                match errors.is_empty() {
                    true => Ok(result),
                    false => Err(errors),
                }
            }
            // The library reports the value of a variable here, at the
            // argument that uses it.
            Err(errors)
                if !unusable.is_empty()
                    && errors
                        .iter()
                        .all(|e| e.message.starts_with("Invalid value for argument")) =>
            {
                Err(unusable)
            }
            Err(errors) => Err(errors
                .into_iter()
                .map(|error| coded(error, VALIDATION_FAILED))
                .collect()),
        }
    }
    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        let mut response = next.run(ctx, name).await;
        let errors = std::mem::take(&mut response.errors).into_iter();
        response.errors = errors.map(|e| coded(e, "INTERNAL_SERVER_ERROR")).collect();
        response
    }
}

/// Whether a request was refused before a resolver ran. A resolver can give
/// the same code, but its error has a path.
pub(crate) fn invalid(response: &Response) -> bool {
    let codes = [
        PARSE_FAILED,
        VALIDATION_FAILED,
        BAD_USER_INPUT,
        RESOLUTION_FAILED,
    ];
    let mut errors = response.errors.iter();
    response.data == Value::Null
        && errors.any(|error| {
            let code = error.extensions.as_ref().and_then(|e| e.get("code"));
            error.path.is_empty()
                && matches!(code, Some(Value::String(code)) if codes.contains(&code.as_str()))
        })
}

pub(crate) fn operation<'a>(
    doc: &'a ExecutableDocument,
    name: Option<&str>,
) -> ServerResult<&'a OperationDefinition> {
    let unknown = match name {
        Some(name) => format!("Unknown operation named \"{name}\"."),
        None => "Must provide operation name if query contains multiple operations.".into(),
    };
    let mut named = doc
        .operations
        .iter()
        .filter(|(key, _)| name.is_none_or(|name| key.is_some_and(|key| key.as_str() == name)));
    match (named.next(), named.next()) {
        (Some((_, operation)), None) => Ok(&operation.node),
        _ => Err(refusal(unknown, RESOLUTION_FAILED, None)),
    }
}

/// Give an error of the library a code. Keep the one that it has.
pub(crate) fn coded(mut error: ServerError, code: &str) -> ServerError {
    let fields = error.extensions.get_or_insert_default();
    if fields.get("code").is_none() {
        fields.set("code", code);
    }
    error
}

/// Parsing and validation never wait, so a slow document would hold a runtime
/// thread. Hand the other tasks of that thread over first.
///
/// Each hand-over needs one more thread, and the runtime keeps it for as long as
/// there is work. So a burst of requests must not start a thread for each of
/// them. More of them than processors would not end earlier either.
#[cfg(feature = "native")]
pub(crate) fn aside<T>(work: impl FnOnce() -> T) -> T {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::runtime::{Handle, RuntimeFlavor};
    static AWAY: AtomicUsize = AtomicUsize::new(0);
    struct Away;
    impl Drop for Away {
        fn drop(&mut self) {
            AWAY.fetch_sub(1, SeqCst);
        }
    }
    let Ok(runtime) = Handle::try_current() else {
        return work();
    };
    let before = AWAY.fetch_add(1, SeqCst);
    let _away = Away;
    if runtime.runtime_flavor() == RuntimeFlavor::MultiThread
        && before < runtime.metrics().num_workers()
    {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}
/// The only thread cannot hand its other tasks over. The limits of the text and the
/// limits of the expanded query bound this work.
#[cfg(not(feature = "native"))]
pub(crate) fn aside<T>(work: impl FnOnce() -> T) -> T {
    work()
}

pub(crate) fn refusal(message: impl Into<String>, code: &str, pos: Option<Pos>) -> ServerError {
    let mut error = ServerError::new(message, pos);
    error
        .extensions
        .get_or_insert_with(ErrorExtensionValues::default)
        .set("code", code);
    error
}

/// About what a complete introspection of this schema weighs.
fn described(registry: &Registry) -> usize {
    /// A field with its type, which can be in a list and required.
    const ENTRY: usize = 5 * ph_wire::Weight::OBJECT;
    let entries = registry.types.values().map(|ty| match ty {
        MetaType::Object { fields, .. } | MetaType::Interface { fields, .. } => {
            1 + fields.values().map(|f| 1 + f.args.len()).sum::<usize>()
        }
        MetaType::InputObject { input_fields, .. } => 1 + input_fields.len(),
        MetaType::Enum { enum_values, .. } => 1 + enum_values.len(),
        MetaType::Union { possible_types, .. } => 1 + possible_types.len(),
        MetaType::Scalar { .. } => 1,
    });
    entries.sum::<usize>() * ENTRY
}

/// Refuse a document that selects or repeats too much. Its cost needs the
/// schema, and [`QueryWeight`] checks it later.
pub(crate) fn bound(doc: &ExecutableDocument, variables: &Variables) -> ServerResult<()> {
    let unknown = Registry::default();
    aside(|| check(doc, &unknown, variables, u64::MAX, &mut HashMap::new()))
}
fn check(
    doc: &ExecutableDocument,
    registry: &Registry,
    variables: &Variables,
    max_cost: u64,
    copies: &mut HashMap<Pos, usize>,
) -> ServerResult<()> {
    let mut scale = Scale {
        doc,
        copies,
        registry,
        variables,
        defaults: HashMap::new(),
        fragments: HashMap::new(),
        visited: 0,
        sizes: HashMap::new(),
        given: variables.values().map(constant).sum(),
    };
    let (mut total, mut values) = (0, 0_u64);
    for (name, operation) in doc.operations.iter() {
        let (definition, pos) = (&operation.node, operation.pos);
        // The variables of an operation can change the cost of a fragment.
        scale.fragments.clear();
        scale.defaults = defaults(definition);
        scale.sizes.clear();
        let root = match definition.ty {
            OperationType::Query => Some(registry.query_type.as_str()),
            OperationType::Mutation => registry.mutation_type.as_deref(),
            OperationType::Subscription => registry.subscription_type.as_deref(),
        };
        let weight = scale.set(root.unwrap_or_default(), &definition.selection_set.node, 0)?;
        total = weight.selections.saturating_add(total);
        bounded(total)?;
        values = values.saturating_add(weight.values);
        if values.saturating_sub(scale.given) > MAX_REPEATED {
            return Err(refusal(
                "Query is too complex. It repeats large arguments.",
                "QUERY_TOO_COMPLEX",
                Some(pos),
            ));
        }
        if weight.cost > max_cost {
            return Err(refusal(
                format!(
                    "Query is too complex. Its estimated cost is {} and the limit is {max_cost}.",
                    weight.cost
                ),
                "QUERY_TOO_COMPLEX",
                Some(pos),
            ));
        }
        if definition.ty == OperationType::Subscription {
            let mut names = HashSet::new();
            scale.outputs(
                &definition.selection_set.node,
                &mut names,
                &mut HashSet::new(),
            );
            if names.len() > 1 {
                let subject = match name {
                    Some(name) => format!("Subscription \"{name}\""),
                    None => "Anonymous Subscription".into(),
                };
                return Err(refusal(
                    format!("{subject} must select only one top level field."),
                    VALIDATION_FAILED,
                    Some(pos),
                ));
            }
        }
    }
    // Validation also walks the fragments that no operation uses.
    for name in doc.fragments.keys() {
        bounded(scale.fragment(name, 0)?.selections)?;
    }
    Ok(())
}
fn bounded(selections: usize) -> ServerResult<()> {
    if selections > MAX_SELECTIONS {
        return Err(refusal(
            format!("Query is too complex. It selects more than {MAX_SELECTIONS} fields."),
            "QUERY_TOO_COMPLEX",
            None,
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct Weight {
    selections: usize,
    /// Selection sets below this one.
    height: usize,
    /// Estimated work of one evaluation.
    cost: u64,
    /// Bytes of its arguments, with variables filled in.
    values: u64,
    /// The fields of the same object, with those of fragments.
    fields: usize,
}
/// Roughly the memory of one value.
const NODE: u64 = 32;
fn constant(value: &Value) -> u64 {
    match value {
        Value::String(text) => NODE + text.len() as u64,
        Value::List(items) => items.iter().fold(NODE, |sum, v| sum + constant(v)),
        Value::Object(fields) => {
            let sizes = fields.iter().map(|(k, v)| k.len() as u64 + constant(v));
            NODE + sizes.sum::<u64>()
        }
        _ => NODE,
    }
}
fn defaults(operation: &OperationDefinition) -> HashMap<&str, Value> {
    let definitions = operation.variable_definitions.iter();
    definitions
        .filter_map(|v| {
            let default = v.node.default_value.as_ref()?;
            Some((v.node.name.node.as_str(), default.node.clone()))
        })
        .collect()
}
struct Scale<'a> {
    doc: &'a ExecutableDocument,
    /// The fields in the selection of each field.
    copies: &'a mut HashMap<Pos, usize>,
    registry: &'a Registry,
    variables: &'a Variables,
    defaults: HashMap<&'a str, Value>,
    fragments: HashMap<&'a str, Weight>,
    visited: usize,
    sizes: HashMap<&'a str, u64>,
    /// Bytes of all values in the request itself.
    given: u64,
}
impl<'a> Scale<'a> {
    fn set(&mut self, parent: &str, set: &'a SelectionSet, depth: usize) -> ServerResult<Weight> {
        let registry = self.registry;
        let mut weight = Weight::default();
        for item in &set.items {
            self.visited += 1;
            bounded(self.visited)?;
            let nested = match &item.node {
                Selection::Field(field) => {
                    let set = &field.node.selection_set.node;
                    let name = field.node.name.node.as_str();
                    let ty = registry.types.get(parent);
                    let definition = ty.and_then(|ty| ty.field_by_name(name));
                    let child = definition
                        .and_then(|field| registry.concrete_type_by_name(&field.ty))
                        .map_or("", |ty| ty.name());
                    let nested = (!set.items.is_empty())
                        .then(|| self.nested(child, set, depth, item.pos))
                        .transpose()?;
                    if let Some(nested) = nested {
                        // Two fields can have one position, because a single
                        // `\r` begins no line there.
                        let most = self.copies.entry(field.node.name.pos).or_default();
                        *most = nested.fields.max(*most);
                    }
                    let below = nested.map_or(0, |n| n.cost);
                    let price = self.price(parent, definition, &field.node, below);
                    weight.cost = weight.cost.saturating_add(price);
                    weight.fields += 1;
                    let own = |n| Weight {
                        cost: 0,
                        fields: 0,
                        ..n
                    };
                    nested.map(own)
                }
                Selection::InlineFragment(fragment) => {
                    let condition = fragment.node.type_condition.as_ref();
                    let parent = condition.map_or(parent, |c| c.node.on.node.as_str());
                    let set = &fragment.node.selection_set.node;
                    Some(self.nested(parent, set, depth, item.pos)?)
                }
                // Validation reports the name of a missing fragment.
                Selection::FragmentSpread(spread) => {
                    match self.doc.fragments.get(&spread.node.fragment_name.node) {
                        Some(_) => {
                            shallow(depth + 1, item.pos)?;
                            let name = spread.node.fragment_name.node.as_str();
                            let weight = self.fragment(name, depth + 1)?;
                            shallow(depth + 1 + weight.height, item.pos)?;
                            Some(weight)
                        }
                        None => None,
                    }
                }
            };
            let mut arguments = match &item.node {
                Selection::Field(field) => self.arguments(&field.node.arguments),
                _ => 0,
            };
            for directive in item.node.directives() {
                let used = self.arguments(&directive.node.arguments);
                arguments = arguments.saturating_add(used);
            }
            weight.values = weight.values.saturating_add(arguments);
            weight.selections = weight.selections.saturating_add(1);
            if let Some(nested) = nested {
                weight.selections = weight.selections.saturating_add(nested.selections);
                weight.height = weight.height.max(nested.height + 1);
                weight.cost = weight.cost.saturating_add(nested.cost);
                weight.values = weight.values.saturating_add(nested.values);
                weight.fields = weight.fields.saturating_add(nested.fields);
            }
        }
        Ok(weight)
    }
    fn nested(
        &mut self,
        parent: &str,
        set: &'a SelectionSet,
        depth: usize,
        pos: Pos,
    ) -> ServerResult<Weight> {
        shallow(depth + 1, pos)?;
        self.set(parent, set, depth + 1)
    }
    fn arguments(&mut self, arguments: &'a [(Positioned<Name>, Positioned<Input>)]) -> u64 {
        arguments.iter().fold(0, |sum, (_, value)| {
            sum.saturating_add(self.size(&value.node))
        })
    }
    /// Bytes of an argument. A literal is a given value, a variable repeats one.
    fn size(&mut self, value: &'a Input) -> u64 {
        let own = match value {
            Input::Variable(name) => {
                if let Some(size) = self.sizes.get(name.as_str()) {
                    return *size;
                }
                let size = match self.variables.get(name) {
                    Some(value) => constant(value),
                    None => {
                        let size = self.defaults.get(name.as_str()).map_or(NODE, constant);
                        self.given = self.given.saturating_add(size);
                        size
                    }
                };
                self.sizes.insert(name.as_str(), size);
                return size;
            }
            Input::String(text) => NODE + text.len() as u64,
            Input::List(items) => {
                return items
                    .iter()
                    .fold(NODE, |sum, item| sum.saturating_add(self.size(item)));
            }
            Input::Object(fields) => {
                return fields.iter().fold(NODE, |sum, (name, item)| {
                    sum.saturating_add(name.len() as u64)
                        .saturating_add(self.size(item))
                });
            }
            _ => NODE,
        };
        self.given = self.given.saturating_add(own);
        own
    }
    /// Only root fields and fields with arguments call a resolver. The rest
    /// read a value that is already loaded.
    fn price(&self, parent: &str, field: Option<&MetaField>, call: &Field, below: u64) -> u64 {
        // Introspection reads the schema, which is already in memory.
        let field = field.filter(|f| !parent.starts_with("__") && !f.name.starts_with("__"));
        let Some(field) = field else {
            return below.saturating_add(1);
        };
        let root = [
            &self.registry.mutation_type,
            &self.registry.subscription_type,
        ]
        .into_iter()
        .flatten()
        .chain([&self.registry.query_type])
        .any(|name| name == parent);
        if !root && field.args.is_empty() {
            return below.saturating_add(1);
        }
        if root && OF_CHANNELS.contains(&field.name.as_str()) {
            return CHANNELS.saturating_add(below);
        }
        let paged = ["paging", "limit", "first"]
            .into_iter()
            .find(|name| field.args.contains_key(*name));
        if paged.is_none() && !field.ty.starts_with('[') {
            return RESOLVER.saturating_add(below);
        }
        let rows = paged
            .and_then(|name| self.integer(call.get_argument(name).map(|v| &v.node)?))
            // The resolvers read 0 as "not set".
            .filter(|rows| *rows > 0)
            .unwrap_or(PAGE)
            .min(MAX_PAGE);
        LISTING.saturating_add(rows.saturating_mul(below.max(1)))
    }
    /// The page size in `limit: 10`, `paging: {limit: 10}` or a variable.
    fn integer(&self, value: &Input) -> Option<u64> {
        match value {
            Input::Number(number) => number.as_u64(),
            Input::Object(fields) => match fields.get("limit")? {
                Input::Object(_) => None,
                limit => self.integer(limit),
            },
            Input::Variable(name) => {
                let given = self.variables.get(name);
                let value = given.or_else(|| self.defaults.get(name.as_str()))?;
                match value {
                    Value::Number(number) => number.as_u64(),
                    Value::Object(fields) => match fields.get("limit")? {
                        Value::Number(number) => number.as_u64(),
                        _ => None,
                    },
                    _ => None,
                }
            }
            _ => None,
        }
    }
    /// Names of the top level fields in a response.
    fn outputs(
        &self,
        set: &'a SelectionSet,
        names: &mut HashSet<&'a str>,
        seen: &mut HashSet<&'a str>,
    ) {
        for item in &set.items {
            match &item.node {
                Selection::Field(field) => {
                    names.insert(field.node.response_key().node.as_str());
                }
                Selection::InlineFragment(fragment) => {
                    self.outputs(&fragment.node.selection_set.node, names, seen)
                }
                Selection::FragmentSpread(spread) => {
                    let name = &spread.node.fragment_name.node;
                    if seen.insert(name.as_str())
                        && let Some(fragment) = self.doc.fragments.get(name)
                    {
                        self.outputs(&fragment.node.selection_set.node, names, seen)
                    }
                }
            }
        }
    }
    fn fragment(&mut self, name: &str, depth: usize) -> ServerResult<Weight> {
        if let Some(weight) = self.fragments.get(name) {
            return Ok(*weight);
        }
        // A cycle never completes a fragment. It ends at the nesting limit.
        let Some((name, fragment)) = self.doc.fragments.get_key_value(name) else {
            return Ok(Weight::default());
        };
        let parent = fragment.node.type_condition.node.on.node.as_str();
        let weight = self.set(parent, &fragment.node.selection_set.node, depth)?;
        self.fragments.insert(name, weight);
        Ok(weight)
    }
}
fn shallow(depth: usize, pos: Pos) -> ServerResult<()> {
    if depth > MAX_NESTING {
        return Err(refusal(
            format!("The recursion depth of the query cannot be greater than `{MAX_NESTING}`"),
            "QUERY_TOO_COMPLEX",
            Some(pos),
        ));
    }
    Ok(())
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering::SeqCst},
        time::Duration,
    };

    #[test]
    fn a_burst_of_requests_does_not_start_a_thread_for_each() {
        let threads = Arc::new(AtomicUsize::new(0));
        let started = threads.clone();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .on_thread_start(move || {
                started.fetch_add(1, SeqCst);
            })
            .build()
            .unwrap();
        runtime.block_on(async {
            let work = || aside(|| std::thread::sleep(Duration::from_millis(5)));
            let all = (0..100).map(|_| tokio::spawn(async move { work() }));
            futures::future::try_join_all(all).await.unwrap();
        });
        // Two workers and one more for each, or a few while they change places.
        assert!(threads.load(SeqCst) < 20, "{threads:?}");
    }
}
