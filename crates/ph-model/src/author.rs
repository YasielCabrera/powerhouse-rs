use crate::{
    DomainError, Model, ModelError, Record, Reducer, Result, Transition, TypeSet, Usage, Value,
    contract, definition_id, json, types,
};
use crate::{
    likeness::{Likeness, likeness},
    naming, values,
};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;

/// Child-document signals emitted by document-model reducers. The Reactor
/// decides when a newly accepted transition may apply these effects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(
    tag = "type",
    content = "input",
    rename_all = "SCREAMING_SNAKE_CASE",
    rename_all_fields = "camelCase"
)]
pub enum Signal {
    /// Create a child.
    CreateChildDocument {
        /// The ID of the new document.
        id: String,
        /// Its document type.
        document_type: String,
    },
    /// Delete a child.
    DeleteChildDocument {
        /// The ID of the child.
        id: String,
    },
    /// Copy a child.
    CopyChildDocument {
        /// The ID of the child.
        id: String,
        /// The ID of the copy.
        new_id: String,
    },
}

/// What a typed reducer gets besides the state and its input.
pub struct ReducerContext<'a> {
    /// The signed action, with its ID, timestamp and context.
    pub action: &'a Value,
    dispatches: Vec<Value>,
}

impl ReducerContext<'_> {
    /// Ask the Reactor to create, delete or copy a child document.
    pub fn signal(&mut self, signal: Signal) {
        self.dispatch(json!(signal));
    }
    /// Send another action after this one.
    pub fn dispatch(&mut self, action: Value) {
        self.dispatches.push(action);
    }
}

/// A state or an input without fields.
#[derive(Default, Serialize, serde::Deserialize, ph_model_derive::ModelType)]
pub struct Empty {}

/// A stable example key and the exact JSON string stored with the model.
#[derive(Debug, Clone)]
pub struct Example {
    /// The name of the example. It must be unique in its place.
    pub key: String,
    /// The example as JSON text.
    pub value: String,
}

impl Example {
    /// Encode a value as an example.
    pub fn new(key: impl Into<String>, value: impl Serialize) -> Result<Self> {
        Ok(Self {
            key: key.into(),
            value: values::stringify(&value).map_err(|e| ModelError::Invalid(e.to_string()))?,
        })
    }
}

/// Texts and examples of one operation. Generators and editors read them.
#[derive(Debug, Clone, Default)]
pub struct OperationInfo {
    /// What the operation does.
    pub description: Option<String>,
    /// What the input holds.
    pub input_description: Option<String>,
    /// A template for a generated description.
    pub template: Option<String>,
    /// A template for the source of the reducer.
    pub reducer_template: Option<String>,
    /// Example inputs.
    pub examples: Vec<Example>,
}

fn examples(id: &str, kind: &str, path: &[&str], examples: &[Example]) -> Result<Vec<Value>> {
    examples
        .iter()
        .map(|example| {
            let mut parts = path.to_vec();
            parts.push(&example.key);
            let identity = definition_id(id, kind, &parts)?;
            Ok(json!({"id":identity,"key":example.key,"value":example.value}))
        })
        .collect()
}

/// Declares a model: its states, its operations and their reducers.
pub struct ModelBuilder<G, L = Empty> {
    inner: Declaration,
    marker: PhantomData<fn() -> (G, L)>,
}

struct Declaration {
    id: String,
    name: String,
    graph_ql: String,
    version: u32,
    description: String,
    author: String,
    website: Option<String>,
    extension: String,
    types: TypeSet,
    scalars: Vec<crate::Scalar>,
    global: State,
    local: State,
    operations: Vec<Operation>,
    errors: Vec<(String, String, String, Option<String>)>,
    /// By the name of the error.
    templates: BTreeMap<String, String>,
    operation_info: BTreeMap<String, OperationInfo>,
    module_descriptions: BTreeMap<String, String>,
    state_examples: BTreeMap<String, Vec<Example>>,
    changes: Vec<String>,
    upgrade: Option<(u32, Arc<crate::Migration>)>,
}

type Validate = fn(&Value) -> Result<()>;

struct State {
    root: Value,
    initial: Result<String>,
    validate: Validate,
}

struct Operation {
    module: String,
    key: String,
    scope: &'static str,
    fields: Vec<Value>,
    input_description: Option<&'static str>,
    validate: Validate,
    reduce: Arc<Reducer>,
}

fn decode_state<S: DeserializeOwned>(state: &Value) -> Result<S> {
    S::deserialize(state).map_err(|e| ModelError::Invalid(format!("invalid typed state: {e}")))
}

fn decode_input<I: Record + DeserializeOwned>(input: &Value) -> Result<I> {
    let mut input = input.clone();
    I::input_defaults(&mut input);
    serde_json::from_value(input)
        .map_err(|e| ModelError::Invalid(format!("invalid operation input: {e}")))
}

fn state<S: Record + Serialize + DeserializeOwned>(
    types: &mut TypeSet,
    root: &str,
    initial: S,
) -> State {
    State {
        root: types.record::<S>(root, Usage::State),
        validate: |value| decode_state::<S>(value).map(drop),
        initial: values::stringify(&initial).map_err(|err| ModelError::Invalid(err.to_string())),
    }
}

impl<G: Record + Serialize + DeserializeOwned> ModelBuilder<G> {
    /// Start a model without a local state. `initial` is the global state of a
    /// new document.
    pub fn new(id: impl Into<String>, name: impl Into<String>, version: u32, initial: G) -> Self {
        let id = id.into();
        let name = name.into();
        let graph_ql = naming::pascal(&name);
        let extension = graph_ql.to_lowercase();
        let mut types = TypeSet::default();
        let global = state(&mut types, &format!("{graph_ql}State"), initial);
        Self {
            inner: Declaration {
                id,
                name,
                graph_ql,
                version,
                description: String::new(),
                author: "Anonymous".into(),
                website: None,
                extension,
                types,
                scalars: vec![],
                global,
                local: State {
                    root: Value::Null,
                    initial: Ok("{}".into()),
                    validate: |_| Ok(()),
                },
                operations: vec![],
                errors: vec![],
                templates: BTreeMap::new(),
                operation_info: BTreeMap::new(),
                module_descriptions: BTreeMap::new(),
                state_examples: BTreeMap::new(),
                changes: vec![],
                upgrade: None,
            },
            marker: PhantomData,
        }
    }

    /// Add a state for the scope `local`, with its own history.
    pub fn local_state<L: Record + Serialize + DeserializeOwned>(
        mut self,
        initial: L,
    ) -> ModelBuilder<G, L> {
        self.inner.local = state(
            &mut self.inner.types,
            &format!("{}LocalState", self.inner.graph_ql),
            initial,
        );
        ModelBuilder {
            inner: self.inner,
            marker: PhantomData,
        }
    }
}

impl<G: Record + Serialize + DeserializeOwned, L> ModelBuilder<G, L> {
    /// Add an operation that changes the global state.
    pub fn global<I: Record + DeserializeOwned>(
        mut self,
        module: &str,
        key: &str,
        reduce: impl Fn(&mut G, I, &mut ReducerContext<'_>) -> std::result::Result<(), DomainError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.inner.operation("global", module, key, reduce);
        self
    }
}
impl<G, L: Record + Serialize + DeserializeOwned> ModelBuilder<G, L> {
    /// Add an operation that changes the local state.
    pub fn local<I: Record + DeserializeOwned>(
        mut self,
        module: &str,
        key: &str,
        reduce: impl Fn(&mut L, I, &mut ReducerContext<'_>) -> std::result::Result<(), DomainError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.inner.operation("local", module, key, reduce);
        self
    }
}

impl<G: Serialize, L: Serialize> ModelBuilder<G, L> {
    /// Transform both the original and the current pair of scopes. Document
    /// identity, authorization, protocol stamps and history stay with the host.
    pub fn upgrade_from<OldG: DeserializeOwned, OldL: DeserializeOwned>(
        mut self,
        from: u32,
        convert: impl Fn(OldG, OldL, &Value, &Value) -> std::result::Result<(G, L), DomainError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let upgrade = move |doc: &Value, action: &Value| {
            let mut next = doc.clone();
            for bag in ["state", "initialState"] {
                let global = OldG::deserialize(&doc[bag]["global"]).map_err(|e| {
                    ModelError::Host(format!("invalid {bag}.global before migration: {e}"))
                })?;
                let local = OldL::deserialize(&doc[bag]["local"]).map_err(|e| {
                    ModelError::Host(format!("invalid {bag}.local before migration: {e}"))
                })?;
                let (global, local) = convert(global, local, doc, action)?;
                next[bag]["global"] =
                    serde_json::to_value(global).map_err(|e| ModelError::Host(e.to_string()))?;
                next[bag]["local"] =
                    serde_json::to_value(local).map_err(|e| ModelError::Host(e.to_string()))?;
            }
            Ok(next)
        };
        self.inner.upgrade = Some((from, Arc::new(upgrade)));
        self
    }
}

impl<G, L> ModelBuilder<G, L> {
    /// Describe the model.
    pub fn description(mut self, text: impl Into<String>) -> Self {
        self.inner.description = text.into();
        self
    }
    /// The file extension of an exported document.
    pub fn extension(mut self, extension: impl Into<String>) -> Self {
        self.inner.extension = extension.into();
        self
    }
    /// The name of the author.
    pub fn author(mut self, name: impl Into<String>) -> Self {
        self.inner.author = name.into();
        self
    }
    /// The site of the author.
    pub fn website(mut self, url: impl Into<String>) -> Self {
        self.inner.website = Some(url.into());
        self
    }
    /// Add a line to the change log of this version.
    pub fn change(mut self, text: impl Into<String>) -> Self {
        self.inner.changes.push(text.into());
        self
    }
    /// Add a scalar of the package, with the check for its values.
    pub fn scalar(mut self, scalar: crate::Scalar) -> Self {
        self.inner.scalars.push(scalar);
        self
    }
    /// Describe a group of operations.
    pub fn module_description(mut self, key: &str, description: impl Into<String>) -> Self {
        self.inner
            .module_descriptions
            .insert(key.into(), description.into());
        self
    }
    /// Add texts and examples to an operation.
    pub fn operation_info(mut self, key: &str, info: OperationInfo) -> Self {
        self.inner.operation_info.insert(key.into(), info);
        self
    }
    /// Add an example state for a scope.
    pub fn state_example(mut self, scope: &str, example: Example) -> Self {
        self.inner
            .state_examples
            .entry(scope.to_owned())
            .or_default()
            .push(example);
        self
    }
    /// As [`Self::error`], with a description.
    pub fn described_error(
        mut self,
        operation_key: &str,
        name: &str,
        code: &str,
        description: impl Into<String>,
    ) -> Self {
        self.inner.errors.push((
            operation_key.into(),
            name.into(),
            code.into(),
            Some(description.into()),
        ));
        self
    }
    /// Declare an error that an operation can give.
    pub fn error(mut self, operation_key: &str, name: &str, code: &str) -> Self {
        self.inner
            .errors
            .push((operation_key.into(), name.into(), code.into(), None));
        self
    }
    /// Give a declared error a template for its message. Generators and editors
    /// read it. As in TypeScript, it is the same for each operation with this
    /// error.
    pub fn error_template(mut self, name: &str, template: impl Into<String>) -> Self {
        self.inner.templates.insert(name.into(), template.into());
        self
    }
    /// Check the declaration and make the model.
    pub fn build(self) -> Result<Model> {
        self.inner.build()
    }
}

impl Declaration {
    fn operation<S: Serialize + DeserializeOwned, I: Record + DeserializeOwned>(
        &mut self,
        scope: &'static str,
        module: &str,
        key: &str,
        reduce: impl Fn(&mut S, I, &mut ReducerContext<'_>) -> std::result::Result<(), DomainError>
        + Send
        + Sync
        + 'static,
    ) {
        self.types.add_auxiliary();
        let fields = I::fields(&mut self.types, Usage::Input);
        let reduce = Arc::new(move |state: &Value, action: &Value, _: &Value| {
            let mut next: S = decode_state(state)?;
            // A state can be large, so a copy is only for what the type left out.
            let likeness = likeness(&next, state);
            let before = (likeness == Likeness::Different)
                .then(|| serde_json::to_value(&next))
                .transpose()
                .map_err(|e| ModelError::Host(e.to_string()))?;
            let input: I = decode_input(&action["input"])?;
            let mut ctx = ReducerContext {
                action,
                dispatches: vec![],
            };
            reduce(&mut next, input, &mut ctx)?;
            let mut next =
                serde_json::to_value(next).map_err(|e| ModelError::Host(e.to_string()))?;
            match before {
                Some(before) => values::preserve(state, &before, &mut next),
                None if likeness == Likeness::Numbers => values::preserve_numbers(state, &mut next),
                None => {}
            }
            Ok(Transition {
                state: next,
                dispatches: ctx.dispatches,
            })
        });
        self.operations.push(Operation {
            module: module.into(),
            key: key.into(),
            scope,
            fields,
            input_description: I::DESCRIPTION,
            validate: |value| decode_input::<I>(value).map(drop),
            reduce,
        });
    }

    fn build(self) -> Result<Model> {
        let Self {
            id,
            name,
            graph_ql,
            version,
            description,
            author,
            website,
            extension,
            types,
            scalars,
            global,
            local,
            operations,
            errors,
            templates,
            mut operation_info,
            mut module_descriptions,
            state_examples,
            changes,
            upgrade,
        } = self;
        let types = types.finish()?;
        let mut package = BTreeMap::new();
        for scalar in scalars {
            contract::name(&scalar.name)?;
            if scalar.name == "JSONObject" || package.insert(scalar.name.clone(), scalar).is_some()
            {
                return Err(ModelError::Invalid(
                    "duplicate or host-only package scalar".into(),
                ));
            }
        }
        let mut methods = BTreeMap::new();
        let mut validators = BTreeMap::new();
        let mut modules: Vec<Value> = vec![];
        let mut codes: BTreeMap<String, Vec<_>> = BTreeMap::new();
        let mut declarations = BTreeMap::new();
        for (key, name, code, description) in errors {
            contract::name(&name)?;
            if declarations
                .insert(name.clone(), code.clone())
                .is_some_and(|old| old != code)
            {
                return Err(ModelError::Invalid(format!(
                    "conflicting codes for error {name}"
                )));
            }
            codes
                .entry(key)
                .or_default()
                .push((name, code, description));
        }
        for Operation {
            module,
            key,
            scope,
            fields,
            input_description,
            validate,
            reduce,
        } in operations
        {
            let action = naming::constant(&key);
            validators.insert(action.clone(), validate);
            if methods.insert(action.clone(), reduce).is_some() {
                return Err(ModelError::Invalid(format!("duplicate operation {action}")));
            }
            let mut errors = vec![];
            for (error, code, description) in codes.remove(&key).unwrap_or_default() {
                let identity = definition_id(&id, "error", &[&module, &key, &error])?;
                let template = templates.get(&error);
                errors.push(json!({
                    "id":identity, "key":error, "code":code, "name":error,
                    "description":description, "template":template
                }));
            }
            let info = operation_info.remove(&key).unwrap_or_default();
            let mut input = types::input(&format!("{}Input", naming::pascal(&key)), fields);
            input["description"] = json!(info.input_description.as_deref().or(input_description));
            let examples = examples(&id, "operation-example", &[&module, &key], &info.examples)?;
            let identity = definition_id(&id, "operation", &[&module, &key])?;
            let operation = json!({
                "id":identity,"key":key,"name":action,"description":info.description,
                "actionType":action,"creatorKey":naming::camel(&action),"scope":scope,
                "input":input,"errors":errors,"examples":examples,
                "template":info.template,"reducer":info.reducer_template
            });
            if let Some(m) = modules.iter_mut().find(|m| m["key"] == module) {
                m["operations"]
                    .as_array_mut()
                    .expect("module operations")
                    .push(operation);
            } else {
                let identity = definition_id(&id, "module", &[&module])?;
                modules.push(json!({
                    "id":identity, "key":module, "name":module,
                    "description":module_descriptions.remove(&module),
                    "operations":[operation]
                }));
            }
        }
        if let Some(key) = codes.keys().next() {
            return Err(ModelError::Invalid(format!(
                "errors reference unknown operation {key}"
            )));
        }
        if let Some(name) = templates.keys().find(|n| !declarations.contains_key(*n)) {
            return Err(ModelError::Invalid(format!(
                "a template references unknown error {name}"
            )));
        }
        if let Some(key) = operation_info
            .keys()
            .next()
            .or_else(|| module_descriptions.keys().next())
        {
            return Err(ModelError::Invalid(format!(
                "metadata references unknown declaration {key}"
            )));
        }
        if let Some(scope) = state_examples
            .keys()
            .find(|s| !matches!(s.as_str(), "global" | "local"))
        {
            return Err(ModelError::Invalid(format!(
                "examples reference unknown scope {scope}"
            )));
        }
        let make_scope = |scope: &str, state: &State| -> Result<Value> {
            let serialized = state.initial.as_ref().map_err(Clone::clone)?;
            let value: Value = serde_json::from_str(serialized)
                .map_err(|err| ModelError::Invalid(err.to_string()))?;
            let mut schema = types::segment(&types, scope, &global.root, &local.root);
            if scope == "global" && !package.is_empty() {
                schema = package
                    .keys()
                    .map(|name| format!("scalar {name}"))
                    .chain([schema])
                    .collect::<Vec<_>>()
                    .join("\n\n");
            }
            let examples = examples(
                &id,
                "state-example",
                &[scope],
                state_examples
                    .get(scope)
                    .map(Vec::as_slice)
                    .unwrap_or_default(),
            )?;
            let stored = examples
                .iter()
                .map(|example| json!({"id":example["id"],"value":example["value"]}))
                .collect::<Vec<_>>();
            Ok(json!({
                "root":state.root, "initialValue":value, "examples":examples, "unknownKeys":"preserve",
                "materialized":{"schema":schema,"initialValue":serialized,"examples":stored}
            }))
        };
        let definition = json!({
            "kind":"powerhouse.document-model","formatVersion":1,
            "compatibility":{"identity":"derived-v1","scalarCoercion":"catalog-v1","serialization":"canonical-v1"},
            "model":{
                "documentType":id, "graphQLName":graph_ql, "name":name, "description":description,
                "extension":extension, "author":{"name":author,"website":website}
            },
            "specifications":[{
                "version":version, "scalars":types::scalars(&types,&modules,&package)?,
                "graphQLCompatibility":null, "types":types,
                "state":{"global":make_scope("global",&global)?,"local":make_scope("local",&local)?},
                "modules":modules, "changeLog":changes
            }]
        });
        let mut model = Model::new(definition, version, move |state, action, ctx| {
            let name = contract::field(action, "type")?;
            let method = methods
                .get(name)
                .ok_or_else(|| ModelError::Invalid(format!("unknown operation {name}")))?;
            method(state, action, ctx)
        })?
        .without_context();
        Arc::make_mut(&mut model.contract).predicates = package;
        model
            .contract
            .validate_authored_fields(model.specification())?;
        model.upgrade = upgrade;
        let contract = model.contract.clone();
        model
            .with_input_validator(move |op, value| {
                contract.validate_input(&op["input"], value)?;
                let key = contract::field(op, "actionType")?;
                let validate = validators
                    .get(key)
                    .ok_or_else(|| ModelError::Host(format!("missing validator for {key}")))?;
                validate(value)
            })
            .with_state_validator(move |scope, value| {
                if scope == "global" {
                    (global.validate)(value)
                } else {
                    (local.validate)(value)
                }
            })
    }
}
