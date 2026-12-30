#![warn(missing_docs)]
#![doc=include_str!("../README.md")]
extern crate self as ph_model;
mod author;
#[cfg(feature = "binding")]
mod binding;
pub mod cases;
mod change;
mod compat;
mod contract;
mod equals;
mod input_issues;
mod likeness;
mod naming;
mod presentation;
mod registry;
pub mod run;
mod scalar;
mod types;
mod values;
pub mod wasm;
#[cfg(feature = "binding")]
pub use binding::{ModelPin, ModelVersion, valid_digest};

pub use author::{Empty, Example, ModelBuilder, OperationInfo, ReducerContext, Signal};
pub use change::Change;
pub use contract::definition_id;
pub use naming::pascal as pascal_case;
pub use ph_model_derive::ModelType;
pub use registry::{Registry, family};
pub use scalar::{Representation, Scalar};
pub use serde_json::{Value, json};
#[doc(hidden)]
pub use types::fill_default;
pub use types::{ModelType, Record, TypeSet, Usage, compact_type};

use contract::Verdict;
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicUsize, Ordering},
};
use thiserror::Error;

/// An error that a reducer gives on purpose. The operation stays in the
/// history with it.
#[derive(Clone, Debug, PartialEq, Eq, Error, Serialize, Deserialize)]
#[error("{message}")]
pub struct DomainError {
    /// The code that the model declares.
    pub code: String,
    /// The text for a person.
    pub message: String,
}

impl DomainError {
    /// Make an error with a code of the model.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Why a model could not do something.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ModelError {
    /// The reducer refused the action.
    #[error(transparent)]
    Domain(#[from] DomainError),
    /// The declaration, the state or the input is wrong.
    #[error("{0}")]
    Invalid(String),
    /// The process or the sandbox of the model failed.
    #[error("model host failed: {0}")]
    Host(String),
    /// There is no model of this type and version.
    #[error("model unavailable: {0}")]
    Unavailable(String),
    /// The host did not answer in its time.
    #[error("model host failed: {0}")]
    TimedOut(String),
    /// The host ended before it answered.
    #[error("model host failed: {0}")]
    Stopped(String),
    /// The host ended earlier and could not start again yet.
    #[error("model unavailable: {0}")]
    Restarting(String),
    /// The computer of the host does not answer now. The model said nothing, so
    /// the same call can succeed at any time.
    #[error("model unavailable: {cause}")]
    Away {
        /// Why it does not answer.
        cause: String,
        /// The next try makes sense after this time.
        pause: std::time::Duration,
    },
}

impl ModelError {
    /// How often the same call can be repeated. The others are final, because
    /// the model gives the same answer each time.
    pub fn retries(&self, most: usize) -> usize {
        match self {
            // Each attempt can take the whole time of a call.
            Self::TimedOut(_) => most.min(1),
            Self::Stopped(_) | Self::Restarting(_) => most,
            Self::Domain(_)
            | Self::Invalid(_)
            | Self::Host(_)
            | Self::Unavailable(_)
            // This is no attempt. Its caller waits.
            | Self::Away { .. } => 0,
        }
    }
}

/// The text of a limit that a model reached. It names the setting, so an
/// operator knows what to change.
pub fn limit(what: impl std::fmt::Display, setting: &str, value: impl std::fmt::Display) -> String {
    format!("{what}. The limit node.modelLimits.{setting} is {value}")
}

/// What is left of the limit of one call, from 1 to 0. All questions to a package
/// about one state share it, so that many of them take no longer than one call.
/// Each host counts in its own way: the time, or the work if it has no clock.
#[derive(Debug)]
pub struct Allowance(std::cell::Cell<f64>);

impl Default for Allowance {
    fn default() -> Self {
        Self(1.0.into())
    }
}
impl Allowance {
    /// The part of the limit that the next question has.
    pub fn left(&self) -> f64 {
        self.0.get()
    }
    /// Set what is left after a question.
    pub fn keep(&self, left: f64) {
        self.0.set(left.max(0.0));
    }
}

/// The result of a model function.
pub type Result<T> = std::result::Result<T, ModelError>;

/// The result of a reducer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Transition {
    /// The state after the action.
    pub state: Value,
    /// More actions that the reducer asks for.
    #[serde(default)]
    pub dispatches: Vec<Value>,
}

impl Transition {
    /// A new state without more actions.
    pub fn new(state: Value) -> Self {
        Self {
            state,
            dispatches: vec![],
        }
    }
}

/// The answer of a [batch](Model::with_batch) to one action.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Edit {
    /// What the action changed in the state of its scope, if anything.
    pub change: Option<Change>,
    /// More actions that the reducer asks for.
    pub dispatches: Vec<Value>,
}

/// The name of an engine with one call at a time. Its copies are the same one.
#[derive(Clone, Debug)]
pub struct Engine(Arc<usize>);
impl Engine {
    /// Another engine than all before.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        Self(Arc::new(NEXT.fetch_add(1, Ordering::Relaxed)))
    }

    /// No other engine of this process had this number.
    pub fn number(&self) -> usize {
        *self.0
    }

    /// This has no owner any more when the host and all of its models ended.
    pub fn life(&self) -> Weak<usize> {
        Arc::downgrade(&self.0)
    }
}

type InputValidator = dyn Fn(&Value, &Value) -> Result<()> + Send + Sync;
type StateValidator = dyn Fn(&str, &Value) -> Result<()> + Send + Sync;
type OutputError = dyn Fn(&str, &Value, ModelError) -> ModelError + Send + Sync;
type Reducer = dyn Fn(&Value, &Value, &Value) -> Result<Transition> + Send + Sync;
type Batch = dyn Fn(&Value, &[Value]) -> Vec<Result<Edit>> + Send + Sync;
type Health = dyn Fn() -> Option<String> + Send + Sync;
pub(crate) type Migration = dyn Fn(&Value, &Value) -> Result<Value> + Send + Sync;

/// One version of a document model that can run. [`ModelBuilder`] makes one.
#[derive(Clone)]
pub struct Model {
    definition: Arc<Value>,
    index: usize,
    contract: Arc<contract::Contract>,
    reducer: Arc<Reducer>,
    batch: Option<Arc<Batch>>,
    ignores_context: bool,
    validates_input: bool,
    raw_dispatch: bool,
    input_validator: Option<Arc<InputValidator>>,
    state_validator: Option<Arc<StateValidator>>,
    output_error: Option<Arc<OutputError>>,
    checks_replay: bool,
    health: Option<Arc<Health>>,
    engine: Option<Engine>,
    pub(crate) upgrade: Option<(u32, Arc<Migration>)>,
}

impl std::fmt::Debug for Model {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Model")
            .field("id", &self.id())
            .field("version", &self.version())
            .finish_non_exhaustive()
    }
}

impl Model {
    /// Bind an inspected structured definition to one executable version.
    pub fn new(
        definition: Value,
        version: u32,
        reduce: impl Fn(&Value, &Value, &Value) -> Result<Transition> + Send + Sync + 'static,
    ) -> Result<Self> {
        let (index, contract) = contract::Contract::compile(&definition, version)?;
        let model = Self {
            definition: Arc::new(definition),
            index,
            contract: Arc::new(contract),
            reducer: Arc::new(reduce),
            batch: None,
            ignores_context: false,
            validates_input: false,
            raw_dispatch: false,
            input_validator: None,
            state_validator: None,
            output_error: None,
            checks_replay: true,
            health: None,
            engine: None,
            upgrade: None,
        };
        for scope in ["global", "local"] {
            model.validate(scope, model.initial(scope))?;
        }
        Ok(model)
    }

    /// For trusted adapters which run the authoring runtime's input validator.
    /// This keeps package coercions, defaults and error messages intact.
    /// Action type, scope, and state checks still run at this boundary.
    pub fn with_host_input_validation(mut self) -> Self {
        self.validates_input = true;
        self
    }

    /// The reducer never reads the context of [`Model::reduce`]. The state of a
    /// scope then depends only on the operations of that scope, so an undo can
    /// start at a later state than the first one.
    pub fn without_context(mut self) -> Self {
        self.ignores_context = true;
        self
    }

    /// Whether a reduction can depend on the state of another scope.
    pub fn reads_other_scopes(&self) -> bool {
        !self.ignores_context
    }

    /// Replay any state that the reducers and upgrades return. TypeScript
    /// checks the input of an operation but never the resulting state, so a
    /// JavaScript model's history can hold states outside its own schema.
    /// [`Model::validate`] still applies the schema when a caller asks.
    pub fn without_replay_state_checks(mut self) -> Self {
        self.checks_replay = false;
        self
    }

    /// Whether both are copies of one model, with the same reducer.
    pub fn runs_as(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.reducer, &other.reducer)
    }

    /// Add a way to reduce several actions of one document at once, for a host
    /// where each call is expensive. It gets the states of all scopes and the
    /// actions in their order, and each action reduces the states that the ones
    /// before it left. It can answer only the first ones. An error changes no
    /// state, and the next actions go on. A model [without a
    /// context](Self::without_context) reads only the scope of each action. No answer means that the caller has
    /// to reduce the actions one by one.
    pub fn with_batch(
        mut self,
        reduce: impl Fn(&Value, &[Value]) -> Vec<Result<Edit>> + Send + Sync + 'static,
    ) -> Self {
        self.batch = Some(Arc::new(reduce));
        self
    }

    /// Whether [`Model::reduce_batch`] can have an answer for this action.
    pub fn takes_batch(&self, scope: &str, action_type: &str) -> bool {
        self.batch.is_some() && self.scoped_operation(scope, action_type).is_ok()
    }

    /// Ask for the answers to these actions, see [`Model::with_batch`]. Give
    /// each one to [`Model::apply`].
    pub fn reduce_batch(&self, states: &Value, actions: &[Value]) -> Vec<Result<Edit>> {
        let Some(batch) = &self.batch else {
            return vec![];
        };
        let answers = std::panic::AssertUnwindSafe(|| batch(states, actions));
        // Then the reducer reports it.
        std::panic::catch_unwind(answers).unwrap_or_default()
    }

    /// As [`Model::reduce_checked`], with the answer of a batch. It changes the
    /// state in its place and returns the dispatches. After a `Host` error, the
    /// state can have a part of the change.
    pub fn apply(
        &self,
        state: &mut Value,
        checked: &mut bool,
        action: &Value,
        answer: Result<Edit>,
    ) -> Result<Vec<Value>> {
        let scope = self.accept(state, checked, action)?;
        let edit = answer?;
        if let Some(change) = edit.change {
            let other = || ModelError::Host("the change belongs to another state".into());
            change.apply(state).ok_or_else(other)?;
        }
        self.check_result(scope, state)?;
        Ok(edit.dispatches)
    }

    /// Say that one engine runs this model, and has one call at a time. Models
    /// with the same engine wait for each other.
    pub fn with_engine(mut self, engine: Engine) -> Self {
        self.engine = Some(engine);
        self
    }

    /// The only engine that runs this model.
    pub fn engine(&self) -> Option<&Engine> {
        self.engine.as_ref()
    }

    /// Report why the model's host cannot run it now, or `None` when it can.
    pub fn with_health(
        mut self,
        health: impl Fn() -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.health = Some(Arc::new(health));
        self
    }

    /// Why the model cannot run now. This can block while its host restarts.
    pub fn unavailable(&self) -> Option<String> {
        self.health.as_ref().and_then(|health| health())
    }

    /// Pass every action to the reducer, whatever its type, scope and input,
    /// and do not check the state that it returns. The built-in drives need
    /// this, because TypeScript stores rows that their schemas do not allow.
    pub fn with_raw_dispatch(mut self) -> Self {
        self.raw_dispatch = true;
        self
    }

    /// Supply the runtime's validator for explicit input checks and action
    /// creation. The callback receives the declared operation and its input.
    pub fn with_input_validator(
        mut self,
        validate: impl Fn(&Value, &Value) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.input_validator = Some(Arc::new(validate));
        self
    }

    /// Apply executable state checks when accepting external snapshots.
    /// Reducers deserialize their own drafts during execution. If the model has
    /// a [package validator](Self::with_package_validator) too, this decides
    /// about a state with a union whose first fitting member that one refuses.
    pub fn with_state_validator(
        mut self,
        validate: impl Fn(&str, &Value) -> Result<()> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.state_validator = Some(Arc::new(validate));
        for scope in ["global", "local"] {
            self.validate(scope, self.initial(scope))?;
        }
        Ok(self)
    }

    /// The error for a reducer that returns a state outside of the schema. The
    /// callback gets the scope, that state and why the schema refuses it.
    pub fn with_output_error(
        mut self,
        error: impl Fn(&str, &Value, ModelError) -> ModelError + Send + Sync + 'static,
    ) -> Self {
        self.output_error = Some(Arc::new(error));
        self
    }

    /// Bind a host's executable scalar predicates. Each scope validation
    /// batches package-defined fields in one exchange, including nested lists.
    /// If it refuses a value inside of a union, and the model has no
    /// [state validator](Self::with_state_validator), each value of a union
    /// gets exchanges of its own, one for each member that can fit. All
    /// exchanges about one state have the same [`Allowance`], and a host that
    /// used it up gives [`ModelError::TimedOut`].
    pub fn with_package_validator(
        mut self,
        validate: impl Fn(&[(&str, &Value)], &Allowance) -> Result<bool> + Send + Sync + 'static,
    ) -> Result<Self> {
        Arc::make_mut(&mut self.contract).external = Some(Arc::new(validate));
        for scope in ["global", "local"] {
            self.check_schema(scope, self.initial(scope))?;
        }
        Ok(self)
    }

    /// The reducer receives a full document and the signed upgrade action.
    pub fn with_upgrade(
        mut self,
        from: u32,
        upgrade: impl Fn(&Value, &Value) -> Result<Value> + Send + Sync + 'static,
    ) -> Self {
        self.upgrade = Some((from, Arc::new(upgrade)));
        self
    }

    /// The document type.
    pub fn id(&self) -> &str {
        &self.contract.id
    }

    /// The version.
    pub fn version(&self) -> u32 {
        self.contract.version
    }

    /// The version that this one can upgrade.
    pub fn upgrade_from(&self) -> Option<u32> {
        self.upgrade.as_ref().map(|(version, _)| *version)
    }

    /// The state of a new document in a scope.
    pub fn initial(&self, scope: &str) -> &Value {
        &self.specification()["state"][scope]["initialValue"]
    }

    /// The whole definition, with all versions, as TypeScript has it.
    pub fn definition(&self) -> &Value {
        &self.definition
    }

    /// The specification of this version.
    pub fn specification(&self) -> &Value {
        &self.definition["specifications"][self.index]
    }

    /// The specification of an operation.
    pub fn operation(&self, action_type: &str) -> Option<&Value> {
        let (module, operation) = self.contract.operations.get(action_type)?;
        Some(&self.specification()["modules"][*module]["operations"][*operation])
    }

    /// Construct an action from its wire type or creator key. The caller
    /// supplies the id and timestamp, keeping replay independent of clocks.
    pub fn action(
        &self,
        key: &str,
        input: impl Serialize,
        id: &str,
        timestamp_utc_ms: &str,
    ) -> Result<Value> {
        let op = self
            .operation(key)
            .or_else(|| {
                self.contract
                    .operations
                    .keys()
                    .find_map(|kind| self.operation(kind).filter(|op| op["creatorKey"] == key))
            })
            .ok_or_else(|| ModelError::Invalid(format!("unknown operation or creator {key}")))?;
        if id.is_empty() || timestamp_utc_ms.is_empty() {
            return Err(ModelError::Invalid(
                "action id and timestamp are required".into(),
            ));
        }
        let input = serde_json::to_value(input).map_err(|e| ModelError::Invalid(e.to_string()))?;
        self.check_input(op, &input)?;
        Ok(
            json!({"id":id,"timestampUtcMs":timestamp_utc_ms,"scope":op["scope"],"type":op["actionType"],"input":input}),
        )
    }

    /// Validate a catalog or package scalar, including its native predicate.
    pub fn accepts_scalar(&self, name: &str, value: &Value) -> Result<bool> {
        self.contract.accepts_scalar(name, value)
    }

    /// Check a state against the schema.
    pub fn validate(&self, scope: &str, state: &Value) -> Result<()> {
        self.check_schema(scope, state)?;
        if let Some(validate) = &self.state_validator {
            return catch_host(|| validate(scope, state));
        }
        Ok(())
    }

    fn check_schema(&self, scope: &str, state: &Value) -> Result<()> {
        let spec = self.specification();
        let allowance = Allowance::default();
        match (
            self.contract.judge_scope(spec, scope, state, &allowance)?,
            &self.state_validator,
        ) {
            (Verdict::Undecided, Some(validate)) => catch_host(|| validate(scope, state)),
            (Verdict::Undecided, None) => {
                self.contract.choose_members(spec, scope, state, &allowance)
            }
            (verdict, _) => verdict.accept(scope),
        }
    }

    /// The check that replay applies to a state. It is [`Model::validate`],
    /// unless the model's own runtime accepts states outside the schema.
    pub fn validate_replayed(&self, scope: &str, state: &Value) -> Result<()> {
        if self.checks_replay {
            return self.validate(scope, state);
        }
        object(scope, state)
    }

    /// Check the input of an action against the schema.
    pub fn validate_input(&self, scope: &str, action_type: &str, input: &Value) -> Result<()> {
        let op = self.scoped_operation(scope, action_type)?;
        self.check_input(op, input)
    }

    fn check_input(&self, op: &Value, input: &Value) -> Result<()> {
        if let Some(validate) = &self.input_validator {
            return catch_host(|| validate(op, input));
        }
        self.contract.validate_input(&op["input"], input)
    }

    fn scoped_operation(&self, scope: &str, action_type: &str) -> Result<&Value> {
        let op = self
            .operation(action_type)
            .ok_or_else(|| ModelError::Invalid(format!("undeclared operation {action_type}")))?;
        if op["scope"] != scope {
            return Err(ModelError::Invalid(format!(
                "{action_type} has no {scope} operation"
            )));
        }
        Ok(op)
    }

    /// Inputs and outputs are scoped states. The context can have the scopes of
    /// the document in `state`. Only the host of a JavaScript model reads them,
    /// because the state of a TypeScript reducer has all scopes. No reducer of
    /// [`ModelBuilder`] gets the context.
    pub fn reduce(&self, state: &Value, action: &Value, context: &Value) -> Result<Transition> {
        self.reduce_checked(state, &mut false, action, context)
    }

    /// As [`Model::reduce`], for a caller that reduces one action after the
    /// other. `checked` tells whether this model already accepted the state, so
    /// that nobody checks it again. After the call, it is true if the model
    /// accepted `state` and, with a result, the new state. Set it to false when
    /// the state comes from somewhere else, or for another version of the model.
    pub fn reduce_checked(
        &self,
        state: &Value,
        checked: &mut bool,
        action: &Value,
        context: &Value,
    ) -> Result<Transition> {
        let scope = self.accept(state, checked, action)?;
        let result = catch_host(|| (self.reducer)(state, action, context))?;
        self.check_result(scope, &result.state)?;
        Ok(result)
    }

    /// What an action changes in a state that this model accepted. The checks
    /// of both states are up to the caller.
    /// The memory of the guest ends after this answer, so nobody frees the state.
    pub(crate) fn change(&self, state: &Value, action: &Value) -> Result<Edit> {
        self.accept(state, &mut true, action)?;
        let next = catch_host(|| (self.reducer)(state, action, &Value::Null))?;
        let change = Change::between(state, &next.state);
        std::mem::forget(next.state);
        Ok(Edit {
            change,
            dispatches: next.dispatches,
        })
    }

    /// Check an action and the state before it. Returns the scope.
    fn accept<'a>(&self, state: &Value, checked: &mut bool, action: &'a Value) -> Result<&'a str> {
        let scope = contract::field(action, "scope")?;
        let kind = contract::field(action, "type")?;
        if self.raw_dispatch {
            return Ok(scope);
        }
        let op = self.scoped_operation(scope, kind)?;
        if !self.validates_input {
            self.contract
                .validate_input(&op["input"], &action["input"])?;
        }
        // The typed reducer decodes the input and draft below. Explicit
        // preflight validators would decode them a second time on every row.
        if !*checked {
            self.check_state(scope, state)?;
            *checked = true;
        }
        Ok(scope)
    }
    fn check_state(&self, scope: &str, state: &Value) -> Result<()> {
        if self.checks_replay {
            return self.check_schema(scope, state);
        }
        object(scope, state)
    }
    /// Check a state of a batch, which [`Self::change`] does not.
    pub(crate) fn check_kept(&self, scope: &str, state: &Value) -> Result<()> {
        match self.raw_dispatch {
            true => Ok(()),
            false => self.check_state(scope, state),
        }
    }
    /// Check what this change made of a state of a batch. The caller has to
    /// check the scalars with code of the package, because that code must not
    /// run beside the states.
    pub(crate) fn check_changed(&self, scope: &str, change: &Change, state: &Value) -> Result<()> {
        let root = &self.specification()["state"][scope]["root"];
        let own = !self.contract.predicates.is_empty() || self.raw_dispatch || !self.checks_replay;
        match own || root.is_null() {
            true => Ok(()),
            false => self.contract.validate_change(root, change, state),
        }
    }
    fn check_result(&self, scope: &str, state: &Value) -> Result<()> {
        if self.raw_dispatch {
            return Ok(());
        }
        self.check_state(scope, state)
            .map_err(|error| match &self.output_error {
                Some(named) => named(scope, state, error),
                None => ModelError::Host(format!("invalid {scope} reducer output: {error}")),
            })
    }
}

fn object(scope: &str, state: &Value) -> Result<()> {
    if state.is_object() {
        return Ok(());
    }
    Err(ModelError::Invalid(format!(
        "expected {scope} object state"
    )))
}

fn catch_host<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
        .map_err(|_| ModelError::Host("model code panicked".into()))?
}
