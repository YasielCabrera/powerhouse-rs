//! Run import-free code-first models in a resource-limited Wasmi interpreter.
//! Compilation is shared, while each invocation receives a fresh instance. It
//! starts with the memory of an instance that built the models already.
use ph_model::{
    Change, DomainError, Edit, Model, ModelError, Registry, Result, Transition, Value, json, limit,
    wasm::ABI_VERSION,
};
use serde::{Deserialize, Serialize};
mod schema;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use wasmi::{
    Config, Engine, Instance, Linker, Memory, Module, Store, StoreLimits, StoreLimitsBuilder,
    TrapCode,
};

#[derive(Clone, Debug)]
pub struct WasmOptions {
    pub max_module_bytes: usize,
    pub max_memory_bytes: usize,
    pub max_frame_bytes: usize,
    pub max_table_elements: usize,
    /// The instructions of one call. It gets 3,000 more for each byte of its
    /// state and its request, up to ten times this number.
    pub fuel: u64,
}
/// The guest reads, copies, compares and writes the values. That needs 60
/// instructions for each byte of a long text, up to 1,000 with common records,
/// and up to 2,800 with many small objects of any shape.
const PER_BYTE: u64 = 3000;
/// A call never gets more than so many times the limit for its bytes. So a
/// reducer without an end stops soon, also with the largest state.
const MOST: u64 = 10;

impl Default for WasmOptions {
    fn default() -> Self {
        Self {
            max_module_bytes: 32 * 1024 * 1024,
            max_memory_bytes: 64 * 1024 * 1024,
            max_frame_bytes: 8 * 1024 * 1024,
            max_table_elements: 65536,
            fuel: 100_000_000,
        }
    }
}

impl WasmOptions {
    /// The instructions of a call with so many bytes.
    fn fuel(&self, bytes: usize) -> u64 {
        let more = PER_BYTE.saturating_mul(bytes as u64);
        let most = MOST.saturating_mul(self.fuel);
        self.fuel.saturating_add(more.min(most))
    }
}

fn fault(message: impl std::fmt::Display) -> ModelError {
    ModelError::Host(format!("Wasm: {message}"))
}

fn too_large(what: &str, size: usize, max: usize) -> ModelError {
    let what = format!("{what} of {size} bytes is too large");
    fault(limit(what, "maxMessageBytes", max))
}

/// A trap, with the setting when a limit caused it.
fn trap(options: &WasmOptions, error: wasmi::Error) -> ModelError {
    match error.as_trap_code() {
        Some(TrapCode::OutOfFuel) => {
            let value = format!("{} WebAssembly instructions", options.fuel);
            fault(limit(
                "the call needs too many instructions",
                "callSeconds",
                value,
            ))
        }
        Some(TrapCode::GrowthOperationLimited) => {
            let value = format!("{} MB", options.max_memory_bytes >> 20);
            fault(limit("out of memory", "workerMemoryMb", value))
        }
        _ => fault(error),
    }
}

/// Why a guest gave no value.
enum Stop {
    /// It needed too many instructions.
    Fuel(ModelError),
    /// The model refused the action.
    Refusal(ModelError),
    /// The memory or a message was too large, or the host cannot read the
    /// answer. A change has more levels than its state.
    Unfit(ModelError),
    /// Another limit, or a fault of the guest.
    Host(ModelError),
}
impl From<ModelError> for Stop {
    fn from(error: ModelError) -> Self {
        match error {
            ModelError::Domain(_) | ModelError::Invalid(_) => Self::Refusal(error),
            _ => Self::Host(error),
        }
    }
}
impl From<Stop> for ModelError {
    fn from(stop: Stop) -> Self {
        match stop {
            Stop::Fuel(error) | Stop::Refusal(error) | Stop::Unfit(error) | Stop::Host(error) => {
                error
            }
        }
    }
}

/// The request of a single call. The names have the order of a JSON object.
#[derive(Serialize)]
struct Reduce<'a> {
    action: &'a Value,
    index: usize,
    method: &'static str,
    state: &'a Value,
}
/// Gives a guest the states that it keeps.
#[derive(Serialize)]
struct States<'a> {
    index: usize,
    method: &'static str,
    states: BTreeMap<&'a str, &'a Value>,
}
#[derive(Serialize)]
struct Answer<'a> {
    value: &'a Transition,
}
fn text(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(fault)
}
/// The bytes of a value as JSON.
fn length(value: &impl Serialize) -> Result<usize> {
    Ok(text(value)?.len())
}

struct Guest {
    module: Module,
    options: WasmOptions,
    warm: Option<Image>,
    /// Whether it can keep a state between two requests.
    keeps: bool,
}

/// What a guest wrote into its memory while it built its models.
struct Image {
    pages: u64,
    /// The bytes that differ from the ones of a new instance, by their place.
    parts: Vec<(usize, Box<[u8]>)>,
}
/// Two changes with fewer equal bytes between them are one part.
const PART: usize = 1024;
/// The most pages of 64 KB of a guest that gets batches.
const PAGES: u64 = 256;
/// The answers of a batch that the host keeps until the document has them. The
/// last one can pass it.
const ANSWERS: usize = 4 * 1024 * 1024;
/// More than the request or the answer of a single call has beside its state,
/// its action and its dispatches.
const ENVELOPE: usize = 256;
/// What a batch counts for a single call, and why it is never too low:
///
/// - A single call reads the state in one request, and reduces it in the next
///   one with a limit of its own. The batch sends the same second request. The
///   free places in its memory are others, so it gets only `SURE` of the limit.
/// - The fuel to read the first states is measured, and the host adds a part to
///   be sure. To `apply` a change, the guest reads and copies the new values.
///   This fuel is measured too, and a single call needs less than `CHANGED`
///   times as much to read them. The part that an empty change needs too is not
///   for the values.
/// - The memory for the new values is the most that their trees can have, for
///   each of `COPIES`.
/// - Values that an action takes away never lower a sum.
const MORE: u64 = 16;
const CHANGED: u64 = 3;
const SURE: [u64; 2] = [3, 4];
const COPIES: usize = 3;

/// The states of a batch in an instance that runs no code of the model.
struct Kept {
    base: Running,
    /// The same states, and their bytes as JSON.
    states: BTreeMap<String, (Value, usize)>,
    /// The fuel to read these states.
    reading: u64,
    /// The memory for the new values.
    room: usize,
    /// The fuel to apply a change of nothing.
    idle: u64,
    /// The bytes of the answers.
    answers: usize,
}
/// The most that a single call for an action of a batch needs.
#[cfg_attr(not(test), allow(dead_code))]
struct Need {
    reading: u64,
    reducing: u64,
    memory: usize,
}
/// What one exchange with a guest needed.
struct Cost {
    fuel: u64,
    received: usize,
}
/// The most memory of this value in a guest. A node of a map has between 5 and
/// 11 fields and 0.4 KB, but the only one of a map can have fewer. A list
/// doubles its place when it grows.
fn tree(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len() + 16,
        Value::Array(items) => 100 + items.iter().map(|item| 100 + tree(item)).sum::<usize>(),
        Value::Object(fields) => {
            let field = |(name, value): (&String, &Value)| 120 + name.len() + tree(value);
            500 + fields.iter().map(field).sum::<usize>()
        }
        _ => 0,
    }
}
fn scope_of(action: &Value) -> &str {
    action["scope"].as_str().unwrap_or_default()
}

impl Image {
    fn between(fresh: &[u8], warm: &[u8], pages: u64) -> Self {
        let mut parts = vec![];
        let mut start = None;
        for at in (0..warm.len()).step_by(PART) {
            let own = &warm[at..warm.len().min(at + PART)];
            let same = match fresh.get(at..at + own.len()) {
                Some(first) => own == first,
                // The memory grew, and a new page is empty.
                None => own.iter().all(|byte| *byte == 0),
            };
            if same {
                parts.extend(start.take().map(|start| (start, warm[start..at].into())));
            } else {
                start.get_or_insert(at);
            }
        }
        parts.extend(start.map(|start| (start, warm[start..].into())));
        Self { pages, parts }
    }
}

/// An instance for one request.
struct Running {
    store: Store<StoreLimits>,
    instance: Instance,
    memory: Memory,
}

impl Running {
    /// To at least this many pages.
    fn grow(&mut self, pages: u64) -> Result<()> {
        let more = pages.saturating_sub(self.memory.size(&self.store));
        self.memory.grow(&mut self.store, more).map_err(fault)?;
        Ok(())
    }
}

impl Guest {
    fn compile(bytes: &[u8], options: &WasmOptions) -> Result<Arc<Self>> {
        if bytes.len() > options.max_module_bytes {
            return Err(fault("module size limit exceeded"));
        }
        let mut config = Config::default();
        config.consume_fuel(true).wasm_multi_memory(false);
        let engine = Engine::new(&config);
        let module = Module::new(&engine, bytes).map_err(fault)?;
        if module.imports().next().is_some() {
            return Err(fault("model must not import any host capabilities"));
        }
        let mut guest = Self {
            module,
            options: options.clone(),
            warm: None,
            keeps: false,
        };
        guest.warm = guest.image()?;
        guest.keeps = guest.keeps()?;
        Ok(Arc::new(guest))
    }

    /// Build the models once. A guest of an earlier SDK has no function for it,
    /// and builds them in each request. An export of another type is not this
    /// function.
    fn image(&self) -> Result<Option<Image>> {
        let Running {
            mut store,
            instance,
            memory,
        } = self.instance()?;
        let Ok(warm) = instance.get_typed_func::<(), ()>(&store, "warm") else {
            return Ok(None);
        };
        warm.call(&mut store, ())
            .map_err(|error| trap(&self.options, error))?;
        let fresh = self.instance()?;
        Ok(Some(Image::between(
            fresh.memory.data(&fresh.store),
            memory.data(&store),
            memory.size(&store),
        )))
    }

    /// A guest of an earlier SDK has no such function.
    fn keeps(&self) -> Result<bool> {
        let Running {
            store, instance, ..
        } = self.instance()?;
        let chain = instance.get_typed_func::<(), u32>(&store, "chain");
        Ok(self.warm.is_some() && chain.is_ok())
    }

    /// Whether it gets batches. Each action of a batch gets a copy of a memory,
    /// as with `warm`, and a very large one costs more than the states.
    fn chains(&self) -> bool {
        let small = |warm: &Image| warm.pages <= PAGES;
        self.keeps && self.warm.as_ref().is_some_and(small)
    }

    fn instance(&self) -> Result<Running> {
        let mut own = self.empty(self.options.max_memory_bytes)?;
        if let Some(warm) = &self.warm {
            own.grow(warm.pages)?;
            for (at, bytes) in &warm.parts {
                let memory = own.memory;
                memory.write(&mut own.store, *at, bytes).map_err(fault)?;
            }
        }
        Ok(own)
    }

    /// Another instance with the memory of this one. Both share the limit.
    fn copy(&self, base: &Running) -> Result<Running> {
        let used = base.memory.data_size(&base.store);
        let mut own = self.empty(self.options.max_memory_bytes.saturating_sub(used))?;
        own.grow(base.memory.size(&base.store))?;
        let memory = own.memory.data_mut(&mut own.store);
        memory.copy_from_slice(base.memory.data(&base.store));
        Ok(own)
    }

    fn empty(&self, memory: usize) -> Result<Running> {
        let limits = StoreLimitsBuilder::new()
            .instances(1)
            .memories(1)
            .tables(1)
            .memory_size(memory)
            .table_elements(self.options.max_table_elements)
            .trap_on_grow_failure(true)
            .build();
        let engine = self.module.engine();
        let mut store = Store::new(engine, limits);
        store.limiter(|limits| limits);
        store.set_fuel(self.options.fuel).map_err(fault)?;
        let instance = Linker::new(engine)
            .instantiate_and_start(&mut store, &self.module)
            .map_err(fault)?;
        let memory = instance
            .get_memory(&store, "memory")
            .ok_or_else(|| fault("missing memory"))?;
        Ok(Running {
            store,
            instance,
            memory,
        })
    }

    fn invoke(&self, request: impl Serialize) -> Result<Value> {
        let request = text(&request)?;
        let fuel = self.options.fuel(request.len());
        let most = self.options.max_frame_bytes;
        let (value, _) = self.ask(&mut self.instance()?, "run", &request, fuel, most)?;
        Ok(value)
    }

    fn validate_state(&self, index: usize, scope: &str, state: &Value) -> Result<()> {
        let result = self.invoke(json!({
            "method":"validateState", "index":index, "scope":scope, "state":state
        }))?;
        if result != true {
            return Err(fault("invalid state response"));
        }
        Ok(())
    }

    /// Reduce the first of these actions, or more. Each one runs in an instance
    /// of its own with its own fuel, and starts with a copy of the memory that
    /// has the states. The batch ends before an action whose single call could
    /// reach a limit, so it accepts nothing that single calls refuse. The first
    /// action gets the answer of a single call then.
    fn reduce(&self, index: usize, states: &Value, actions: &[Value]) -> Vec<Result<Edit>> {
        let scopes: BTreeSet<_> = actions.iter().map(scope_of).collect();
        let kept = scopes.into_iter().filter_map(|scope| {
            let state = states.get(scope)?.clone();
            let size = length(&state).ok()?;
            Some((scope.to_owned(), (state, size)))
        });
        // The next actions have no better chance with these states.
        let Ok(mut kept) = self.keep(index, kept.collect()) else {
            return vec![];
        };
        let mut edits = vec![];
        for action in actions {
            let Some((edit, _)) = self.step(&mut kept, action) else {
                break;
            };
            edits.push(edit);
        }
        if let (true, Some(first)) = (edits.is_empty(), actions.first()) {
            let state = &states[scope_of(first)];
            edits.push(self.single(index, state, first).map(|next| Edit {
                change: Change::between(state, &next.state),
                dispatches: next.dispatches,
            }));
        }
        edits
    }

    fn keep(&self, index: usize, states: BTreeMap<String, (Value, usize)>) -> Result<Kept> {
        let mut base = self.instance()?;
        let reading = self.give(&mut base, index, states.iter().map(|(k, v)| (&**k, &v.0)))?;
        let scope = states.keys().next();
        let nothing = Change::Fields(BTreeMap::new(), vec![]);
        let request = json!({"method":"apply", "scope":scope, "change":nothing});
        let idle = self.tell(&mut base, &request)?.fuel;
        Ok(Kept {
            base,
            states,
            reading: reading + reading / MORE,
            room: 0,
            idle,
            answers: 0,
        })
    }

    /// Let the guest keep these states. Returns the fuel for it.
    fn give<'a>(
        &self,
        running: &mut Running,
        index: usize,
        states: impl Iterator<Item = (&'a str, &'a Value)>,
    ) -> Result<u64> {
        let request = States {
            index,
            method: "states",
            states: states.collect(),
        };
        Ok(self.tell(running, &request)?.fuel)
    }

    /// `None` if a single call has to give this answer, or if the answers of
    /// the batch have enough bytes.
    fn step(&self, kept: &mut Kept, action: &Value) -> Option<(Result<Edit>, Need)> {
        if kept.answers > ANSWERS {
            return None;
        }
        let limits = &self.options;
        let (state, size) = kept.states.get_mut(scope_of(action))?;
        if kept.reading > limits.fuel(*size) {
            return None;
        }
        // What the state leaves of the limit of a single call.
        let rest = limits.max_frame_bytes.checked_sub(*size + ENVELOPE)?;
        let request = text(&json!({"method":"reduce", "action":action})).ok()?;
        let [part, whole] = SURE;
        let fuel = limits.fuel(request.len() + *size) / whole * part;
        let mut own = self.copy(&kept.base).ok()?;
        let answer = self.ask(&mut own, "chain", &request, fuel, rest);
        let first = *size;
        let answer = match answer {
            Ok((edit, cost)) => {
                kept.room += COPIES * (cost.received + tree(&edit));
                let edit: Edit = serde_json::from_value(edit).ok()?;
                if let Some(change) = &edit.change {
                    change.clone().apply(state)?;
                    *size = length(state).ok()?;
                    // The next state is in the answer of a single call.
                    if *size + cost.received + ENVELOPE > limits.max_frame_bytes {
                        return None;
                    }
                }
                Ok((edit, cost))
            }
            Err(Stop::Refusal(error)) => Err(error),
            Err(_) => return None,
        };
        // The guest frees the text of the states, and uses its place again.
        let memory = own.memory.data_size(&own.store) + kept.room + 4 * first.max(*size);
        let need = Need {
            reading: kept.reading,
            reducing: answer.as_ref().map_or(0, |(_, cost)| cost.fuel) / part * whole,
            memory: memory + memory / 8,
        };
        if need.memory > limits.max_memory_bytes {
            return None;
        }
        let (edit, cost) = match answer {
            Ok(answer) => answer,
            Err(error) => return Some((Err(error), need)),
        };
        if let Some(change) = &edit.change {
            let request = json!({"method":"apply", "scope":action["scope"], "change":change});
            let applied = self.tell(&mut kept.base, &request).ok()?;
            kept.reading += CHANGED * applied.fuel.saturating_sub(kept.idle);
        }
        kept.answers += cost.received;
        Some((Ok(edit), need))
    }

    fn single(&self, index: usize, state: &Value, action: &Value) -> Result<Transition> {
        let request = Reduce {
            action,
            index,
            method: "reduce",
            state,
        };
        let most = self.options.max_frame_bytes;
        let size = length(&request)?;
        if size > most {
            return Err(too_large("a call", size, most));
        }
        if self.keeps
            && let Some(answer) = self.brief(index, state, action)
        {
            let next = answer?;
            let size = length(&Answer { value: &next })?;
            return match size > most {
                true => Err(too_large("an answer", size, most)),
                false => Ok(next),
            };
        }
        serde_json::from_value(self.invoke(request)?).map_err(fault)
    }

    /// A single call in two requests, so that the guest does not write the whole
    /// state, and does not check it as the host does. `None` if one request has
    /// to give the answer. A change can need more memory than the whole state.
    fn brief(&self, index: usize, state: &Value, action: &Value) -> Option<Result<Transition>> {
        let mut own = self.instance().ok()?;
        let states = std::iter::once((scope_of(action), state));
        self.give(&mut own, index, states).ok()?;
        let request = text(&json!({"method":"reduce", "action":action})).ok()?;
        let fuel = self.options.fuel(request.len() + length(state).ok()?);
        let most = self.options.max_frame_bytes;
        let edit = match self.ask(&mut own, "chain", &request, fuel, most) {
            Ok((edit, _)) => serde_json::from_value::<Edit>(edit).ok()?,
            Err(Stop::Unfit(_)) => return None,
            // The code of the package ran, and would do the same again.
            Err(stop) => return Some(Err(stop.into())),
        };
        let mut next = Transition::new(state.clone());
        if let Some(change) = edit.change {
            change.apply(&mut next.state)?;
        }
        next.dispatches = edit.dispatches;
        Some(Ok(next))
    }

    /// A request of a batch that has no answer.
    fn tell(&self, running: &mut Running, request: &impl Serialize) -> Result<Cost> {
        let request = text(request)?;
        let fuel = self.options.fuel(request.len());
        let most = self.options.max_frame_bytes;
        match self.ask(running, "chain", &request, fuel, most)? {
            (Value::Bool(true), cost) => Ok(cost),
            _ => Err(fault("invalid answer to a part of a batch")),
        }
    }

    /// Exchange one request and its answer with this function of the guest. Both
    /// have at most `most` bytes.
    fn ask(
        &self,
        running: &mut Running,
        function: &str,
        request: &[u8],
        fuel: u64,
        most: usize,
    ) -> std::result::Result<(Value, Cost), Stop> {
        if request.len() > most {
            return Err(Stop::Unfit(too_large("a call", request.len(), most)));
        }
        let Running {
            store,
            instance,
            memory,
        } = running;
        store.set_fuel(fuel).map_err(fault)?;
        let prepare = instance
            .get_typed_func::<u32, u32>(&*store, "prepare")
            .map_err(|_| fault("this module exports no model. Build it with `ph-rs build`, or with the feature ph-model/guest"))?;
        let run = instance
            .get_typed_func::<(), u32>(&*store, function)
            .map_err(fault)?;
        let output = instance
            .get_typed_func::<(), u32>(&*store, "output")
            .map_err(fault)?;
        let trap = |error: wasmi::Error| {
            let code = error.as_trap_code();
            let error = trap(&self.options, error);
            match code {
                Some(TrapCode::OutOfFuel) => Stop::Fuel(error),
                Some(TrapCode::GrowthOperationLimited) => Stop::Unfit(error),
                _ => Stop::Host(error),
            }
        };
        let ptr = prepare
            .call(&mut *store, u32::try_from(request.len()).map_err(fault)?)
            .map_err(trap)?;
        memory
            .write(&mut *store, ptr as usize, request)
            .map_err(fault)?;
        let len = run.call(&mut *store, ()).map_err(trap)? as usize;
        if len > most {
            return Err(Stop::Unfit(too_large("an answer", len, most)));
        }
        let start = output.call(&mut *store, ()).map_err(trap)? as usize;
        let end = start
            .checked_add(len)
            .ok_or_else(|| fault("invalid guest offset"))?;
        let bytes = memory
            .data(&*store)
            .get(start..end)
            .ok_or_else(|| fault("invalid output buffer"))?;
        let mut packet: Value =
            serde_json::from_slice(bytes).map_err(|error| Stop::Unfit(fault(error)))?;
        let value = packet.get_mut("value").map(Value::take);
        match (value, packet.get("error")) {
            (Some(value), None) if !value.is_null() => {
                let left = store.get_fuel().map_err(fault)?;
                let cost = Cost {
                    fuel: fuel - left,
                    received: len,
                };
                Ok((value, cost))
            }
            (None, Some(Value::String(error))) => {
                Err(ModelError::from(DomainError::new("REDUCER_ERROR", error)).into())
            }
            (None, Some(error)) => {
                let message = error["message"]
                    .as_str()
                    .ok_or_else(|| fault("malformed guest error"))?;
                Err(match error["kind"].as_str() {
                    Some("domain") => DomainError::new(
                        error["code"]
                            .as_str()
                            .ok_or_else(|| fault("domain error lacks code"))?,
                        message,
                    )
                    .into(),
                    Some("invalid") => ModelError::Invalid(message.to_owned()),
                    Some("unavailable") => ModelError::Unavailable(message.to_owned()),
                    Some("host") => fault(message),
                    _ => fault("unknown guest error"),
                }
                .into())
            }
            _ => Err(fault("malformed response envelope").into()),
        }
    }
}

#[derive(Deserialize)]
struct Descriptor {
    version: u32,
    definition: Value,
    from: Option<u32>,
}

fn embedded(guest: Arc<Guest>, description: Value) -> Result<Vec<Model>> {
    if description["abi"] != ABI_VERSION {
        return Err(fault("expected a code-first ABI 1 model package"));
    }
    let descriptors: Vec<Descriptor> =
        serde_json::from_value(description["models"].clone()).map_err(fault)?;
    if descriptors.is_empty() {
        return Err(fault("empty model package"));
    }
    let mut models = Vec::with_capacity(descriptors.len());
    let mut registry = Registry::new();
    for (index, descriptor) in descriptors.into_iter().enumerate() {
        let runner = guest.clone();
        let validation = guest.clone();
        let scalars = guest.clone();
        let state_validation = guest.clone();
        let outputs = guest.clone();
        let mut model = Model::new(
            descriptor.definition,
            descriptor.version,
            move |state, action, _| runner.single(index, state, action),
        )?
        .without_context()
        .with_host_input_validation()
        .with_input_validator(move |operation, input| {
            let result = validation.invoke(json!({
                "method":"validateInput", "index":index, "scope":operation["scope"],
                "actionType":operation["actionType"], "input":input
            }))?;
            if result != true {
                return Err(fault("invalid validator response"));
            }
            Ok(())
        })
        .with_state_validator(move |scope, state| {
            state_validation.validate_state(index, scope, state)
        })?
        .with_output_error(move |scope, state, error| {
            // The guest also knows the place of a wrong scalar of the package.
            let error = match outputs.validate_state(index, scope, state) {
                Err(ModelError::Invalid(text)) => text,
                _ => error.to_string(),
            };
            fault(format!("invalid {scope} reducer output: {error}"))
        })
        .with_package_validator(move |checks, _| {
            let accepted = scalars.invoke(json!({
                "method":"validateScalars", "index":index, "checks":checks
            }))?;
            accepted
                .as_bool()
                .ok_or_else(|| fault("invalid scalar response"))
        })?;
        if guest.chains() {
            let runner = guest.clone();
            model = model.with_batch(move |states, actions| runner.reduce(index, states, actions));
        }
        if let Some(from) = descriptor.from {
            let runner = guest.clone();
            model = model.with_upgrade(from, move |document, action| {
                runner.invoke(
                    json!({"method":"upgrade","index":index,"document":document,"action":action}),
                )
            });
        }
        registry.register(model.clone())?;
        models.push(model);
    }
    Ok(models)
}

fn single(mut models: Vec<Model>) -> Result<Model> {
    if models.len() != 1 {
        return Err(fault("expected one model, use load_all for a package"));
    }
    Ok(models.remove(0))
}

impl WasmOptions {
    /// Load an ABI 1 package containing one or more model versions.
    pub fn load_all(&self, bytes: &[u8]) -> Result<Vec<Model>> {
        let guest = Guest::compile(bytes, self)?;
        let description = guest.invoke(json!({"method":"describe"}))?;
        embedded(guest, description)
    }

    pub fn load_embedded(&self, bytes: &[u8]) -> Result<Model> {
        single(self.load_all(bytes)?)
    }

    /// Verify the supplied Powerhouse definition before binding one model.
    /// The original ledger guest publishes JSON Schema and needs its separately
    /// materialized, approved code-first definition.
    pub fn load(&self, bytes: &[u8], definition: Value) -> Result<Model> {
        let guest = Guest::compile(bytes, self)?;
        let description = guest.invoke(json!({"method":"describe"}))?;
        if description.get("abi").is_some() {
            let model = single(embedded(guest, description)?)?;
            if model.definition() != &definition {
                return Err(fault(
                    "approved definition differs from embedded definition",
                ));
            }
            return Ok(model);
        }
        let version = description["version"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| fault("missing guest version"))?;
        let model =
            Model::new(definition, version, move |state, action, _| {
                guest.invoke(json!({
                "method":"reduce","kind":action["type"],"state":state,"input":action["input"]
            })).map(Transition::new)
            })?
            .without_context();
        schema::verify(&model, &description)?;
        Ok(model)
    }
}

pub fn load_all(bytes: &[u8]) -> Result<Vec<Model>> {
    WasmOptions::default().load_all(bytes)
}
pub fn load_embedded(bytes: &[u8]) -> Result<Model> {
    WasmOptions::default().load_embedded(bytes)
}
pub fn load(bytes: &[u8], definition: Value) -> Result<Model> {
    WasmOptions::default().load(bytes, definition)
}

#[cfg(test)]
#[path = "../tests/both_ways.rs"]
mod both_ways;

#[cfg(test)]
mod tests {
    use super::{both_ways::both_ways, *};

    fn statics() -> Vec<u8> {
        let target = std::env::var_os("PH_GUEST_TARGET").unwrap_or("../../target".into());
        let wasm = "wasm32-unknown-unknown/release/examples/statics_model.wasm";
        std::fs::read(std::path::Path::new(&target).join(wasm)).unwrap()
    }

    /// The first model, with a limit that is too low to load it.
    fn with_fuel(wasm: &[u8], fuel: u64, keeps: bool) -> Model {
        let options = WasmOptions::default();
        let mut guest = Guest::compile(wasm, &options).unwrap();
        let description = guest.invoke(json!({"method":"describe"})).unwrap();
        // The first use of a function also needs the fuel to compile it.
        let first = description["models"][0]["definition"]["specifications"][0]["state"]["global"]
            ["initialValue"]
            .clone();
        let states = json!({"global":first});
        for kind in kinds() {
            let actions = vec![grow(&kind, 40, 1); 3];
            guest.reduce(0, &states, &actions);
            let next = guest.single(0, &first, &actions[0]).unwrap();
            for method in ["reduce", "validateState"] {
                let request = json!({
                    "method":method, "index":0, "scope":"global",
                    "state":next.state, "action":actions[0]
                });
                guest.invoke(request).unwrap();
            }
        }
        let own = Arc::get_mut(&mut guest).unwrap();
        own.options.fuel = fuel;
        own.keeps &= keeps;
        embedded(guest, description).unwrap().remove(0)
    }

    /// A batch, single calls and the calls of a guest that keeps no state give
    /// the same, until the instructions are not enough.
    #[test]
    #[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
    fn a_batch_has_the_instructions_of_single_calls() {
        let (wasm, kinds) = (&statics(), &kinds());
        let run = |kind: usize| {
            let mut seed = 7 + kind;
            let actions = (2..70).map(|times| {
                seed = seed * 48271 % 0x7fff_ffff;
                match kinds.get(kind) {
                    Some(kind) => grow(kind, times, 0),
                    None => grow(&kinds[seed % 8], times, seed as u32 % 3),
                }
            });
            let actions: Vec<_> = actions.collect();
            let (rows, batches) = both_ways(&with_fuel(wasm, 2_000_000, true), &actions);
            // A guest that keeps no state accepts less, and gives the same.
            let (whole, _) = both_ways(&with_fuel(wasm, 2_000_000, false), &actions);
            let last = whole.len() - 1;
            assert!(last < rows.len() && whole[..last] == rows[..last], "{kind}");
            let ends = matches!(rows.last(), Some(Err(ModelError::Host(_))));
            println!("{kind}: {} and {last} rows, {batches:?}", rows.len());
            [ends, batches.iter().any(|rows| *rows > 2)]
        };
        let ends = std::thread::scope(|threads| {
            let runs = [0, 1, 2, 3, 5, 6, 8, 9].map(|kind| threads.spawn(move || run(kind)));
            runs.map(|run| run.join().unwrap())
        });
        let count = |n: usize| ends.iter().filter(|kind| kind[n]).count();
        assert!(count(0) > 3 && count(1) > 3, "{ends:?}");
    }

    /// Values of all kinds of types.
    fn kinds() -> [Value; 8] {
        [
            json!({"texts":["t".repeat(900)], "links":["https://a.b/c?d=e#f"]}),
            json!({"texts":["\"\n\u{1}"], "tail":"/x"}),
            json!({"numbers":[5e-324, 1.234_567_89e-300, 0.1, -0.0, 7]}),
            json!({"parts":[{"id":"a","on":true}, {"id":"b","on":false}]}),
            json!({"codes":["CODE_249", "CODE_0"], "dates":["2026-01-01T00:00:00.000Z"]}),
            json!({"shapes":2, "lists":[[1, 2], [], [3]]}),
            json!({"wide":1, "maps":[{"":{"":{"":1}}}, {"a":null,"b":[[[]]]}]}),
            json!({"codes":["CODE_200"], "links":["https://a.b"], "tail":"/x"}),
        ]
    }

    fn grow(kind: &Value, times: usize, drop: u32) -> Value {
        let mut input = json!({
            "texts":[], "links":[], "numbers":[], "parts":[], "codes":[], "dates":[],
            "lists":[], "maps":[], "shapes":0, "wide":0, "tail":"", "drop":drop
        });
        for (name, value) in kind.as_object().unwrap() {
            input[name] = match value {
                Value::Array(items) => (0..times).flat_map(|_| items.clone()).collect(),
                Value::Number(count) => json!(count.as_u64().unwrap() * times as u64),
                other => other.clone(),
            };
        }
        json!({"type":"GROW", "scope":"global", "input":input})
    }

    /// The lowest ratio of what a batch counts to what the single call needs: to
    /// read the state, to reduce it, and for memory. First, all actions have one kind of values. The
    /// last third has all kinds, and takes values away.
    fn lowest(wasm: &[u8], kind: usize, times: usize, rows: usize) -> [f64; 3] {
        let options = WasmOptions {
            fuel: 1_000_000_000_000,
            max_memory_bytes: 1 << 30,
            ..Default::default()
        };
        let guest = Guest::compile(wasm, &options).unwrap();
        let mut state = options.load_all(wasm).unwrap()[0].initial("global").clone();
        let first = (state.clone(), length(&state).unwrap());
        let states = BTreeMap::from([("global".to_owned(), first)]);
        let mut kept = guest.keep(0, states).unwrap();
        let mut seed = 7 + kind;
        let mut lowest = [f64::MAX; 3];
        for row in 0..rows {
            seed = seed * 48271 % 0x7fff_ffff;
            let action = match row > rows / 3 * 2 {
                true => grow(&kinds()[seed % 8], times, seed as u32 % 3),
                false => grow(&kinds()[kind], times, 0),
            };
            let (edit, need) = guest.step(&mut kept, &action).expect("no limit");
            let mut alone = guest.instance().unwrap();
            let states = std::iter::once(("global", &state));
            let reading = guest.give(&mut alone, 0, states).unwrap();
            let request = text(&json!({"method":"reduce", "action":action})).unwrap();
            let most = options.max_frame_bytes;
            let next = guest.ask(&mut alone, "chain", &request, options.fuel, most);
            let (next, cost) = next.ok().unwrap();
            let edit = edit.unwrap();
            assert_eq!(json!(edit.change), next["change"]);
            edit.change.unwrap().apply(&mut state).unwrap();
            let memory = alone.memory.data_size(&alone.store);
            let ratios = [
                need.reading as f64 / reading as f64,
                need.reducing as f64 / cost.fuel as f64,
                need.memory as f64 / memory as f64,
            ];
            for (lowest, ratio) in lowest.iter_mut().zip(ratios) {
                *lowest = lowest.min(ratio);
            }
        }
        lowest
    }

    #[test]
    #[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
    fn a_batch_counts_more_than_a_single_call_needs() {
        let wasm = statics();
        let runs = [(1, 60), (40, 24)];
        let runs = runs
            .iter()
            .flat_map(|run| (0..8).map(move |kind| (kind, *run)));
        let ratios: Vec<_> = std::thread::scope(|threads| {
            let run = |(kind, (times, rows))| {
                let wasm = &wasm;
                threads.spawn(move || lowest(wasm, kind, times, rows))
            };
            let runs: Vec<_> = runs.map(run).collect();
            runs.into_iter().map(|run| run.join().unwrap()).collect()
        });
        let least = |n: usize| ratios.iter().map(|ratio| ratio[n]).fold(f64::MAX, f64::min);
        let least = [0, 1, 2].map(least);
        println!("the closest ratios: {least:.3?}");
        assert!(least.iter().all(|ratio| *ratio >= 1.1), "{ratios:.2?}");
    }
}
