//! Run import-free code-first models in a resource-limited Wasmi interpreter.
//! Compilation is shared, while each invocation receives a fresh instance. It
//! starts with the memory of an instance that built the models already.
use ph_model::{
    Change, DomainError, Edit, Model, ModelError, Registry, Result, Transition, Value, json, limit,
    wasm::ABI_VERSION,
};
use serde::Deserialize;
use serde_json::Map;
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
    pub fuel: u64,
}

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

struct Guest {
    module: Module,
    options: WasmOptions,
    warm: Option<Image>,
    /// Whether it can reduce many actions with the states that it keeps.
    chains: bool,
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
/// - The request `check` does all that a single call does with the first states
///   and `reduce` does not: it reads, checks, copies and writes them. This fuel
///   and this memory are measured, and the host adds a part to be sure.
/// - To `apply` a change, the guest reads, copies and writes the new values, and
///   checks each whole value that has another content, by its own type. A union
///   is one value. This fuel is measured too. A single call reads and writes the
///   values once, and checks and copies them twice, so it needs less than
///   `CHANGED` times this fuel. The part that an empty change needs too is not
///   for the values.
/// - If the package has code for its scalars, `reduce` does both checks, as a
///   single call. Its fuel is measured for each action.
/// - The memory for the new values is the most that their trees can have, for
///   each of `COPIES`, which includes the text of the answer.
/// - Values that an action takes away never lower a sum.
const MORE: u64 = 16;
const CHANGED: u64 = 3;
const COPIES: usize = 3;

/// The states of a batch in an instance that runs no code of the model.
struct Kept {
    base: Running,
    /// The most bytes that each state can have as JSON.
    sizes: BTreeMap<String, usize>,
    /// The fuel and the memory that only a single call needs.
    spared: u64,
    room: usize,
    /// The fuel to apply a change of nothing.
    idle: u64,
    /// The bytes of the answers.
    answers: usize,
}
/// The most that a single call for an action of a batch needs.
struct Need {
    fuel: u64,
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
            chains: false,
        };
        guest.warm = guest.image()?;
        guest.chains = guest.chains()?;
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

    /// A guest of an earlier SDK has no such function. Each action gets a copy
    /// of a memory, as with `warm`, and a very large one costs more than the
    /// states.
    fn chains(&self) -> Result<bool> {
        let Running {
            store, instance, ..
        } = self.instance()?;
        let chain = instance.get_typed_func::<(), u32>(&store, "chain");
        let small = |warm: &Image| warm.pages <= PAGES;
        Ok(self.warm.as_ref().is_some_and(small) && chain.is_ok())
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

    fn invoke(&self, request: Value) -> Result<Value> {
        let (value, _) = self.ask(&mut self.instance()?, "run", &request, &self.options)?;
        Ok(value)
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
            Some((scope.to_owned(), state))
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

    fn keep(&self, index: usize, states: Map<String, Value>) -> Result<Kept> {
        let sizes = states.iter().map(|(scope, state)| {
            let bytes = serde_json::to_vec(state).map_err(fault)?;
            Ok((scope.clone(), bytes.len()))
        });
        let sizes = sizes.collect::<Result<_>>()?;
        let mut base = self.instance()?;
        let request = json!({"method":"states", "index":index, "states":states});
        let sent = self.tell(&mut base, &request)?;
        let mut copy = self.copy(&base)?;
        let written = self.tell(&mut copy, &json!({"method":"check"}))?;
        let room = copy.memory.data_size(&copy.store) - base.memory.data_size(&base.store);
        let scope = states.keys().next();
        let nothing = Change::Fields(BTreeMap::new(), vec![]);
        let request = json!({"method":"apply", "scope":scope, "change":nothing});
        let idle = self.tell(&mut base, &request)?.fuel;
        let spared = sent.fuel + written.fuel;
        Ok(Kept {
            base,
            sizes,
            spared: spared + spared / MORE,
            room,
            idle,
            answers: 0,
        })
    }

    /// `None` if a single call has to give this answer, or if the answers of
    /// the batch have enough bytes.
    fn step(&self, kept: &mut Kept, action: &Value) -> Option<(Result<Edit>, Need)> {
        if kept.answers > ANSWERS {
            return None;
        }
        let limits = &self.options;
        let size = kept.sizes.get_mut(scope_of(action))?;
        // What the state leaves of the limits of a single call.
        let rest = WasmOptions {
            fuel: limits.fuel.checked_sub(kept.spared)?,
            max_frame_bytes: limits.max_frame_bytes.checked_sub(*size + ENVELOPE)?,
            ..limits.clone()
        };
        let request = json!({"method":"reduce", "action":action});
        let mut own = self.copy(&kept.base).ok()?;
        let answer = self.ask(&mut own, "chain", &request, &rest);
        // At most, the change makes the state so much larger.
        if let Ok((edit, cost)) = &answer {
            *size += cost.received;
            kept.room += COPIES * (cost.received + tree(edit));
        }
        // The guest frees the text of the states, and uses its place again.
        let memory = own.memory.data_size(&own.store) + kept.room + 4 * *size;
        let mut need = Need {
            fuel: kept.spared,
            memory: memory + memory / 8,
        };
        if need.memory > limits.max_memory_bytes {
            return None;
        }
        let (edit, cost) = match answer {
            Ok(answer) => answer,
            Err(error @ (ModelError::Domain(_) | ModelError::Invalid(_))) => {
                return Some((Err(error), need));
            }
            Err(_) => return None,
        };
        let edit: Edit = serde_json::from_value(edit).ok()?;
        if let Some(change) = &edit.change {
            let request = json!({"method":"apply", "scope":action["scope"], "change":change});
            let applied = self.tell(&mut kept.base, &request).ok()?;
            kept.spared += CHANGED * applied.fuel.saturating_sub(kept.idle);
        }
        need.fuel = cost.fuel + kept.spared;
        if need.fuel > limits.fuel {
            return None;
        }
        kept.answers += cost.received;
        Some((Ok(edit), need))
    }

    fn single(&self, index: usize, state: &Value, action: &Value) -> Result<Transition> {
        let response = self.invoke(json!({
            "method":"reduce", "index":index, "state":state, "action":action
        }))?;
        serde_json::from_value(response).map_err(fault)
    }

    /// A request of a batch that has no answer.
    fn tell(&self, running: &mut Running, request: &Value) -> Result<Cost> {
        match self.ask(running, "chain", request, &self.options)? {
            (Value::Bool(true), cost) => Ok(cost),
            _ => Err(fault("invalid answer to a part of a batch")),
        }
    }

    /// Exchange one request and its answer with this function of the guest.
    fn ask(
        &self,
        running: &mut Running,
        function: &str,
        request: &Value,
        limits: &WasmOptions,
    ) -> Result<(Value, Cost)> {
        let (fuel, most) = (limits.fuel, limits.max_frame_bytes);
        let data = serde_json::to_vec(request).map_err(fault)?;
        if data.len() > most {
            return Err(too_large("a call", data.len(), most));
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
        let trap = |error| trap(&self.options, error);
        let ptr = prepare
            .call(&mut *store, u32::try_from(data.len()).map_err(fault)?)
            .map_err(trap)?;
        memory
            .write(&mut *store, ptr as usize, &data)
            .map_err(fault)?;
        let len = run.call(&mut *store, ()).map_err(trap)? as usize;
        if len > most {
            return Err(too_large("an answer", len, most));
        }
        let start = output.call(&mut *store, ()).map_err(trap)? as usize;
        let end = start
            .checked_add(len)
            .ok_or_else(|| fault("invalid guest offset"))?;
        let bytes = memory
            .data(&*store)
            .get(start..end)
            .ok_or_else(|| fault("invalid output buffer"))?;
        let mut packet: Value = serde_json::from_slice(bytes).map_err(fault)?;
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
                Err(DomainError::new("REDUCER_ERROR", error).into())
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
                })
            }
            _ => Err(fault("malformed response envelope")),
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
            let result = state_validation.invoke(json!({
                "method":"validateState", "index":index, "scope":scope, "state":state
            }))?;
            if result != true {
                return Err(fault("invalid state response"));
            }
            Ok(())
        })?
        .with_package_validator(move |checks| {
            let accepted = scalars.invoke(json!({
                "method":"validateScalars", "index":index, "checks":checks
            }))?;
            accepted
                .as_bool()
                .ok_or_else(|| fault("invalid scalar response"))
        })?;
        if guest.chains {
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
mod tests {
    use super::*;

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

    /// The lowest ratio of what a batch counts to what the single call needs,
    /// for fuel and for memory. First, all actions have one kind of values. The
    /// last third has all kinds, and takes values away.
    fn lowest(wasm: &[u8], kind: usize, times: usize, rows: usize) -> [f64; 2] {
        let options = WasmOptions {
            fuel: 1_000_000_000_000,
            max_memory_bytes: 1 << 30,
            ..Default::default()
        };
        let guest = Guest::compile(wasm, &options).unwrap();
        let mut state = options.load_all(wasm).unwrap()[0].initial("global").clone();
        let states = Map::from_iter([("global".to_owned(), state.clone())]);
        let mut kept = guest.keep(0, states).unwrap();
        let mut seed = 7 + kind;
        let mut lowest = [f64::MAX; 2];
        for row in 0..rows {
            seed = seed * 48271 % 0x7fff_ffff;
            let action = match row > rows / 3 * 2 {
                true => grow(&kinds()[seed % 8], times, seed as u32 % 3),
                false => grow(&kinds()[kind], times, 0),
            };
            let (edit, need) = guest.step(&mut kept, &action).expect("no limit");
            let request = json!({"method":"reduce", "index":0, "state":state, "action":action});
            let mut alone = guest.instance().unwrap();
            let (next, cost) = guest.ask(&mut alone, "run", &request, &options).unwrap();
            edit.unwrap().change.unwrap().apply(&mut state).unwrap();
            assert_eq!(state, next["state"]);
            let memory = alone.memory.data_size(&alone.store);
            let fuel = need.fuel as f64 / cost.fuel as f64;
            lowest[0] = lowest[0].min(fuel);
            lowest[1] = lowest[1].min(need.memory as f64 / memory as f64);
        }
        lowest
    }

    #[test]
    #[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
    fn a_batch_counts_more_than_a_single_call_needs() {
        let target = std::env::var_os("PH_GUEST_TARGET").unwrap_or("../../target".into());
        let wasm = "wasm32-unknown-unknown/release/examples/statics_model.wasm";
        let wasm = std::fs::read(std::path::Path::new(&target).join(wasm)).unwrap();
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
        let message = format!("fuel {:.3}, memory {:.3}", least(0), least(1));
        println!("the closest ratios: {message}");
        assert!(
            least(0) >= 1.1 && least(1) >= 1.1,
            "{message}: {ratios:.2?}"
        );
    }
}
