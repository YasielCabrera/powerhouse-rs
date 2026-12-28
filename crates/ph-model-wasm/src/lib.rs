//! Run import-free code-first models in a resource-limited Wasmi interpreter.
//! Compilation is shared, while each invocation receives a fresh instance. It
//! starts with the memory of an instance that built the models already.
use ph_model::{
    DomainError, Model, ModelError, Registry, Result, Transition, Value, json, limit,
    wasm::ABI_VERSION,
};
use serde::Deserialize;
mod schema;
use std::sync::Arc;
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
}

/// What a guest wrote into its memory while it built its models.
struct Image {
    pages: u64,
    /// The bytes that differ from the ones of a new instance, by their place.
    parts: Vec<(usize, Box<[u8]>)>,
}
/// Two changes with fewer equal bytes between them are one part.
const PART: usize = 1024;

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
        };
        guest.warm = guest.image()?;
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

    fn instance(&self) -> Result<Running> {
        let limits = StoreLimitsBuilder::new()
            .instances(1)
            .memories(1)
            .tables(1)
            .memory_size(self.options.max_memory_bytes)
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
        if let Some(warm) = &self.warm {
            let more = warm.pages.saturating_sub(memory.size(&store));
            memory.grow(&mut store, more).map_err(fault)?;
            for (at, bytes) in &warm.parts {
                memory.write(&mut store, *at, bytes).map_err(fault)?;
            }
        }
        Ok(Running {
            store,
            instance,
            memory,
        })
    }

    fn invoke(&self, request: Value) -> Result<Value> {
        let data = serde_json::to_vec(&request).map_err(fault)?;
        if data.len() > self.options.max_frame_bytes {
            return Err(too_large(
                "a call",
                data.len(),
                self.options.max_frame_bytes,
            ));
        }
        let Running {
            mut store,
            instance,
            memory,
        } = self.instance()?;
        let prepare = instance
            .get_typed_func::<u32, u32>(&store, "prepare")
            .map_err(|_| fault("this module exports no model. Build it with `ph-rs build`, or with the feature ph-model/guest"))?;
        let run = instance
            .get_typed_func::<(), u32>(&store, "run")
            .map_err(fault)?;
        let output = instance
            .get_typed_func::<(), u32>(&store, "output")
            .map_err(fault)?;
        let trap = |error| trap(&self.options, error);
        let ptr = prepare
            .call(&mut store, u32::try_from(data.len()).map_err(fault)?)
            .map_err(trap)?;
        memory
            .write(&mut store, ptr as usize, &data)
            .map_err(fault)?;
        let len = run.call(&mut store, ()).map_err(trap)? as usize;
        if len > self.options.max_frame_bytes {
            return Err(too_large("an answer", len, self.options.max_frame_bytes));
        }
        let start = output.call(&mut store, ()).map_err(trap)? as usize;
        let end = start
            .checked_add(len)
            .ok_or_else(|| fault("invalid guest offset"))?;
        let bytes = memory
            .data(&store)
            .get(start..end)
            .ok_or_else(|| fault("invalid output buffer"))?;
        let packet: Value = serde_json::from_slice(bytes).map_err(fault)?;
        match (packet.get("value"), packet.get("error")) {
            (Some(value), None) if !value.is_null() => Ok(value.clone()),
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
            move |state, action, _| {
                let response = runner.invoke(json!({
                    "method":"reduce","index":index,"state":state,"action":action
                }))?;
                serde_json::from_value::<Transition>(response).map_err(fault)
            },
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
