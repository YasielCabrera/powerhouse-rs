//! Synchronous execution of trusted code-first npm, JS and TS packages.
//!
//! A worker runs with the invoking user's permissions. Resource limits bound
//! the RPC channel and V8 heap; they do not sandbox a package's filesystem,
//! network, subprocesses or environment.
mod batch;
mod bundler;
mod host;
mod output;
#[cfg(feature = "quickjs")]
mod quickjs;
mod remote;
mod secrets;
mod worker;
pub use bundler::{Bundled, bundle, bundle_or_node};
pub use host::decode_reply;
pub use output::{Forwarder, LAST_OUTPUT, LOG_TARGET, LastErrors, Names, Output};
#[cfg(feature = "quickjs")]
pub use quickjs::{QuickJsAnswer, QuickJsInstance, QuickJsModule, QuickJsOptions, load_bundle};
pub use remote::{REMOTE_HOST, Remote, RemoteChain, Replies, bind_remote, check_initial};
pub use secrets::Secrets;

use batch::Chain;
use host::{Engine, Host};
use ph_model::{Allowance, Edit, Model, ModelError, Registry, Result, Transition, Value, json};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use worker::{SCRIPT, Worker};

#[derive(Clone)]
pub struct NodeOptions {
    /// Resolution root for relative paths, npm exports and document-model.
    pub project_root: PathBuf,
    pub node: OsString,
    /// The import and inspection of a module, before its first call. The first
    /// import reads every dependency from disk. With a cold file cache and a
    /// virus scanner that can take much longer than any call.
    pub startup_timeout: Duration,
    /// Each call after the import.
    pub timeout: Duration,
    pub max_frame_bytes: usize,
    pub heap_mb: u32,
    /// The calls of a workflow piece after which another process gets the next
    /// one. Nothing else uses it.
    pub max_requests: u32,
    /// A replay sends many operations in one message, which ends after this
    /// time. The edits of all other documents with a model of this process wait
    /// for it.
    pub batch: Duration,
    /// End the process after this time without a call. The next call starts it
    /// again, which takes a part of a second. None keeps it.
    pub idle: Option<Duration>,
    /// Where the console of the package goes.
    pub output: Output,
    /// The package that the log names. The default is the module.
    pub package: Option<String>,
    /// Explicit application-approved environment in addition to PATH.
    /// On Windows a worker also receives SystemRoot.
    pub environment: BTreeMap<OsString, OsString>,
    /// When supplied, local module imports must be in this list. Installed
    /// node_modules are still trusted. This check is not a filesystem sandbox.
    pub approved_sources: Option<Vec<PathBuf>>,
    /// Runs before a stopped process is started again. Return an error when
    /// the sources on disk are no longer the approved ones.
    pub recheck: Option<Recheck>,
    /// Runs when a process ends although nobody stopped it.
    pub crashed: Option<Crashed>,
}

/// Receives the package and the part of it that crashed.
#[derive(Clone)]
pub struct Crashed(Arc<Report>);
type Report = dyn Fn(&str, &str) + Send + Sync;

impl Crashed {
    pub fn new(report: impl Fn(&str, &str) + Send + Sync + 'static) -> Self {
        Self(Arc::new(report))
    }
    pub fn report(&self, package: &str, part: &str) {
        (self.0)(package, part);
    }
}

#[derive(Clone)]
pub struct Recheck(Arc<dyn Fn() -> Result<()> + Send + Sync>);

impl Recheck {
    pub fn new(check: impl Fn() -> Result<()> + Send + Sync + 'static) -> Self {
        Self(Arc::new(check))
    }
}

impl std::fmt::Debug for Recheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Recheck")
    }
}

/// The values of the environment can be secret, so this shows only the names.
impl std::fmt::Debug for NodeOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeOptions")
            .field("project_root", &self.project_root)
            .field("node", &self.node)
            .field("timeout", &self.timeout)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("heap_mb", &self.heap_mb)
            .field("environment", &self.environment.keys())
            .field("approved_sources", &self.approved_sources)
            .finish_non_exhaustive()
    }
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self {
            project_root: ".".into(),
            node: "node".into(),
            startup_timeout: Duration::from_secs(120),
            timeout: Duration::from_secs(10),
            max_frame_bytes: 16 * 1024 * 1024,
            heap_mb: 256,
            max_requests: 1000,
            batch: Duration::from_millis(100),
            idle: None,
            output: Output::Log,
            package: None,
            environment: BTreeMap::new(),
            approved_sources: None,
            recheck: None,
            crashed: None,
        }
    }
}

/// The host variables that a worker inherits. Everything else, including the
/// secrets of a server, needs an explicit entry in `NodeOptions::environment`.
/// Windows cannot load its random number and socket libraries without SystemRoot.
pub fn inherited_environment() -> impl Iterator<Item = (&'static str, OsString)> {
    let names: &[&str] = if cfg!(windows) {
        &["PATH", "SystemRoot"]
    } else {
        &["PATH"]
    };
    names
        .iter()
        .filter_map(|name| Some((*name, std::env::var_os(name)?)))
}

/// Public exports of the exact entrypoint. Array lengths help discover grouped exports.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
pub struct Export {
    pub name: String,
    pub kind: String,
    pub length: Option<usize>,
}

#[derive(Deserialize)]
struct Descriptor {
    definition: Value,
    version: u32,
    from: Option<u32>,
}

impl NodeOptions {
    fn sources(&self) -> Option<Vec<&Path>> {
        let sources = self.approved_sources.as_ref()?;
        Some(sources.iter().map(|path| dunce::simplified(path)).collect())
    }

    pub fn inspect(&self, specifier: &str) -> Result<Vec<Export>> {
        let mut worker = Worker::start(self, Some(specifier))?;
        let response = worker.open(json!({
            "method":"inspect", "specifier":specifier,
            "approvedSources":self.sources()
        }))?;
        serde_json::from_value(response)
            .map_err(|e| ModelError::Host(format!("invalid export listing: {e}")))
    }

    /// Load one chosen export, or discover all code-first modules when `export`
    /// is empty. Selected factories may return a promise.
    pub fn load(&self, specifier: &str, export: &str) -> Result<Vec<Model>> {
        self.load_with(specifier, export, &[])
    }

    /// Supply positional JSON arguments to a selected package factory.
    pub fn load_with(&self, specifier: &str, export: &str, args: &[Value]) -> Result<Vec<Model>> {
        if specifier.is_empty() {
            return Err(ModelError::Invalid("empty package specifier".into()));
        }
        if !args.is_empty() && export.trim().is_empty() {
            return Err(ModelError::Invalid(
                "factory arguments need a named export".into(),
            ));
        }
        let request = json!({
            "method": "open", "specifier": specifier, "export": export,
            "args":args, "approvedSources":self.sources()
        });
        let options = self.clone();
        let start = move || {
            let mut worker = Worker::start(&options, request["specifier"].as_str())?;
            let models = worker.open(request.clone())?;
            Ok((worker, models))
        };
        let recheck = self.recheck.clone();
        let mut host = Host::new(start()?, move || {
            if let Some(Recheck(check)) = &recheck {
                check()?;
            }
            start()
        });
        if let Some(crashed) = self.crashed.clone() {
            let package = self.package.clone().unwrap_or_else(|| specifier.to_owned());
            host.on_crash(move || crashed.report(&package, "models"));
        }
        host_models(host.shared(self.idle)?)
    }
}

/// Bind the models of a host that replaces its engine after a fault.
fn host_models<E: Engine + 'static>(host: Arc<Host<E>>) -> Result<Vec<Model>> {
    let calls = host.clone();
    let chains = host.clone();
    let calls = Direct {
        call: move |request, allowance: &Allowance| calls.call(request, allowance),
        chain: E::CHAINS.then(|| Box::new(move |chain: &Chain| chains.chain(chain)) as _),
    };
    let models = bind_calls(host.models().clone(), Arc::new(calls))?;
    let engine = ph_model::Engine::new();
    Ok(models
        .into_iter()
        .map(|model| {
            let host = host.clone();
            let model = model.with_engine(engine.clone());
            model.with_health(move || host.unavailable())
        })
        .collect())
}

/// The scopes that the request does not have already. `runtime.mjs` puts
/// `state` in its place, also in packages that contain an older copy. It reads
/// the `document` scope from the context, so that one stays.
fn other_scopes<'a>(
    context: &'a Value,
    action: &Value,
) -> impl Iterator<Item = (&'a String, &'a Value)> + use<'a> {
    let own = action["scope"].as_str().filter(|own| *own != "document");
    let own = own.map(str::to_owned);
    let scopes = context["state"].as_object().into_iter().flatten();
    scopes.filter(move |(name, _)| Some(*name) != own.as_ref())
}

/// Runs the functions of the models of one package.
trait Calls: Send + Sync + 'static {
    fn reduce(
        &self,
        index: usize,
        state: &Value,
        action: &Value,
        context: &Value,
    ) -> Result<Transition>;
    /// `creator` is the name of the function that makes the action.
    fn validate_input(&self, index: usize, creator: &Value, input: &Value) -> Result<()>;
    fn validate_scalars(
        &self,
        index: usize,
        checks: &[(&str, &Value)],
        allowance: &Allowance,
    ) -> Result<bool>;
    fn upgrade(&self, index: usize, document: &Value, action: &Value) -> Result<Value>;
    /// Whether `reduce_batch` has answers.
    fn takes_batch(&self) -> bool {
        false
    }
    /// See [`Model::with_batch`].
    fn reduce_batch(&self, _index: usize, _: &Value, _: &[Value]) -> Vec<Result<Edit>> {
        vec![]
    }
}

type RunChain = dyn Fn(&Chain) -> Vec<Result<Edit>> + Send + Sync;
/// Each call is one message, and its answer comes at once.
struct Direct<F> {
    call: F,
    chain: Option<Box<RunChain>>,
}
impl<F: Fn(Value, &Allowance) -> Result<Value> + Send + Sync + 'static> Direct<F> {
    /// A call with a limit of its own.
    fn ask(&self, request: Value) -> Result<Value> {
        (self.call)(request, &Allowance::default())
    }
}
impl<F: Fn(Value, &Allowance) -> Result<Value> + Send + Sync + 'static> Calls for Direct<F> {
    fn reduce(
        &self,
        index: usize,
        state: &Value,
        action: &Value,
        context: &Value,
    ) -> Result<Transition> {
        let scopes = other_scopes(context, action);
        let scopes = scopes.map(|(name, state)| (name.clone(), state.clone()));
        let response = self.ask(json!({
            "method": "reduce", "index": index, "state": state, "action": action,
            "context": {"state": Value::Object(scopes.collect())}
        }))?;
        serde_json::from_value(response)
            .map_err(|e| ModelError::Host(format!("invalid reducer response: {e}")))
    }
    fn validate_input(&self, index: usize, creator: &Value, input: &Value) -> Result<()> {
        valid_input(self.ask(json!({
            "method":"validateInput", "index":index, "creator":creator, "input":input
        }))?)
    }
    fn validate_scalars(
        &self,
        index: usize,
        checks: &[(&str, &Value)],
        allowance: &Allowance,
    ) -> Result<bool> {
        let request = json!({"method":"validateScalars", "index":index, "checks":checks});
        valid_scalars((self.call)(request, allowance)?)
    }
    fn upgrade(&self, index: usize, document: &Value, action: &Value) -> Result<Value> {
        self.ask(json!({
            "method": "upgrade", "index": index, "document": document, "action": action
        }))
    }
    fn takes_batch(&self) -> bool {
        self.chain.is_some()
    }
    fn reduce_batch(&self, index: usize, states: &Value, actions: &[Value]) -> Vec<Result<Edit>> {
        let Some(run) = &self.chain else {
            return vec![];
        };
        Chain::new(index, states, actions).map_or_else(Vec::new, |chain| run(&chain))
    }
}
fn valid_input(answer: Value) -> Result<()> {
    if answer != true {
        return Err(ModelError::Host("invalid validator response".into()));
    }
    Ok(())
}
fn valid_scalars(answer: Value) -> Result<bool> {
    answer
        .as_bool()
        .ok_or_else(|| ModelError::Host("invalid scalar response".into()))
}

/// Bind a synchronous code-first host, including the browser worker.
pub fn bind(
    descriptions: Value,
    call: impl Fn(Value) -> Result<Value> + Send + Sync + 'static,
) -> Result<Vec<Model>> {
    let chain = None;
    let call = move |request, _: &Allowance| call(request);
    bind_calls(descriptions, Arc::new(Direct { call, chain }))
}

fn bind_calls(descriptions: Value, calls: Arc<impl Calls>) -> Result<Vec<Model>> {
    let descriptions: Vec<Descriptor> = serde_json::from_value(descriptions)
        .map_err(|e| ModelError::Host(format!("invalid model listing: {e}")))?;
    if descriptions.is_empty() {
        return Err(ModelError::Invalid("no code-first exports".into()));
    }
    let mut models = Vec::new();
    let mut registry = Registry::new();
    for (index, item) in descriptions.into_iter().enumerate() {
        let execution = calls.clone();
        let validation = calls.clone();
        let scalars = calls.clone();
        let mut model = Model::new(
            item.definition,
            item.version,
            move |state, action, context| execution.reduce(index, state, action, context),
        )?
        .with_host_input_validation()
        .without_replay_state_checks()
        .with_input_validator(move |operation, input| {
            validation.validate_input(index, &operation["creatorKey"], input)
        })
        .with_package_validator(move |checks, allowance| {
            scalars.validate_scalars(index, checks, allowance)
        })?;
        if calls.takes_batch() {
            let batch = calls.clone();
            model =
                model.with_batch(move |states, actions| batch.reduce_batch(index, states, actions));
        }
        if let Some(previous) = item.from {
            let migration = calls.clone();
            model = model.with_upgrade(previous, move |document, action| {
                migration.upgrade(index, document, action)
            });
        }
        registry.register(model.clone())?;
        models.push(model);
    }
    models.sort_by(|a, b| (a.id(), a.version()).cmp(&(b.id(), b.version())));
    Ok(models)
}

pub fn inspect(specifier: &str) -> Result<Vec<Export>> {
    NodeOptions::default().inspect(specifier)
}

pub fn load(specifier: &str, export: &str) -> Result<Vec<Model>> {
    NodeOptions::default().load(specifier, export)
}

/// Common ES module loader used by trusted model and extension workers.
pub const SOURCE_LOADER: &str = include_str!("../loader.mjs");

/// A command for Node. An installed desktop app for Windows has no console,
/// and the system would open a visible one for each of its Node processes.
pub fn node_command(program: &std::path::Path) -> std::process::Command {
    #[allow(unused_mut)]
    let mut command = std::process::Command::new(program);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::System::{Console::GetConsoleWindow, Threading::CREATE_NO_WINDOW};
        // SAFETY: the function has no arguments and only reads.
        if unsafe { GetConsoleWindow() }.is_null() {
            command.creation_flags(CREATE_NO_WINDOW);
        }
    }
    command
}

/// Launch Node with `--input-type=module --eval <bootstrap> <source.len()>`
/// and write the embedded module to stdin before starting the RPC protocol.
pub const NODE_BOOTSTRAP: &str = inline_script(include_str!("../bootstrap.mjs"));

/// A script for `node --eval`. A command line on Windows has at most 32,767
/// characters with all arguments. Use this for a constant, so that a script
/// that is too long stops the build on each system. Node also reads a module
/// from stdin, and that has no such limit.
pub const fn inline_script(script: &str) -> &str {
    let bytes = script.as_bytes();
    let (mut length, mut at) = (0, 0);
    while at < bytes.len() {
        // Windows needs another character in front of these.
        length += if matches!(bytes[at], b'"' | b'\\') {
            2
        } else {
            1
        };
        at += 1;
    }
    assert!(
        length <= 16 * 1024,
        "this script is too long for a command line. Give it to Node on stdin"
    );
    script
}

#[cfg(test)]
mod tests {
    #[test]
    #[should_panic(expected = "too long for a command line")]
    fn a_long_script_is_no_argument() {
        // Windows doubles the length of this one.
        super::inline_script(&"\"".repeat(9 * 1024));
    }
}
