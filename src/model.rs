use crate::{Action, state_hash};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

type Reduce = dyn FnMut(&Value, &Action) -> Result<Value>;

/// A v3 global state reducer for a single version of a code-first model.
pub struct Model {
    pub id: String,
    pub version: u32,
    pub initial: Value,
    pub(crate) initial_local: Value,
    definition: Option<Value>,
    reducer: Box<Reduce>,
}

impl Model {
    pub fn new(
        id: &str,
        version: u32,
        initial: Value,
        reducer: impl FnMut(&Value, &Action) -> Result<Value> + 'static,
    ) -> Self {
        Self {
            id: id.to_owned(),
            version,
            initial,
            initial_local: json!({}),
            definition: None,
            reducer: Box::new(reducer),
        }
    }

    /// Pair the portable metadata produced by Powerhouse's materialize() with
    /// a local implementation. The definition itself holds no executable code.
    pub fn from_definition(
        definition: Value,
        reducer: impl FnMut(&Value, &Action) -> Result<Value> + 'static,
    ) -> Result<Self> {
        ensure!(
            definition["kind"] == "powerhouse.document-model"
                && definition["formatVersion"] == 1
                && definition["compatibility"]["identity"] == "derived-v1"
                && definition["compatibility"]["serialization"] == "canonical-v1",
            "expected a code-first Powerhouse definition"
        );
        let id = definition["model"]["documentType"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("missing document type")?;
        let specs = definition["specifications"]
            .as_array()
            .context("missing specifications")?;
        let [spec] = specs.as_slice() else {
            bail!("expected a single model version");
        };
        let version = spec["version"]
            .as_u64()
            .filter(|v| *v > 0)
            .context("invalid model version")?;
        let initial = &spec["state"]["global"]["initialValue"];
        let local = &spec["state"]["local"]["initialValue"];
        ensure!(
            initial.is_object() && local.is_object(),
            "expected object scope defaults"
        );
        let mut model = Self::new(id, version.try_into()?, initial.clone(), reducer);
        model.initial_local = local.clone();
        model.definition = Some(definition);
        Ok(model)
    }

    /// Mounted hosts expose the same definition used by the TypeScript reactor.
    pub fn definition(&self) -> Option<&Value> {
        self.definition.as_ref()
    }

    pub fn reduce(&mut self, state: &Value, action: &Action) -> Result<Value> {
        ensure!(action.scope == "global", "expected a global action");
        (self.reducer)(state, action)
    }

    /// Load a trusted package export or file in Node. Nothing is loaded from wire metadata.
    pub fn mount(specifier: &str, export: &str) -> Result<Self> {
        let mut worker = Worker::start(specifier, export)?;
        Self::from_bridge(worker.read()?, move |line| {
            worker.input.write_all(line.as_bytes())?;
            worker.input.write_all(b"\n")?;
            worker.input.flush()?;
            worker.read()
        })
    }

    pub(crate) fn from_bridge(
        definition: Value,
        mut call: impl FnMut(&str) -> Result<Value> + 'static,
    ) -> Result<Self> {
        Self::from_definition(definition, move |state, action| {
            let line = json!({"state":state,"action":action}).to_string();
            let reply = call(&line)?;
            if let Some(err) = reply.get("error") {
                bail!("TypeScript reducer: {err}");
            }
            let state = reply.get("state").context("missing worker state")?;
            ensure!(
                reply["hash"] == state_hash(state)?,
                "state hash differs from TypeScript"
            );
            Ok(state.clone())
        })
    }
}

struct Worker {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Worker {
    fn start(specifier: &str, export: &str) -> Result<Self> {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("interop/worker.ts");
        let mut child = Command::new("node")
            .arg(script)
            .args([specifier, export])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("start the TypeScript host with Node 24+")?;
        Ok(Self {
            input: child.stdin.take().expect("piped stdin"),
            output: BufReader::new(child.stdout.take().expect("piped stdout")),
            child,
        })
    }

    fn read(&mut self) -> Result<Value> {
        let mut line = String::new();
        ensure!(
            self.output.read_line(&mut line)? > 0,
            "Node worker exited. Check the module export and run npm ci"
        );
        serde_json::from_str(&line).context("expected a JSON response from the Node worker")
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
