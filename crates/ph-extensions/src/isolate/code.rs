//! What an isolate runs: the program of this crate, and the files of a package.
use super::models::KIND;
use crate::{
    Hosts, NodeOptions, Output, PackageEntry, Result, Tables, Value,
    guest::{IMPORTS, PART},
    json,
};
use anyhow::{Context, bail, ensure};
use ph_packages::{Binding, ModelExport, Runs, VerifiedPackage};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

/// The main module, which has the entrypoint that `isolate-host.mjs` calls.
const SESSION: &str = concat!(
    include_str!("../../isolate-session.mjs"),
    "\n",
    include_str!("../../session.mjs"),
);
/// Files here are modules that everything in the isolate can import by name.
/// `library/graphql.js` is `graphql`, so a package and this program share it.
/// It needs named exports.
const LIBRARY: &str = "library/";
/// The most time of the processor for one request. The platform measures it, so
/// a loop without an end stops although it never waits.
const COMPUTE: Duration = Duration::from_secs(10);
/// What a program needs its own operating system for.
const NODE_ONLY: [&str; 7] = [
    "child_process",
    "cluster",
    "inspector",
    "repl",
    "sqlite",
    "wasi",
    "worker_threads",
];

/// The form of a module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleKind {
    /// A module of ECMAScript.
    Js,
    CommonJs,
    Json,
    Wasm,
}
impl ModuleKind {
    /// The names of the Worker Loader.
    pub fn name(self) -> &'static str {
        match self {
            Self::Js => "js",
            Self::CommonJs => "cjs",
            Self::Json => "json",
            Self::Wasm => "wasm",
        }
    }
    fn of(path: &str) -> Option<Self> {
        match path.rsplit_once('.')?.1 {
            "js" | "mjs" => Some(Self::Js),
            "cjs" => Some(Self::CommonJs),
            "json" => Some(Self::Json),
            "wasm" => Some(Self::Wasm),
            _ => None,
        }
    }
}
pub struct Module<'a> {
    pub name: String,
    pub kind: ModuleKind,
    pub bytes: std::borrow::Cow<'a, [u8]>,
}

/// One export of a package, with all that its isolate needs.
#[derive(Clone)]
pub struct IsolateCode {
    package: Arc<VerifiedPackage>,
    key: String,
    identity: String,
    network: Option<Hosts>,
    environment: String,
    compute: Duration,
    name: String,
    session: String,
    /// For the start of a process.
    kind: String,
    heap_mb: u32,
    limit: usize,
    log: bool,
    /// It runs in the companion.
    companion: bool,
    tables: Option<Tables>,
}
impl IsolateCode {
    /// `refusal` is what a person can do about code that needs Node. Without
    /// one, this server has a companion for it.
    pub(super) fn new(
        entry: &PackageEntry,
        options: &NodeOptions,
        server: Option<&ph_api::Host>,
        refusal: Option<&str>,
    ) -> Result<Self> {
        let kind = entry.kind();
        let refuse = |feature: &str| -> Result<Self> {
            bail!(
                "{kind} {} of {} needs {feature}, which a server without Node does not have",
                entry.export(),
                entry.owner()
            )
        };
        let Some(package) = entry.package().cloned() else {
            return refuse("a folder");
        };
        // A plugin lives as long as its server, and an isolate does not.
        let plugin = kind == "plugin";
        if !plugin && !matches!(kind, "subgraph" | "scalars" | "processor" | "job" | "piece") {
            return refuse(&format!("a process, like each {kind}"));
        }
        if entry.options["database"] == "memory" {
            return refuse("a database in memory (its option \"database\")");
        }
        let path = entry.specifier();
        ensure!(
            ModuleKind::of(path) == Some(ModuleKind::Js),
            "{path} of {} is not a JavaScript module. Bundle the package first",
            entry.owner()
        );
        let needs = needs_node(|path| package.bytes(path).ok(), path);
        let marked = package.manifest().bundles.get(path);
        let needs = match needs {
            None if plugin => Some("a process of Node".into()),
            Some(feature) => Some(format!("node:{feature}")),
            // The bundler can know of more.
            None => marked
                .is_some_and(|b| b.runs == Runs::Node)
                .then(|| "Node".into()),
        };
        if let (Some(feature), Some(advice)) = (&needs, refusal) {
            bail!(
                "{kind} {} of {} needs {feature}, which an isolate does not have. {advice}",
                entry.export(),
                entry.owner()
            );
        }
        let companion = needs.is_some();
        let environment = environment(options)?;
        let mut hash = Sha256::new();
        let mut setup = json!({
            "package": package.digest()?,
            "kind": kind,
            "path": path,
            "export": entry.export(),
            "options": entry.options(),
            "environment": environment,
            "prefix": server.map(|server| &server.prefix),
            "origin": server.and_then(|server| server.trust.public()),
            "host": server.map(crate::host::describe_host).transpose()?,
        });
        if companion {
            setup["companion"] = json!(true);
        }
        let tables = entry.tables.as_ref().ok().filter(|_| !companion).cloned();
        if let Some(tables) = &tables {
            setup["tables"] = json!(tables);
        }
        for part in [&setup.to_string(), IMPORTS, SESSION, PART] {
            hash.update(part.len().to_le_bytes());
            hash.update(part);
        }
        let identity = hex::encode(hash.finalize());
        let network = entry.network.clone();
        Ok(Self {
            key: format!("{} {kind} {path} {}", package.name, entry.export()),
            name: String::new(),
            session: String::new(),
            network,
            compute: options.timeout.min(COMPUTE),
            package,
            identity,
            environment: environment.to_string(),
            kind: kind.into(),
            heap_mb: options.heap_mb,
            limit: options.max_frame_bytes,
            log: matches!(options.output, Output::Log | Output::Print),
            companion,
            tables,
        })
    }
    /// The models of an export, which always need Node here.
    pub(super) fn models(
        package: Arc<VerifiedPackage>,
        export: &ModelExport,
        options: &NodeOptions,
    ) -> Result<Self> {
        let ModelExport { path, export, args } = export;
        let setup = json!({
            "package": package.digest()?, "path": path, "export": export, "args": args
        });
        // A factory can make several models.
        let own = match args.is_empty() {
            true => String::new(),
            false => format!(" {}", hex::encode(Sha256::digest(json!(args).to_string()))),
        };
        Ok(Self {
            key: format!("{} {KIND} {path} {export}{}", package.name, own),
            identity: hex::encode(Sha256::digest(setup.to_string())),
            network: None,
            environment: "{}".into(),
            compute: COMPUTE,
            name: String::new(),
            session: String::new(),
            kind: KIND.into(),
            heap_mb: options.heap_mb,
            limit: options.max_frame_bytes,
            log: matches!(options.output, Output::Log | Output::Print),
            companion: true,
            tables: None,
            package,
        })
    }
    pub(super) fn companion(&self) -> bool {
        self.companion
    }
    /// The same code for a new session. An isolate of an earlier generation
    /// does not get its requests. An export can have one in several places at
    /// once.
    pub(super) fn session(&self, slot: usize, generation: u64) -> Self {
        let mut name = self.identity.clone();
        // The platform keeps an isolate with its network.
        if let Some(hosts) = &self.network {
            name = hex::encode(Sha256::digest(format!("{name} {}", json!(hosts))));
        }
        if slot > 0 {
            name = format!("{name}.{slot}-");
        }
        if generation > 0 {
            name = format!("{name}.{generation}");
        }
        Self {
            name,
            session: uuid::Uuid::new_v4().to_string(),
            ..self.clone()
        }
    }
    /// Names the export, in every version of its package.
    pub(super) fn key(&self) -> &str {
        &self.key
    }
    /// Changes with everything that can change its description.
    pub(super) fn identity(&self) -> &str {
        &self.identity
    }
    /// The name for the platform, which can keep an isolate with this name.
    /// Another server must add its own name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The isolate knows the export only during one session.
    pub fn token(&self) -> &str {
        &self.session
    }
    pub fn package(&self) -> &str {
        &self.package.name
    }
    /// The only hosts that the package may reach. Without it, these are all
    /// public ones. The platform has to refuse every other request.
    pub fn network(&self) -> Option<&Hosts> {
        self.network.as_ref()
    }
    /// The variables of the package as an object of JSON.
    pub fn environment(&self) -> &str {
        &self.environment
    }
    /// The tables of the package. The platform gives the code an entry to them.
    pub fn tables(&self) -> Option<&Tables> {
        self.tables.as_ref()
    }
    /// The most time of the processor for one request.
    pub fn compute(&self) -> Duration {
        self.compute
    }
    /// The digest of the package.
    pub fn digest(&self) -> Result<String> {
        Ok(self.package.digest()?)
    }
    pub fn kind(&self) -> &str {
        &self.kind
    }
    /// The memory of a process, in megabytes.
    pub fn heap_mb(&self) -> u32 {
        self.heap_mb
    }
    /// The most bytes of one message.
    pub fn limit(&self) -> usize {
        self.limit
    }
    /// Whether the server writes the console of the code into its log.
    pub fn log(&self) -> bool {
        self.log
    }
    /// The paths of the files, for a process in the folder of the package.
    pub(super) fn paths(&self) -> Value {
        json!(self.package.paths().collect::<Vec<_>>())
    }
    /// The file of the package with this digest. The manifest has the digest
    /// of the package.
    pub fn file(&self, digest: &str) -> Result<std::borrow::Cow<'_, [u8]>> {
        let manifest = self.package.manifest();
        let mut artifacts = manifest.artifacts.iter();
        if let Some(artifact) = artifacts.find(|artifact| artifact.sha256 == digest) {
            return Ok(self.package.bytes(&artifact.path)?);
        }
        ensure!(self.digest()? == digest, "the package has no such file");
        Ok(manifest.canonical()?.into())
    }
    /// `main.js` is the first one.
    pub fn modules(&self) -> Vec<Module<'_>> {
        let own = |name: &str, text: String| Module {
            name: name.into(),
            kind: ModuleKind::Js,
            bytes: text.into_bytes().into(),
        };
        let part = format!("import {{ {IMPORTS} }} from \"./main.js\";\n{PART}");
        let mut modules = vec![own("main.js", SESSION.into()), own("part.js", part)];
        let models: BTreeSet<&str> = self
            .package
            .bindings()
            .iter()
            .filter_map(|binding| match binding {
                Binding::QuickJs { path, .. } | Binding::Wasm { path, .. } => Some(path.as_str()),
                Binding::Node { .. } | Binding::Native { .. } => None,
            })
            .collect();
        for path in self.package.paths() {
            let Some(kind) = ModuleKind::of(path).filter(|_| !models.contains(path)) else {
                continue;
            };
            // The export that needs a changed file fails at its import.
            let bytes = match self.package.bytes(path) {
                Ok(bytes) => bytes,
                Err(error) => {
                    let package = self.package.name.as_str();
                    tracing::warn!(target: super::LOG_TARGET, package, "{path} is missing in the package: {error}");
                    continue;
                }
            };
            // The platform would refuse the whole package for one such file.
            if matches!(kind, ModuleKind::Json)
                && serde_json::from_slice::<serde::de::IgnoredAny>(&bytes).is_err()
            {
                continue;
            }
            if let Some(library) = path.strip_prefix(LIBRARY)
                && let Some((name, _)) = library.rsplit_once('.')
            {
                let up = "../".repeat(name.matches('/').count());
                let text = format!("export * from \"./{up}package/{path}\";");
                modules.push(own(name, text));
            }
            modules.push(Module {
                name: format!("package/{path}"),
                kind,
                bytes,
            });
        }
        modules
    }
}

fn environment(options: &NodeOptions) -> Result<Value> {
    let variables = options.environment.iter().map(|(name, value)| {
        let text = |value: &std::ffi::OsStr| value.to_str().map(str::to_owned);
        Ok((
            text(name).context("the name of a variable is not Unicode")?,
            text(value).context("the value of a variable is not Unicode")?,
        ))
    });
    Ok(json!(variables.collect::<Result<BTreeMap<_, _>>>()?))
}

/// The first module of Node that the export imports and an isolate cannot have.
/// The platform would load most of them, and they fail at their first use. Code
/// that asks for one with `require` can often do without it.
pub fn needs_node<B: AsRef<[u8]>>(
    read: impl Fn(&str) -> Option<B>,
    entry: &str,
) -> Option<&'static str> {
    let mut open = vec![entry.to_owned()];
    let mut seen = BTreeSet::from([entry.to_owned()]);
    while let Some(path) = open.pop() {
        let Some(bytes) = read(&path) else {
            continue;
        };
        for name in imports(&String::from_utf8_lossy(bytes.as_ref())) {
            if name.starts_with('.') {
                if let Some(next) = beside(&path, name)
                    && seen.insert(next.clone())
                {
                    open.push(next);
                }
                continue;
            }
            let module = name.strip_prefix("node:").unwrap_or(name);
            let module = module.split('/').next().unwrap_or(module);
            if let Some(found) = NODE_ONLY.iter().find(|only| **only == module) {
                return Some(found);
            }
        }
    }
    None
}
/// The path of an import that is relative to a file.
fn beside(path: &str, import: &str) -> Option<String> {
    let mut parts: Vec<&str> = path.split('/').collect();
    parts.pop();
    for part in import.split('/') {
        match part {
            "." | "" => {}
            ".." => drop(parts.pop()?),
            part => parts.push(part),
        }
    }
    Some(parts.join("/"))
}
/// The names in the `import` and `export` statements of code. This also finds
/// some texts that only look like one.
fn imports(text: &str) -> impl Iterator<Item = &str> {
    ["from", "import"].into_iter().flat_map(move |word| {
        text.match_indices(word).filter_map(move |(at, _)| {
            if text[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '$') {
                return None;
            }
            let rest = text[at + word.len()..].trim_start();
            let quote = rest.chars().next().filter(|c| matches!(c, '"' | '\''))?;
            rest[1..]
                .split(quote)
                .next()
                .filter(|name| name.len() < 256)
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_imports_of_bundled_code_are_found() {
        let code = r#"import{a}from"node:fs";import"./b.js";const c=require('cluster');
            await import("../d.js");transform"no";export * from './e.js'"#;
        let mut found: Vec<_> = imports(code).collect();
        found.sort_unstable();
        assert_eq!(found, ["./b.js", "./e.js", "node:fs"]);
        assert_eq!(beside("a/b/c.js", "../d.js").as_deref(), Some("a/d.js"));
        assert_eq!(beside("c.js", "../d.js"), None);
    }
}
