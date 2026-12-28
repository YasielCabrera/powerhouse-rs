//! Build reviewed TypeScript sources into a relocatable, host-API-1 package.
//! Compilation is staged next to the destination, with the same npm lookup
//! ancestry. Standalone builds use the local npm cache with scripts disabled.
use anyhow::{Context, Result, ensure};
use ph_model_js::{Bundled, NodeOptions};
use ph_packages::{
    Artifact, Binding, Bundle, ExtensionEntry, MissingPart, ModelPin, PackageManifest, Runs,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command};

/// One module of several files. It uses the constant `request`.
const IMPORT: &str = concat!(
    // It has constants, so it must run before the rest.
    include_str!("../../ph-extensions/bundle.mjs"),
    "\n",
    include_str!("../js/import.mjs"),
    "\n",
    include_str!("../js/web.mjs"),
    "\n",
    include_str!("../js/discovery.mjs"),
    "\n",
    include_str!("../js/offline.mjs"),
    "\n",
    include_str!("../js/portable.mjs"),
    "\n",
    include_str!("../../ph-extensions/federation.mjs")
);

pub const OTHER_MODELS: &str = "the models have other definitions in their bundle than in the source. A definition must not depend on the engine, the time or random numbers";

#[derive(clap::Args, Default)]
pub struct Options {
    /// Installed npm name, directory, or source file. Only run trusted modules.
    source: String,
    /// A new directory inside a project with the runtime dependencies installed.
    output: PathBuf,
    #[arg(long)]
    name: Option<String>,
    /// JSON declaring models, extension entrypoints and typed host options.
    #[arg(long)]
    recipe: Option<PathBuf>,
    /// Include conventional package subgraphs, processorFactory, editors and listed pieces.
    /// Explicit selections take precedence for each role.
    #[arg(long)]
    discover: bool,
    /// Named model export. Otherwise discover the structured families.
    #[arg(long,conflicts_with_all=["no_models","recipe"])]
    select: Option<String>,
    /// Import only extensions.
    #[arg(long, conflicts_with = "recipe")]
    no_models: bool,
    #[arg(long)]
    subgraph: Vec<String>,
    #[arg(long)]
    processor: Vec<String>,
    /// Switchboard lifecycle plugin export, such as default.
    #[arg(long, value_name = "EXPORT")]
    plugin: Vec<String>,
    #[arg(long)]
    job: Vec<String>,
    #[arg(long)]
    function: Vec<String>,
    /// Workflow piece export, optionally followed by =package-name.
    #[arg(long)]
    piece: Vec<String>,
    /// React editor export and a comma-separated model list, e.g. Board=team/board.
    #[arg(long)]
    editor: Vec<String>,
    /// Also build browser entries for the model and desktop editor selections.
    #[arg(long)]
    connect: bool,
    /// Bundle a named web editor, an array of editors or an editor component.
    #[arg(long, value_name = "EXPORT[=MODEL,...]")]
    web_editor: Vec<String>,
    /// Include browser assistant tool descriptors from a trusted TypeScript export.
    #[arg(long, value_name = "EXPORT")]
    web_tools: Vec<String>,
    /// Include a browser processor factory. Dispatch is disabled by default.
    #[arg(long, value_name = "EXPORT")]
    web_processor: Vec<String>,
    /// Use a different checkout for the desktop editor bundler.
    #[arg(long)]
    sdk: Option<PathBuf>,
    /// Include a locked npm installation from the local cache, without network or scripts.
    #[arg(long)]
    standalone: bool,
    /// Runtime dependency project with package.json and package-lock.json.
    #[arg(long, requires = "standalone")]
    node_project: Option<PathBuf>,
    /// Also include this locked npm package for dynamic imports. Repeat as needed.
    #[arg(long, requires = "standalone", value_name = "PACKAGE")]
    with_dependency: Vec<String>,
    /// Leave out what only a browser or a desktop app uses.
    #[arg(skip)]
    server: bool,
    /// Prefer the source files to a build of them.
    #[arg(skip)]
    development: bool,
    /// The cache of a runtime dependency project that npm made only for this
    /// build. The build can take the modules of that project.
    #[arg(skip)]
    npm_cache: Option<PathBuf>,
    /// Leave out a part that cannot load, and name it.
    #[arg(skip)]
    partial: bool,
    /// The runtime dependency project has peers in versions that do not match.
    #[arg(skip)]
    peer_conflicts: bool,
    /// The files need no folder node_modules, and the models run in QuickJS.
    #[arg(skip)]
    portable: bool,
}
/// A package from a registry, with its dependencies in an npm project.
pub struct Published {
    pub package: PathBuf,
    pub output: PathBuf,
    pub name: String,
    pub project: PathBuf,
    pub cache: PathBuf,
    pub peer_conflicts: bool,
    pub recipe: Option<PathBuf>,
    pub sdk: Option<PathBuf>,
    /// Exports that the package does not list itself, with their kind.
    pub exports: Vec<(String, String)>,
    /// For a server without folders.
    pub portable: bool,
}
#[derive(Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
struct Recipe {
    name: Option<String>,
    models: Option<Vec<ModelSource>>,
    extensions: Vec<Extra>,
}
#[derive(Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
struct ModelSource {
    entry: Option<String>,
    export: String,
    args: Vec<Value>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Extra {
    kind: String,
    entry: Option<String>,
    export: String,
    #[serde(default)]
    options: Value,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output {
    name: String,
    version: Option<String>,
    models: Vec<Built>,
    extensions: Vec<ExtensionEntry>,
    external: Vec<String>,
    missing: Vec<MissingPart>,
    portable: Option<Portable>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Portable {
    files: BTreeSet<String>,
    /// The modules of Node that the code of a part can import.
    uses: BTreeMap<String, Vec<String>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Built {
    path: String,
    source: PathBuf,
    export: String,
    args: Vec<Value>,
}

impl Options {
    /// Everything that a server can load from a published package.
    pub fn published(from: Published) -> Self {
        let exports = |kind: &str| {
            let chosen = from.exports.iter().filter(|(k, _)| k == kind);
            chosen.map(|(_, export)| export.clone()).collect()
        };
        Self {
            source: from.package.to_string_lossy().into_owned(),
            output: from.output,
            name: Some(from.name),
            piece: exports("piece"),
            plugin: exports("plugin"),
            sdk: from.sdk,
            // For a server without folders, a recipe names all parts, so that
            // it can leave out one that needs Node.
            discover: !(from.portable && from.recipe.is_some()),
            standalone: !from.portable,
            portable: from.portable,
            node_project: Some(from.project),
            server: true,
            npm_cache: Some(from.cache),
            partial: true,
            peer_conflicts: from.peer_conflicts,
            recipe: from.recipe,
            ..Default::default()
        }
    }
    /// Everything that a server can load from a project that somebody edits.
    /// Its modules stay where they are.
    pub fn development(source: &Path, output: PathBuf, sdk: Option<PathBuf>) -> Self {
        Self {
            source: source.to_string_lossy().into_owned(),
            output,
            sdk,
            discover: true,
            server: true,
            development: true,
            ..Default::default()
        }
    }
    /// The parts of a trusted package that a server without folders can load.
    /// `output` must be beside the modules that the package imports.
    pub fn portable(
        source: String,
        output: PathBuf,
        name: Option<String>,
        recipe: Option<PathBuf>,
        sdk: Option<PathBuf>,
    ) -> Self {
        Self {
            // A recipe names all parts, and one file has only models.
            discover: recipe.is_none() && !Path::new(&source).is_file(),
            source,
            output,
            name,
            recipe,
            sdk,
            server: true,
            portable: true,
            ..Default::default()
        }
    }
    fn recipe(&self) -> Result<Recipe> {
        let mut recipe = if let Some(file) = &self.recipe {
            serde_json::from_slice::<Recipe>(&fs::read(file)?)?
        } else {
            Recipe::default()
        };
        if self.no_models {
            recipe.models = Some(vec![]);
        }
        if let Some(select) = &self.select {
            recipe.models = Some(vec![ModelSource {
                export: select.clone(),
                ..Default::default()
            }]);
        }
        for (kind, entries) in [
            ("subgraph", &self.subgraph),
            ("processor", &self.processor),
            ("plugin", &self.plugin),
            ("job", &self.job),
            ("function", &self.function),
            ("piece", &self.piece),
            ("editor", &self.editor),
            ("web-editor", &self.web_editor),
            ("web-tools", &self.web_tools),
            ("web-processor", &self.web_processor),
        ] {
            for item in entries {
                let (name, options) = if kind == "piece"
                    && let Some((export, id)) = item.split_once('=')
                {
                    (export, json!({"name":id}))
                } else if matches!(kind, "editor" | "web-editor")
                    && let Some((export, kinds)) = item.split_once('=')
                {
                    (
                        export,
                        json!({"documentTypes":kinds.split(',').collect::<Vec<_>>()}),
                    )
                } else {
                    (item.as_str(), json!({}))
                };
                recipe.extensions.push(Extra {
                    kind: kind.into(),
                    entry: None,
                    export: name.into(),
                    options,
                });
            }
        }
        if self.portable {
            let browser = |kind: &str| kind == "editor" || kind.starts_with("web-");
            recipe.extensions.retain(|extra| !browser(&extra.kind));
        }
        Ok(recipe)
    }
    async fn compile(&self, dir: &Path) -> Result<Output> {
        let root = crate::sdk::root(self.sdk.as_deref())?;
        let recipe = self.recipe()?;
        let request = json!({"source":self.source,"dir":dir,"sdk":root,"name":self.name,"recipe":recipe,"discover":self.discover,
                "connect":self.connect || recipe.extensions.iter().any(|e|e.kind.starts_with("web-")),
                "standalone":self.standalone,"project":self.node_project,"dependencies":self.with_dependency,"server":self.server,"development":self.development,"portable":self.portable,
                "takeModules":self.npm_cache.is_some(),
                "partial":self.partial,"peerConflicts":self.peer_conflicts});
        let npm_cache = match &self.npm_cache {
            None if self.standalone => crate::npm::cache(dir).await,
            chosen => chosen.clone(),
        };
        let mut child = Command::new("node")
            .env_clear()
            .envs(
                [
                    "PATH",
                    "SystemRoot",
                    "HOME",
                    "USERPROFILE",
                    "LOCALAPPDATA",
                    "APPDATA",
                    "TEMP",
                    "TMP",
                    "TMPDIR",
                    "npm_config_cache",
                    "NPM_CONFIG_CACHE",
                ]
                .iter()
                .filter_map(|key| std::env::var_os(key).map(|value| (*key, value))),
            )
            .envs(crate::npm::PLAIN_WRITES)
            .envs(npm_cache.iter().map(|path| ("npm_config_cache", path)))
            .args(self.development.then_some("--enable-source-maps"))
            .args(["--experimental-import-meta-resolve", "--input-type=module"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take().context("missing node input pipe")?;
        // A Windows command line cannot hold this script. Node resolves imports
        // in a module from stdin as in one from --eval. The first line has the
        // request, so the lines of the script keep their numbers.
        let request = serde_json::to_string(&request.to_string())?;
        let script = format!("const request = JSON.parse({request}); {IMPORT}");
        let status = tokio::time::timeout(Duration::from_secs(720), async {
            stdin.write_all(script.as_bytes()).await?;
            drop(stdin);
            child.wait().await
        })
        .await
        .context("TypeScript bundler exceeded its deadline")??;
        ensure!(status.success(), "package bundling failed ({status})");
        Ok(serde_json::from_slice(&fs::read(
            dir.join("entrypoints.json"),
        )?)?)
    }
    /// Bundle models into one file: for QuickJS, or for Node if they need it.
    /// They must be the ones that Node found.
    /// The result is also the name of the file.
    fn embed(&self, item: Built, dir: &Path, provides: Vec<ModelPin>) -> Result<(String, Binding)> {
        let folder = item.source.parent().context("no folder")?;
        let module = item.source.to_str().context("the path is not Unicode")?;
        let sdk = crate::sdk::root(self.sdk.as_deref())?;
        let path = item.path.replace("server-", "models-");
        let bundled = ph_model_js::bundle_or_node(folder, &sdk, module, &item.export)?;
        let (path, binding, code, models) = match bundled {
            Bundled::QuickJs(code) => {
                ensure!(
                    item.args.is_empty(),
                    "a model from a function with arguments cannot run in QuickJS. Export the finished model"
                );
                let models = ph_model_js::load_bundle(&code)?;
                let path = path.replace(".mjs", ".js");
                let binding = Binding::QuickJs {
                    path: path.clone(),
                    provides: provides.clone(),
                };
                (path, binding, code, models)
            }
            Bundled::Node { code, reason } => {
                eprintln!("warning: {reason}. The package gets a file for Node");
                fs::write(dir.join(&path), &code)?;
                let host = NodeOptions {
                    project_root: dir.into(),
                    approved_sources: Some(vec![dir.join(&path)]),
                    ..Default::default()
                };
                let models = host.load_with(&format!("./{path}"), &item.export, &item.args)?;
                let binding = Binding::Node {
                    path: path.clone(),
                    export: item.export,
                    args: item.args,
                    provides: provides.clone(),
                };
                (path, binding, code, models)
            }
        };
        let found = models.iter().map(ModelPin::new);
        let found = found.collect::<ph_model::Result<Vec<_>>>()?;
        ensure!(found == provides, OTHER_MODELS);
        fs::write(dir.join(&path), code)?;
        Ok((path, binding))
    }
    pub async fn build(&self) -> Result<Value> {
        ensure!(!self.output.try_exists()?, "output already exists");
        let parent = self
            .output
            .parent()
            .filter(|v| !v.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let stage = tempfile::Builder::new()
            .prefix(".ph-build-")
            .tempdir_in(parent)?;
        let dir = dunce::canonicalize(stage.path())?;
        let built = self.compile(&dir).await?;
        let modules = built.models.iter().map(|item| item.path.clone());
        let mut files: BTreeSet<_> = match &built.portable {
            Some(portable) => portable.files.clone(),
            None => modules.clone().collect(),
        };
        files.extend(built.extensions.iter().map(|item| item.path.clone()));
        let mut manifest = PackageManifest::new(built.name);
        for file in &files {
            ensure!(
                built.portable.is_some()
                    || Path::new(file).components().count() == 1
                        && (file.ends_with(".mjs")
                            || file.ends_with(".js")
                            || file.ends_with(".css")),
                "unexpected bundle path"
            );
            manifest.artifacts.push(Artifact::capture(&dir, file)?);
        }
        let sources = modules.chain(files.iter().cloned());
        let mut approved_sources: Vec<_> = sources.map(|file| dir.join(file)).collect();
        if self.standalone {
            for name in ["package.json", "package-lock.json"] {
                manifest.artifacts.push(Artifact::capture(&dir, name)?);
                files.insert(name.to_owned());
                approved_sources.push(dir.join(name));
            }
            manifest.format_version = 2;
            manifest.node_tree = Some(ph_packages::NodeTree::capture(&dir)?);
            approved_sources.push(dir.join("node_modules"));
        }
        let host = NodeOptions {
            project_root: dir.clone(),
            approved_sources: Some(approved_sources),
            ..Default::default()
        };
        for item in built.models {
            let models = host.load_with(&format!("./{}", item.path), &item.export, &item.args)?;
            ensure!(
                !models.is_empty(),
                "expected an executable code-first model"
            );
            let provides = models
                .iter()
                .map(ModelPin::new)
                .collect::<ph_model::Result<Vec<_>>>()?;
            if self.portable {
                let (path, binding) = self.embed(item, &dir, provides)?;
                manifest.artifacts.push(Artifact::capture(&dir, &path)?);
                files.insert(path);
                manifest.models.push(binding);
                continue;
            }
            manifest.models.push(Binding::Node {
                path: item.path,
                export: item.export,
                args: item.args,
                provides,
            });
        }
        for item in &built.extensions {
            if matches!(item.kind.as_str(), "editor" | "app") {
                continue;
            }
            let exports = host.inspect(&format!("./{}", item.path))?;
            // Every export of the entry can be a scalar.
            if item.kind == "scalars" {
                continue;
            }
            let root = item.export.split('.').next().context("missing export")?;
            ensure!(
                exports.iter().any(|e| e.name == root),
                "missing {} export {}",
                item.kind,
                item.export
            );
        }
        for (path, node) in built
            .portable
            .into_iter()
            .flat_map(|portable| portable.uses)
        {
            let read = |path: &str| fs::read(dir.join(path)).ok();
            let runs = match ph_extensions::isolate::needs_node(read, &path) {
                Some(_) => Runs::Node,
                None => Runs::Isolate,
            };
            manifest.bundles.insert(path, Bundle { runs, node });
        }
        manifest.extensions = built.extensions;
        manifest.missing = built.missing;
        let mut bytes = serde_json::to_vec_pretty(&manifest)?;
        bytes.push(b'\n');
        let file = "powerhouse.json";
        fs::write(dir.join(file), &bytes)?;
        let approved = ph_packages::verify(&dir.join(file))?;
        let mut registry = ph_model::Registry::new();
        ph_packages::PackageLoader::default().install_verified(&mut registry, &approved)?;
        let digest = approved.digest()?;
        let path = self.output.join(file);
        fs::create_dir(&self.output)?;
        for name in files {
            // Copy the bytes whose digest was checked, never a newly resolved path.
            let place = self.output.join(&name);
            fs::create_dir_all(place.parent().context("no folder")?)?;
            super::backup::write(&place, &approved.bytes(&name)?)?;
        }
        if self.standalone {
            let (from, to) = (&dir, &self.output);
            ph_packages::archive::rename_folder(
                &from.join("node_modules"),
                &to.join("node_modules"),
            )?;
        }
        super::backup::write(&path, &bytes)?;
        ensure!(
            ph_packages::verify(&path)?.digest()? == digest,
            "package changed during import"
        );
        Ok(
            json!({"manifest":path,"name":manifest.name,"version":built.version,"digest":digest,
             "models":approved.models().collect::<Vec<_>>(),"extensions":manifest.extensions,"external":built.external,
             "nodeTree":manifest.node_tree,"missing":manifest.missing}),
        )
    }
}
