//! Export a freestanding npm library plus the native deployment manifest.
//! The generated ES modules use a single synchronous WebAssembly.Module,
//! avoiding filesystem imports and a required browser-specific Wasm loader.
mod types;
use crate::{Artifact, Binding, ModelPin, PackageManifest, sha256};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use ph_model::{Registry, Value, cases, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    fs,
    path::Path,
};

/// The entire release is built from the same verified guest bytes. Only the
/// declared, deterministic files are emitted. No npm registry is contacted.
pub struct Distribution {
    files: BTreeMap<String, Vec<u8>>,
}

/// What a registry shows about a package. Without a value, the package takes
/// the one that its first model declares.
#[derive(Debug, Default, Clone)]
pub struct Details {
    pub description: Option<String>,
    pub publisher: Option<String>,
    pub publisher_url: Option<String>,
    /// The Git repository with the source.
    pub repository: Option<String>,
}
impl Details {
    fn complete(&self, model: &Value) -> Self {
        let text = |own: &Option<String>, declared: &Value| {
            let declared = || declared.as_str().map(str::to_owned);
            let text = own.clone().or_else(declared);
            text.filter(|text| !text.trim().is_empty())
        };
        let author = &model["author"];
        Self {
            repository: self.repository.clone(),
            description: text(&self.description, &model["description"]),
            publisher: text(&self.publisher, &author["name"]),
            // The address of the author does not belong to another publisher.
            publisher_url: match &self.publisher {
                Some(_) => text(&self.publisher_url, &Value::Null),
                None => text(&self.publisher_url, &author["website"]),
            },
        }
    }
}
fn valid_name(name: &str) -> bool {
    let component = |s: &str| {
        s.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
            && s.bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"-_.".contains(&c))
    };
    name.len() <= 214
        && !matches!(name, "node_modules" | "favicon.ico")
        && name.strip_prefix('@').map_or_else(
            || component(name),
            |s| {
                s.split_once('/')
                    .is_some_and(|(scope, n)| component(scope) && component(n))
            },
        )
}
fn formatted(value: &impl serde::Serialize) -> Result<Vec<u8>> {
    let mut out = serde_json::to_vec_pretty(value)?;
    out.push(b'\n');
    Ok(out)
}
impl Distribution {
    pub fn build(
        name: &str,
        version: &str,
        wasm: &[u8],
        suites: &[Vec<u8>],
        details: &Details,
    ) -> Result<Self> {
        ensure!(
            valid_name(name),
            "expected a lowercase npm name such as @studio/boards"
        );
        let version = semver::Version::parse(version).context("invalid package version")?;
        let models = ph_model_wasm::load_all(wasm)?;
        ensure!(!models.is_empty(), "no code-first models in this guest");
        let mut registry = Registry::new();
        registry.register_all(models.iter().cloned())?;
        let mut files = BTreeMap::<String, Vec<u8>>::new();
        let mut public_cases = Vec::new();
        for (i, suite) in suites.iter().enumerate() {
            let report = cases::verify(&registry, suite)?;
            let path = format!("cases/model-{}.json", i + 1);
            ensure!(
                !public_cases
                    .iter()
                    .any(|c: &Value| c["name"] == report["name"]),
                "duplicate case suite"
            );
            public_cases.push(json!({"path":path,"name":report["name"],"sha256":sha256(suite)}));
            files.insert(path, suite.clone());
        }
        // A host of TypeScript that takes a package from a registry copies the
        // files below `node/` and what they import, without package.json. So
        // those must be `.mjs`, or Node can read them as CommonJS.
        let mut named = String::from(
            "import { loadRustModels } from './model.mjs';\nimport { encoded } from './guest.mjs';\nconst bytes = Uint8Array.from(atob(encoded), c => c.charCodeAt(0));\nexport const { documentModels, upgradeManifests } = loadRustModels(bytes);\n",
        );
        let mut declarations = String::from(types::HEADER);
        let mut symbols = BTreeSet::new();
        let mut tuple = Vec::new();
        let mut families = BTreeSet::new();
        let mut catalog = Vec::new();
        let mut pins = Vec::new();
        for model in &models {
            let symbol = types::symbol(model)?;
            ensure!(symbols.insert(symbol.clone()), "duplicate export {symbol}");
            types::declarations(&mut declarations, model, &symbol)?;
            let id = model.id();
            let v = model.version();
            writeln!(
                named,
                "export const {symbol} = documentModels.find(m => m.definition.model.documentType === {} && m.version === {v});",
                json!(id)
            )?;
            writeln!(
                named,
                "if (!{symbol}) throw new Error('Missing model {symbol}');"
            )?;
            if families.insert(id) {
                catalog.push(json!({"id":id,"name":model.definition()["model"]["name"]}));
            }
            pins.push(ModelPin::new(model)?);
            tuple.push(format!("typeof import('./document-models.js').{symbol}"));
        }
        let details = details.complete(&models[0].definition()["model"]);
        let mut metadata = json!({"name":name,"version":version.to_string()});
        if let Some(text) = &details.description {
            metadata["description"] = json!(text);
        }
        let publisher = [
            ("name", &details.publisher),
            ("url", &details.publisher_url),
        ];
        for (key, value) in publisher {
            if let Some(value) = value {
                metadata["publisher"][key] = json!(value);
            }
        }
        metadata["documentModels"] = json!(catalog);
        for key in ["editors", "apps", "subgraphs", "processors"] {
            metadata[key] = json!([]);
        }
        // Keep the root tuple in the order exported by materializeHostModels,
        // which groups families in encounter order and sorts their versions.
        let mut ordered = Vec::new();
        for family in &catalog {
            let mut entries: Vec<_> = models
                .iter()
                .enumerate()
                .filter(|(_, m)| family["id"] == m.id())
                .collect();
            entries.sort_by_key(|(_, m)| m.version());
            for (i, m) in entries {
                if let Some(previous) = ordered.last().and_then(|&j: &usize| models.get(j))
                    && previous.id() == m.id()
                {
                    ensure!(
                        previous.version().checked_add(1) == Some(m.version())
                            && m.upgrade_from() == Some(previous.version()),
                        "missing upgrade into {} v{}",
                        m.id(),
                        m.version()
                    );
                }
                ordered.push(i);
            }
        }
        let tuple = ordered
            .iter()
            .map(|i| tuple[*i].as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let index = format!(
            r#"export {{ documentModels, upgradeManifests }} from "./document-models.mjs";
export const editors = [];
export const manifest = {metadata};
"#
        );
        // A heterogeneous registry accepts the common DocumentModelLib
        // view. A consumer selecting a version keeps its exact state type.
        let index_types = format!(
            r#"import type {{ DocumentModelLib, Manifest, UpgradeManifest }} from "document-model";
export declare const manifest: Manifest;
export declare const documentModels: readonly [{tuple}] & DocumentModelLib["documentModels"];
export declare const upgradeManifests: UpgradeManifest<readonly number[]>[];
export declare const editors: [];
"#
        );
        let mut symbols: Vec<_> = symbols.iter().map(String::as_str).collect();
        symbols.push("upgradeManifests");
        let symbols = symbols.join(", ");
        let export = |from: &str| format!("export {{ {symbols} }} from \"{from}\";\n");
        files.insert("document-models.mjs".into(), named.into_bytes());
        // The paths that the hosts of TypeScript fetch from a registry.
        for (path, text) in [
            ("document-models.js", export("./document-models.mjs")),
            (
                "browser/index.js",
                "export * from \"../index.js\";\n".to_owned(),
            ),
            (
                "browser/document-models/index.js",
                export("../../document-models.mjs"),
            ),
            (
                "node/document-models/index.mjs",
                export("../../document-models.mjs"),
            ),
        ] {
            files.insert(path.into(), text.into_bytes());
        }
        files.insert("document-models.d.ts".into(), declarations.into_bytes());
        files.insert("index.js".into(), index.into_bytes());
        files.insert("index.d.ts".into(), index_types.into_bytes());
        files.insert(
            "guest.mjs".into(),
            format!("export const encoded = '{}';\n", STANDARD.encode(wasm)).into_bytes(),
        );
        files.insert(
            "model.mjs".into(),
            include_bytes!("../../ph-model-wasm/js/model.mjs").to_vec(),
        );
        files.insert(
            "materialize.mjs".into(),
            include_bytes!("../../ph-model-wasm/js/materialize.mjs").to_vec(),
        );
        files.insert("powerhouse.manifest.json".into(), formatted(&metadata)?);
        files.insert("model.wasm".into(), wasm.to_vec());
        let root = json!({"types":"./index.d.ts","import":"./index.js","default":"./index.js"});
        let mut pkg = json!({
            "name":name,"version":version.to_string(),"type":"module","main":"./index.js","types":"./index.d.ts",
            "exports":{
                ".":root,"./reactor":root,
                "./document-models":{"types":"./document-models.d.ts","import":"./document-models.js","default":"./document-models.js"},
                "./powerhouse.manifest.json":"./powerhouse.manifest.json","./package.json":"./package.json",
                "./model.wasm":"./model.wasm","./powerhouse.json":"./powerhouse.json"
            },
            "files":files.keys().map(String::as_str).chain(["powerhouse.json"]).collect::<Vec<_>>(),
            "peerDependencies":{"document-model":"6.3.0-dev.30","zod":"^4.0.0"},
            "powerhouse":{"abi":1,"sha256":sha256(wasm),"cases":public_cases}
        });
        if let Some(text) = &details.description {
            pkg["description"] = json!(text);
        }
        if let Some(url) = &details.repository {
            pkg["repository"] = json!({"type":"git","url":url});
        }
        files.insert("package.json".into(), formatted(&pkg)?);
        let mut manifest = PackageManifest::new(name);
        manifest.artifacts = files
            .iter()
            .map(|(path, data)| Artifact {
                path: path.to_owned(),
                sha256: sha256(data),
            })
            .collect();
        manifest.models.push(Binding::Wasm {
            path: "model.wasm".into(),
            definition: None,
            provides: pins,
        });
        files.insert("powerhouse.json".into(), formatted(&manifest)?);
        Ok(Self { files })
    }

    /// Create a fresh directory. Validation and case checks run before any
    /// host-visible output is created. No file in an existing project is edited.
    pub fn write(&self, dir: &Path) -> Result<crate::VerifiedPackage> {
        if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        fs::create_dir(dir).context("expected a new package directory")?;
        for (name, bytes) in &self.files {
            let path = dir.join(name);
            fs::create_dir_all(path.parent().context("invalid destination")?)?;
            use std::io::Write as _;
            fs::File::create_new(&path)?.write_all(bytes)?;
        }
        Ok(crate::verify(&dir.join("powerhouse.json"))?)
    }
}

#[test]
fn rejects_unsafe_or_ambiguous_package_names() {
    for name in [
        "",
        ".",
        "..",
        "@scope/",
        "@foo/bar/baz",
        "./app",
        "MyApp",
        "app\n",
        "app:1",
        "a\\b",
        "../user",
        "node_modules",
    ] {
        assert!(!valid_name(name), "{name}");
    }
    assert!(valid_name("@my-group/example.js"));
    assert!(valid_name("sample_kit"));
}
