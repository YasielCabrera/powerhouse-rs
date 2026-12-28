//! Stage only approved web entry points. Server bundles and dependency
//! trees never enter the public directory. Verify executed definitions before
//! writing the inventory and before publishing a single byte of the ZIP.
use anyhow::{Context, Result, bail, ensure};
use ph_packages::{Binding, ModelPin, sha256, verify};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

pub struct Approval {
    pub path: PathBuf,
    expected: Vec<BTreeSet<ModelPin>>,
    requires: BTreeSet<ModelPin>,
    receipts: Vec<Value>,
}

pub fn prepare(manifests: &[PathBuf], wasm: &[PathBuf], dir: &Path) -> Result<Approval> {
    let mut expected = Vec::new();
    let mut requires = BTreeSet::new();
    let mut receipts = Vec::new();
    let mut names = BTreeSet::new();
    let mut native = Vec::new();
    for (i, file) in wasm.iter().enumerate() {
        ensure!(
            fs::metadata(file)?.len() <= 32 * 1024 * 1024,
            "Wasm model too large"
        );
        let data = fs::read(file)?;
        let models = ph_model_wasm::load_all(&data)?;
        expected.push(
            models
                .iter()
                .map(ModelPin::new)
                .collect::<ph_model::Result<_>>()?,
        );
        let target = dir.join(format!("project-{i}.wasm"));
        fs::write(&target, &data)?;
        native.push(target);
        receipts.push(json!({"kind":"wasm","sha256":sha256(&data)}));
    }
    let mut packages = Vec::new();
    for (n, path) in manifests.iter().enumerate() {
        let pkg = verify(path)?;
        ensure!(
            names.insert(pkg.name.clone()),
            "duplicate browser package {}",
            pkg.name
        );
        let mut browser = BTreeMap::new();
        let mut editors = Vec::new();
        let mut processors = Vec::new();
        let mut tools = Vec::new();
        let mut styles = Vec::new();
        let mut models = Vec::new();
        let mut version = None;
        for (i, ext) in pkg
            .extensions
            .iter()
            .enumerate()
            .filter(|(_, e)| e.kind == "app")
        {
            let role = ext.options["role"].as_str();
            let target = dir.join(format!(
                "app-{n}-{i}.{}",
                if role == Some("style") { "css" } else { "mjs" }
            ));
            let relative = ext
                .path
                .strip_prefix(pkg.directory())?
                .to_str()
                .context("invalid browser path")?
                .replace('\\', "/");
            fs::write(&target, pkg.bytes(&relative)?)?;
            if let Some(v) = ext.options["version"].as_str() {
                ensure!(
                    version.is_none_or(|prior| prior == v),
                    "conflicting browser versions"
                );
                version = Some(v);
            }
            match role {
                Some("model") => {
                    let idx = ext.options["index"]
                        .as_u64()
                        .context("missing model binding")?;
                    ensure!(
                        browser.insert(usize::try_from(idx)?, target).is_none(),
                        "duplicate browser binding"
                    );
                }
                Some("editor") => editors.push(
                    json!({"path":target,"export":ext.export,"types":ext.options["documentTypes"],"editorId":ext.options["editorId"],"editorList":ext.options["editorList"]}),
                ),
                Some("style") => styles.push(target),
                Some("processor")=>{
                    let options=&ext.options;
                    let name=options["name"].as_str().map(str::to_owned)
                      .unwrap_or_else(||format!("{}/{}",pkg.name,ext.export));
                    // Include the actual executable, export and configuration
                    // in the default cursor revision, independent of UI edits.
                    let revision=options["revision"].as_str().map(str::to_owned)
                      .unwrap_or(sha256(&serde_json::to_vec(&json!([sha256(&fs::read(&target)?),ext.export,options]))?));
                    ensure!(!name.trim().is_empty() && name.len()<=255 && !revision.trim().is_empty(),"invalid web processor identity");
                    processors.push(json!({"path":target,"export":ext.export,"name":name,"revision":revision,
                     "driveTypes":options["driveTypes"],"allowDispatch":options["allowDispatch"]==true,
                     "relational":options["relational"]!=false,"config":options["config"]}));
                }
                Some("aiTools") => tools.push(json!({"path":target,"export":ext.export})),
                _ => bail!("unrecognized browser role for {}", pkg.name),
            }
        }
        for (i, entry) in pkg.bindings().iter().enumerate() {
            match entry {
                Binding::Wasm {
                    path,
                    definition: None,
                    ..
                } => {
                    let data = pkg.bytes(path)?;
                    let target = dir.join(format!("guest-{n}-{i}.wasm"));
                    ph_model_wasm::load_all(&data)?;
                    fs::write(&target, data)?;
                    models.push(json!({"wasm":true,"path":target}));
                }
                Binding::Node { export, args, .. } => {
                    let file=browser.remove(&i).with_context(||format!("import {} with ph-rs package import --connect to include its browser models",pkg.name))?;
                    models.push(json!({"path":file,"export":export,"args":args}));
                }
                _ => bail!(
                    "{} needs a browser model entry or self-describing Wasm package",
                    pkg.name
                ),
            }
            expected.push(entry.provides().iter().cloned().collect());
        }
        ensure!(browser.is_empty(), "unmatched model entry in {}", pkg.name);
        ensure!(
            !models.is_empty()
                || !editors.is_empty()
                || !tools.is_empty()
                || !processors.is_empty(),
            "package {} has no web entries",
            pkg.name
        );
        requires.extend(pkg.requires().iter().cloned());
        receipts.push(json!({"kind":"package","name":pkg.name,"sha256":pkg.digest()?}));
        packages.push(json!({"name":pkg.name,"version":version,"models":models,"editors":editors,"styles":styles,"tools":tools,"processors":processors}));
    }
    let path = dir.join("approved.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({"native":native,"packages":packages}))?,
    )?;
    Ok(Approval {
        path,
        expected,
        requires,
        receipts,
    })
}

impl Approval {
    pub fn check(self, public: &Path, replay: ph_sdk::ReplayOptions) -> Result<()> {
        let observed: Vec<Vec<Value>> =
            serde_json::from_slice(&fs::read(self.path.with_file_name("observed.json"))?)?;
        // The last group contains the project source and platform models.
        ensure!(
            observed.len() == self.expected.len() + 1,
            "incomplete browser model inventory"
        );
        let mut pins = BTreeSet::new();
        let mut specifications = Vec::new();
        let mut keys = BTreeSet::new();
        for (idx, group) in observed.iter().enumerate() {
            let mut set = BTreeSet::new();
            for item in group {
                let pin = ModelPin::from_definition(
                    &item["definition"],
                    u32::try_from(
                        item["version"]
                            .as_u64()
                            .context("missing browser model version")?,
                    )?,
                )?;
                ensure!(
                    keys.insert((pin.id.clone(), pin.version)),
                    "duplicate browser model {} v{}",
                    pin.id,
                    pin.version
                );
                specifications.push(ph_model::ModelVersion::from_definition(
                    &item["definition"],
                    pin.version,
                )?);
                set.insert(pin);
            }
            if let Some(expected) = self.expected.get(idx) {
                ensure!(
                    expected == &set,
                    "browser model definitions differ from approval {idx}: expected {expected:?}, got {set:?}"
                );
            }
            pins.extend(set);
        }
        for required in self.requires {
            ensure!(
                pins.contains(&required),
                "missing browser dependency {} v{}",
                required.id,
                required.version
            );
        }
        specifications.sort_by(|a, b| (&a.id, a.version).cmp(&(&b.id, b.version)));
        let release = ph_connect::Catalog {
            format_version: 2,
            replay_fingerprint: Some(replay.fingerprint()),
            models: pins.into_iter().collect(),
            specifications,
            packages: self.receipts,
        };
        fs::write(
            public.join(ph_connect::CATALOG),
            serde_json::to_vec_pretty(&release)?,
        )?;
        Ok(())
    }
}
