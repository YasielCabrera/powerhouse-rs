//! `ph-rs model check`: what must hold before a project publishes its models.
//! It builds and loads the package as a release does, in a temporary folder.
use crate::{
    guest::{Guest, summary},
    outline,
};
use anyhow::{Context, Result, ensure};
use ph_model::{Model, Registry, cases};
use ph_packages::npm::Distribution;
use ph_sdk::Creation;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// The result of one model version.
struct Entry {
    model: Model,
    cases: Vec<Value>,
    problems: Vec<String>,
}
impl Entry {
    fn label(&self) -> String {
        format!("{}@{}", self.model.id(), self.model.version())
    }
}

fn status(good: bool) -> &'static str {
    if good { "ok" } else { "failed" }
}

/// Fails with all problems after it printed the report.
pub async fn run(folder: &Path) -> Result<()> {
    let guest = match Guest::compile(folder) {
        Ok(guest) => guest,
        Err(error) => {
            // One model that does not load stops all of them.
            let problems = [format!("{error:#}")];
            crate::print(
                &json!({"status":status(false),"models":[],"package":null,"problems":problems}),
            )?;
            return Err(error);
        }
    };
    let models = guest.registry.iter().cloned();
    let mut entries: Vec<_> = models
        .map(|model| Entry {
            model,
            cases: vec![],
            problems: vec![],
        })
        .collect();
    let mut problems = Vec::new();
    // Problems of a file or of the package, and not of one model.
    let mut others = Vec::new();
    let mut suites = Vec::new();
    for (path, bytes) in guest.cases()? {
        let file = path.strip_prefix(&guest.root).unwrap_or(&path);
        let file = file.to_string_lossy().replace('\\', "/");
        let used = used(&bytes);
        let result = cases::verify(&guest.registry, &bytes);
        let row = match &result {
            Ok(report) => {
                json!({"file":file,"name":report["name"],"steps":report["steps"],"status":"ok"})
            }
            Err(error) => json!({"file":file,"status":"failed","error":error.to_string()}),
        };
        let mut found = false;
        for entry in &mut entries {
            if used.contains(&(entry.model.id().to_owned(), entry.model.version())) {
                entry.cases.push(row.clone());
                found = true;
            }
        }
        match result {
            Ok(_) => suites.push(bytes),
            Err(error) if found => problems.push(format!("{file}: {error}")),
            Err(error) => others.push(format!("{file}: {error}")),
        }
    }
    others.extend(left_out(&guest)?);
    let mut scalars = BTreeMap::new();
    for entry in &mut entries {
        definition(&guest.registry, entry, &mut scalars);
    }
    let digest = match package(&guest, &suites, &mut entries).await {
        Ok(digest) => Some(digest),
        Err(error) => {
            others.push(format!("the package: {error:#}"));
            None
        }
    };

    let mut rows = Vec::new();
    for (entry, mut row) in entries.iter().zip(items(summary(&guest.registry))) {
        let failed = entry.cases.iter().any(|case| case["status"] == "failed");
        row["status"] = status(!failed && entry.problems.is_empty()).into();
        row["cases"] = entry.cases.clone().into();
        row["problems"] = entry.problems.clone().into();
        rows.push(row);
        let own = entry.problems.iter();
        problems.extend(own.map(|problem| format!("{}: {problem}", entry.label())));
    }
    problems.extend(others.iter().cloned());
    crate::print(&json!({
        "status": status(problems.is_empty()),
        "models": rows,
        "package": {"name":guest.name,"version":guest.version,"digest":digest},
        "problems": others,
    }))?;
    let count = problems.len();
    let lines = problems.iter().map(|problem| format!("\n  {problem}"));
    ensure!(
        count == 0,
        "found {count} problem{}:{}",
        if count == 1 { "" } else { "s" },
        lines.collect::<String>()
    );
    Ok(())
}

fn items(list: Value) -> Vec<Value> {
    match list {
        Value::Array(items) => items,
        _ => vec![],
    }
}
fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

/// The models in the source that the package does not have, for example because
/// the index of the modules does not name them.
fn left_out(guest: &Guest) -> Result<Vec<String>> {
    let project = guest.root.clone();
    let outline = outline::Options { project }.run()?;
    let models = outline["documentModels"].as_array().into_iter().flatten();
    let missing = models.filter(|model| {
        let id = model["type"].as_str();
        id.is_some_and(|id| guest.registry.latest(id).is_none())
    });
    let problem = |model: &Value| {
        let (path, id) = (text(&model["path"]), text(&model["type"]));
        format!(
            "{path}: the package does not have the model {id}. `ph-rs generate index` adds each file in src/models"
        )
    };
    Ok(missing.map(problem).collect())
}

/// The models of a case file that may be wrong.
fn used(suite: &[u8]) -> Vec<(String, u32)> {
    let suite: Value = serde_json::from_slice(suite).unwrap_or_default();
    let mut id = String::new();
    let mut used = Vec::new();
    for step in suite["steps"].as_array().into_iter().flatten() {
        let step = &step["send"];
        if step["op"] == "open" {
            id = text(&step["documentType"]).to_owned();
        }
        if step["op"] == "open" || step["op"] == "upgrade" {
            let version = step["version"].as_u64().and_then(|v| v.try_into().ok());
            used.extend(version.map(|version| (id.clone(), version)));
        }
    }
    used
}

/// What the declaration alone tells. The guest already checked each model by
/// itself when it loaded.
fn definition(
    registry: &Registry,
    entry: &mut Entry,
    scalars: &mut BTreeMap<String, (Value, String)>,
) {
    let model = entry.model.clone();
    let mut problems = Vec::new();
    // A TypeScript host declares each scalar of a package once.
    let list = model.specification()["scalars"].as_array();
    for scalar in list.into_iter().flatten() {
        let (name, definition) = (text(&scalar["name"]), &scalar["definition"]);
        if definition.is_null() {
            continue;
        }
        let own = (definition.clone(), entry.label());
        let (known, first) = scalars.entry(name.to_owned()).or_insert(own);
        if known != definition {
            problems.push(format!(
                "the scalar {name} differs from the scalar {name} of {first}"
            ));
        }
    }
    if let Err(error) = ph_api::ModelGraph::new(&model) {
        problems.push(format!("no server can make its GraphQL schema: {error:#}"));
    }
    if let Some(from) = model.upgrade_from()
        && let Some(old) = registry.get(model.id(), from)
    {
        let state = json!({"global":old.initial("global"),"local":old.initial("local"),
            "document":{"version":from}});
        if let Err(error) = registry.migrate(model.id(), from, model.version(), &state) {
            problems.push(format!("the upgrade of a new document fails: {error}"));
        }
    }
    entry.problems.extend(problems);
}

/// Build and verify the package, and use each model in a server of its own.
/// The server has no address, and its store is in memory.
async fn package(guest: &Guest, suites: &[Vec<u8>], entries: &mut [Entry]) -> Result<String> {
    let work = tempfile::tempdir()?;
    let folder = work.path().join("package");
    let (name, version) = (&guest.name, &guest.version);
    let package = Distribution::build(name, version, &guest.wasm, suites, &guest.details)?;
    let digest = package.write(&folder)?.digest()?;
    let mut config = ph_switchboard::Config::default();
    config.node.memory = true;
    config.node.data_dir = work.path().join("server");
    config.node.packages = vec![folder.join("powerhouse.json")];
    let app = ph_switchboard::Builder::new(config).prepare().await;
    let app = app.context("a server does not start with it")?;
    for entry in entries {
        if let Err(error) = document(&app, &entry.model).await {
            let problem = format!("a server cannot create a document: {error:#}");
            entry.problems.push(problem);
        }
    }
    app.close().await?;
    Ok(digest)
}

async fn document(app: &ph_switchboard::App, model: &Model) -> Result<()> {
    let reactor = app.runtime.reactor();
    let options = Creation {
        name: "Check".into(),
        ..Default::default()
    };
    let write = reactor.create_at(model.id(), Some(model.version()), options);
    let document = write.await?.document().await?;
    for scope in ["global", "local"] {
        ensure!(
            document.state[scope] == *model.initial(scope),
            "its {scope} state differs from the initial one"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_model::{DomainError, Empty, ModelBuilder, ModelType, Representation, Scalar};
    use serde::{Deserialize, Serialize};

    #[derive(Default, Serialize, Deserialize, ModelType)]
    struct Item {
        #[ph(scalar = "Title")]
        title: String,
    }
    fn title(about: &str) -> Scalar {
        Scalar::new("Title", Representation::String, |_| true).description(about)
    }
    fn item(id: &str, about: &str) -> ModelBuilder<Item> {
        ModelBuilder::new(id, "Item", 1, Item::default()).scalar(title(about))
    }
    fn problems(models: Vec<Model>) -> Vec<Vec<String>> {
        let mut registry = Registry::new();
        registry.register_all(models.clone()).unwrap();
        let mut scalars = BTreeMap::new();
        let check = |model| {
            let mut entry = Entry {
                model,
                cases: vec![],
                problems: vec![],
            };
            definition(&registry, &mut entry, &mut scalars);
            entry.problems
        };
        models.into_iter().map(check).collect()
    }

    #[test]
    fn one_name_is_one_scalar_in_a_package() {
        let model = |id, about| item(id, about).build().unwrap();
        let same = problems(vec![model("team/a", "x"), model("team/b", "x")]);
        assert_eq!(same, [[], []] as [[String; 0]; 2]);
        let other = problems(vec![model("team/a", "x"), model("team/b", "y")]);
        assert!(other[0].is_empty());
        assert_eq!(
            other[1],
            ["the scalar Title differs from the scalar Title of team/a@1"]
        );
    }

    #[test]
    fn a_new_document_must_survive_the_upgrade() {
        let refuse = |_: Item, _: Empty, _: &Value, _: &Value| {
            Err(DomainError::new("EMPTY_TITLE", "a title is missing"))
        };
        let first = item("team/a", "x").build().unwrap();
        let second = ModelBuilder::new("team/a", "Item", 2, Item::default());
        let second = second.scalar(title("x")).upgrade_from(1, refuse);
        let models = ph_model::family([first, second.build().unwrap()]).unwrap();
        let found = problems(models);
        assert!(found[0].is_empty());
        let start = "the upgrade of a new document fails: ";
        assert!(found[1][0].starts_with(start), "{found:?}");
    }

    #[test]
    fn a_wrong_case_belongs_to_the_models_that_it_names() {
        let suite = json!({"steps":[
            {"send":{"op":"open","documentType":"team/a","version":1}},
            {"send":{"op":"apply","action":"RENAME","input":{}}},
            {"send":{"op":"upgrade","version":2}}
        ]});
        let models = used(suite.to_string().as_bytes());
        assert_eq!(models, [("team/a".into(), 1), ("team/a".into(), 2)]);
        assert!(used(b"no JSON").is_empty());
    }
}
