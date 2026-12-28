//! The models of a package that needs Node, in processes of the companion.
use crate::{
    companion::{Away, Never},
    support,
};
use anyhow::{Context, Result, ensure};
use ph_extensions::{
    NodeOptions, Output, Value,
    isolate::{CompanionModels, IsolateCode, IsolateEvents, IsolatePort, Isolates},
    json,
};
use ph_model::{Model, ModelError, Transition, run::Run};
use ph_model_js::{Bundled, bundle_or_node};
use ph_packages::{
    Artifact, ExtensionEntry, ModelExport, NotYet, PackageManifest, RemoteModels, VerifiedPackage,
};
use ph_store::{MemoryStore, Store};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

fn package(files: BTreeMap<String, String>) -> Result<Arc<VerifiedPackage>> {
    let mut manifest = PackageManifest::new("@team/fragile");
    let artifacts = files.iter().map(|(path, text)| Artifact {
        path: path.clone(),
        sha256: ph_packages::sha256(text.as_bytes()),
    });
    manifest.artifacts = artifacts.collect();
    // The tests ask for the models themselves, and a package needs something.
    manifest.extensions.push(ExtensionEntry {
        kind: "processor".into(),
        path: "entry.js".into(),
        export: "Fragile".into(),
        options: json!({}),
    });
    let package = ph_packages::verify_files(&serde_json::to_vec(&manifest)?, |path| {
        Ok(files[path].clone().into_bytes())
    })?;
    Ok(Arc::new(package))
}
async fn open(
    models: &CompanionModels,
    package: &Arc<VerifiedPackage>,
    options: NodeOptions,
) -> Result<Model> {
    let export = ModelExport {
        path: "entry.js".into(),
        export: "Fragile".into(),
        args: vec![],
    };
    let mut models = models.models(package, export, options).await?;
    models.pop().context("a model")
}
async fn reduce(model: &Model, texts: &[(&str, &str)]) -> ph_model::Result<Transition> {
    Run::complete(|| {
        let mut state = model.initial("global").clone();
        let mut last = None;
        for (kind, text) in texts {
            let input = match *kind {
                "LOOP" => json!({}),
                _ => json!({ "text": text }),
            };
            let action = json!({"type": kind, "scope": "global", "input": input});
            let next = model.reduce(&state, &action, &json!({}))?;
            state = next.state.clone();
            last = Some(next);
        }
        last.ok_or_else(|| ModelError::Host("no action".into()))
    })
    .await
}
fn fixture() -> Result<(Arc<dyn Isolates>, Arc<VerifiedPackage>)> {
    let root = support::root();
    let module = "./crates/ph-extensions/tests/fragile.ts";
    let Bundled::Node { code, .. } = bundle_or_node(&root, &root, module, "")? else {
        anyhow::bail!("the fixture needs Node");
    };
    let files = [("entry.js".to_owned(), code)].into();
    Ok((support::companion(), package(files)?))
}

/// Counts the processes.
struct Counted(Arc<dyn Isolates>, AtomicUsize);
impl Isolates for Counted {
    fn open(&self, code: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        self.1.fetch_add(1, Relaxed);
        self.0.open(code, events)
    }
}
fn counted(isolates: Arc<dyn Isolates>) -> Arc<Counted> {
    Arc::new(Counted(isolates, AtomicUsize::new(0)))
}

#[tokio::test]
async fn an_action_that_ends_the_process_is_the_fault_of_the_package() -> Result<()> {
    let (companion, package) = fixture()?;
    let companion = counted(companion);
    let store = Arc::new(MemoryStore::default());
    let models = CompanionModels::new(companion.clone(), store, Output::Reasons);
    models.begin();
    let model = open(&models, &package, NodeOptions::default()).await?;
    let done = reduce(&model, &[("SET_TEXT", "one"), ("SET_TEXT", "two")]).await?;
    ensure!(done.state["text"] == "two");
    ensure!(companion.1.load(Relaxed) == 1);

    let folder = tempfile::tempdir()?;
    let file = folder.path().join("tries");
    let path = file.to_str().context("a path")?;
    // The answer before the end counts, so the action has a new process then.
    let error = reduce(&model, &[("SET_TEXT", "one"), ("EXIT", path)]).await;
    let error = error.err().context("the process ends")?;
    ensure!(
        matches!(&error, ModelError::Stopped(text) if text.contains("exit code 7")),
        "{error}"
    );
    ensure!(std::fs::read_to_string(&file)? == "xx");
    ensure!(companion.1.load(Relaxed) == 2);

    let done = reduce(&model, &[("SET_TEXT", "three")]).await?;
    ensure!(done.state["text"] == "three");
    Ok(())
}

#[tokio::test]
async fn a_reducer_without_an_end_has_a_limit() -> Result<()> {
    let (companion, package) = fixture()?;
    let store = Arc::new(MemoryStore::default());
    let models = CompanionModels::new(companion, store, Output::Reasons);
    models.begin();
    let options = NodeOptions {
        timeout: Duration::from_secs(3),
        ..Default::default()
    };
    let model = open(&models, &package, options).await?;
    let error = reduce(&model, &[("LOOP", "")]).await.err();
    let error = error.context("it never ends")?;
    ensure!(
        matches!(&error, ModelError::TimedOut(text) if text.contains("callSeconds")),
        "{error}"
    );
    let done = reduce(&model, &[("SET_TEXT", "after")]).await?;
    ensure!(done.state["text"] == "after");
    Ok(())
}

#[tokio::test]
async fn documents_of_one_model_do_not_wait_for_each_other() -> Result<()> {
    let (companion, package) = fixture()?;
    let companion = counted(companion);
    let store = Arc::new(MemoryStore::default());
    let models = CompanionModels::new(companion.clone(), store, Output::Reasons);
    models.begin();
    let options = NodeOptions {
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let model = open(&models, &package, options).await?;
    let slow = async {
        let error = reduce(&model, &[("LOOP", "")]).await.err();
        (error, companion.1.load(Relaxed))
    };
    let quick = async {
        let done = reduce(&model, &[("SET_TEXT", "beside")]).await;
        // The other one still has its process.
        companion.1.fetch_add(10, Relaxed);
        done
    };
    let ((error, count), done) = tokio::join!(slow, quick);
    ensure!(matches!(error, Some(ModelError::TimedOut(_))), "{error:?}");
    ensure!(done?.state["text"] == "beside");
    ensure!(count == 12, "{count}");
    Ok(())
}

#[tokio::test]
async fn a_package_that_starts_too_slowly_stops_no_other_one() -> Result<()> {
    let (companion, good) = fixture()?;
    let store = Arc::new(MemoryStore::default());
    let models = CompanionModels::new(companion, store, Output::Reasons);
    models.begin();
    let model = open(&models, &good, NodeOptions::default()).await?;
    let slow = "setInterval(() => {}, 1000); await new Promise(() => {});";
    let slow = package([("entry.js".to_owned(), slow.to_owned())].into())?;
    let options = NodeOptions {
        startup_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let error = open(&models, &slow, options).await.err();
    ensure!(error.context("it never starts")?.is::<NotYet>());
    let done = reduce(&model, &[("SET_TEXT", "beside")]).await?;
    ensure!(done.state["text"] == "beside");
    // Also in a new process.
    let other = open(&models, &good, NodeOptions::default()).await?;
    let done = reduce(&other, &[("SET_TEXT", "new")]).await?;
    ensure!(done.state["text"] == "new");
    Ok(())
}

/// A start must not wake a container.
#[tokio::test]
async fn a_start_knows_the_models_of_before() -> Result<()> {
    let (companion, package) = fixture()?;
    let store = Arc::new(MemoryStore::default());
    let first = CompanionModels::new(Arc::new(Never), store.clone(), Output::Reasons);
    let error = open(&first, &package, NodeOptions::default()).await.err();
    ensure!(error.context("nobody knows them")?.is::<NotYet>());
    ensure!(
        store
            .scan("extensions.descriptions", "", None, 1)
            .await?
            .is_empty()
    );

    let models = CompanionModels::new(companion, store.clone(), Output::Reasons);
    models.begin();
    let model = open(&models, &package, NodeOptions::default()).await?;
    let next = CompanionModels::new(Arc::new(Never), store, Output::Reasons);
    let same = open(&next, &package, NodeOptions::default()).await?;
    ensure!(same.definition() == model.definition());
    ensure!(same.initial("global") == model.initial("global"));
    Ok(())
}

/// The first one that finds nobody there speaks for all.
#[tokio::test]
async fn many_calls_do_not_wake_a_companion_that_is_away() -> Result<()> {
    let (companion, package) = fixture()?;
    let store = Arc::new(MemoryStore::default());
    let models = CompanionModels::new(companion, store.clone(), Output::Reasons);
    models.begin();
    open(&models, &package, NodeOptions::default()).await?;

    let away = counted(Arc::new(Away));
    let models = CompanionModels::new(away.clone(), store.clone(), Output::Reasons);
    models.begin();
    let model = open(&models, &package, NodeOptions::default()).await?;
    let other = open(&models, &package, NodeOptions::default()).await?;
    let mut pauses = vec![];
    for model in [&model, &other, &model] {
        match reduce(model, &[("SET_TEXT", "one")]).await {
            Err(ModelError::Away { pause, .. }) => pauses.push(pause),
            other => anyhow::bail!("{other:?}"),
        }
    }
    ensure!(away.1.load(Relaxed) == 1, "{pauses:?}");
    ensure!(pauses[0] == Duration::from_secs(1) && pauses[2] <= pauses[0]);
    tokio::time::sleep(pauses[2]).await;
    let again = reduce(&other, &[("SET_TEXT", "one")]).await;
    ensure!(matches!(again, Err(ModelError::Away { pause, .. }) if pause.as_secs() == 2));
    ensure!(away.1.load(Relaxed) == 2);

    // It is no failure of a package that this server does not know.
    let mut files: BTreeMap<_, _> = package
        .paths()
        .map(|path| {
            let text = package.bytes(path)?.into_owned();
            Ok::<_, anyhow::Error>((path.to_owned(), String::from_utf8(text)?))
        })
        .collect::<Result<_>>()?;
    files.insert("new.txt".into(), "new".into());
    let new = self::package(files)?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let error = open(&models, &new, NodeOptions::default()).await.err();
    ensure!(error.context("nobody answers")?.is::<NotYet>());
    let known = store.scan("extensions.descriptions", "", None, 9).await?;
    let failed = |entry: &Value| entry["known"]["failed"]["failures"].clone();
    ensure!(
        known.iter().any(|entry| failed(&entry.value) == json!(0)),
        "{known:?}"
    );
    Ok(())
}
