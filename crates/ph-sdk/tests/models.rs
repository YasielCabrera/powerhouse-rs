//! Restart a host whose installed models no longer fit its stored documents.
use crate::idle;
use anyhow::{Context, Result};
use ph_model::{Model, json};
use ph_sdk::{
    Action, Admission, Client, Creation, GLOBAL, JobStatus, ModelPolicy, Reactor, Registry,
    check_models, model_set,
};

/// Open the same store with other models, as a restart does.
fn restart(client: &Client, models: Vec<Model>) -> Result<Client> {
    let mut registry = Registry::new();
    registry.register_all(models)?;
    let builder = Reactor::builder(registry).store(client.reactor().store().clone());
    Ok(builder.build()?.into())
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal": text}))
}
fn refused(result: Result<impl Sized>) {
    let error = result.err().expect("the write must fail");
    assert!(
        format!("{error:#}").contains("ModelUnavailable: lab/sprint v1"),
        "{error:#}"
    );
}

#[tokio::test]
async fn documents_of_a_removed_model_are_read_only_until_it_returns() -> Result<()> {
    let policy = ModelPolicy::default();
    let client: Client = Reactor::memory(ph_examples::registry()?)?.into();
    check_models(client.reactor(), &policy).await?;
    let sprint = client
        .create_named(ph_examples::SPRINT, "Plan")
        .await?
        .key();
    let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
    client.apply(&sprint, goal("first")).await?;
    idle::idle(client.reactor()).await;
    let waiting = client
        .reactor()
        .accept(&sprint, vec![goal("second")], Admission::Local)
        .await?;

    let reduced = restart(&client, vec![ph_examples::drive()?])?;
    // An operator, or a live removal, can still ask for the refusal.
    let strict = ModelPolicy {
        strict: true,
        ..Default::default()
    };
    refused(check_models(reduced.reactor(), &strict).await);
    let live = ModelPolicy {
        previous: model_set(&ph_examples::registry()?),
        ..Default::default()
    };
    refused(check_models(reduced.reactor(), &live).await);

    let report = check_models(reduced.reactor(), &policy).await?;
    assert_eq!(report.held, 1);
    let listed = reduced.reactor().read_only_models();
    assert_eq!(listed, report.read_only);
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (listed[0].to_string().as_str(), listed[0].documents),
        ("lab/sprint v1", 1)
    );
    reduced.reactor().recover().await?;
    reduced.reactor().rebuild_all().await?;
    let stored = reduced.read().require(&sprint).await?;
    assert_eq!(stored.state[GLOBAL]["goal"], "first");
    refused(reduced.apply(&sprint, goal("lost?")).await);
    refused(reduced.rename(&sprint, "Other").await);
    reduced.rename(&drive, "Renamed").await?;
    assert_eq!(reduced.read().require(&drive).await?.header.name, "Renamed");

    // A second restart without the model keeps the accepted write.
    let again = restart(&client, vec![ph_examples::drive()?])?;
    assert_eq!(check_models(again.reactor(), &policy).await?.held, 1);
    again.reactor().recover().await?;

    let complete = restart(&client, vec![ph_examples::drive()?, ph_examples::sprint()?])?;
    let report = check_models(complete.reactor(), &policy).await?;
    assert_eq!(report.held, 0);
    assert!(complete.reactor().read_only_models().is_empty());
    complete.reactor().recover().await?;
    let done = complete.reactor().handle(&waiting.id).await?;
    done.readable().await?.ensure_applied()?;
    let stored = complete.read().require(&sprint).await?;
    assert_eq!(stored.state[GLOBAL]["goal"], "second");
    complete.apply(&sprint, goal("third")).await?;
    Ok(())
}

#[tokio::test]
async fn a_start_leaves_the_waiting_writes_of_many_documents() -> Result<()> {
    let policy = ModelPolicy {
        limit: Some(64),
        ..Default::default()
    };
    let client: Client = Reactor::memory(ph_examples::registry()?)?.into();
    check_models(client.reactor(), &policy).await?;
    let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let mut waiting = vec![];
    for _ in 0..40 {
        let reactor = client.reactor();
        let made = Creation::default().prepare(&ph_examples::sprint()?, reactor.identity())?;
        let accepted = reactor.accept(&made.key, made.actions, Admission::Local);
        waiting.push(accepted.await?.id);
    }

    let reduced = restart(&client, vec![ph_examples::drive()?])?;
    assert_eq!(check_models(reduced.reactor(), &policy).await?.held, 0);
    // The first write comes after the search.
    reduced.rename(&drive, "Renamed").await?;
    assert_eq!(reduced.reactor().held_writes(), 40);

    // Many held writes do not delay a start either.
    let complete = restart(&client, vec![ph_examples::drive()?, ph_examples::sprint()?])?;
    assert_eq!(check_models(complete.reactor(), &policy).await?.held, 0);
    complete.reactor().recover_at_start().await?;
    while !complete.reactor().recover_rest(64, &|| false).await? {}
    for id in &waiting {
        let job = complete.reactor().job(id).await?.context("no job")?;
        assert_eq!(job.status, JobStatus::ReadReady);
    }
    Ok(())
}

#[tokio::test]
async fn an_edited_version_starts_and_names_what_can_change() -> Result<()> {
    let edited = |edit: fn(&mut ph_model::Value)| -> Result<Model> {
        let base = ph_examples::sprint()?;
        let mut definition = base.definition().clone();
        edit(&mut definition);
        Ok(Model::new(definition, 1, move |state, action, context| {
            base.reduce(state, action, context)
        })?)
    };
    let strict = ModelPolicy {
        strict: true,
        ..Default::default()
    };
    let client: Client = Reactor::memory(ph_examples::registry()?)?.into();
    check_models(client.reactor(), &strict).await?;
    let sprint = client
        .create_named(ph_examples::SPRINT, "Plan")
        .await?
        .key();
    client.apply(&sprint, goal("first")).await?;

    let harmless = edited(|d| {
        d["model"]["description"] = json!("Another text");
        let operation = &mut d["specifications"][0]["modules"][0]["operations"][1];
        let fields = operation["input"]["fields"].as_array_mut().unwrap();
        let mut note = fields[0].clone();
        note["key"] = json!("note");
        note["name"] = json!("note");
        note["type"]["required"] = json!(false);
        fields.push(note);
    })?;
    let next = restart(&client, vec![harmless])?;
    let report = check_models(next.reactor(), &strict).await?;
    assert_eq!(report.changed.len(), 1);
    assert!(report.changed[0].effects.is_empty());
    next.reactor().recover().await?;
    next.apply(
        &sprint,
        Action::new("SET_GOAL", json!({"goal": "next", "note": "new field"})),
    )
    .await?;

    let retype = || {
        edited(|d| {
            let operation = &mut d["specifications"][0]["modules"][0]["operations"][1];
            operation["input"]["fields"][0]["type"]["name"] = json!("Int");
        })
    };
    let next = restart(&client, vec![retype()?])?;
    let error = check_models(next.reactor(), &strict).await.unwrap_err();
    assert!(
        error.to_string().contains("ModelDefinitionMismatch"),
        "{error}"
    );
    let report = check_models(next.reactor(), &ModelPolicy::default()).await?;
    let effects = &report.changed[0].effects;
    assert!(
        effects.contains(&"SET_GOAL.goal has another type".into()),
        "{effects:?}"
    );
    assert!(
        effects.contains(&"SET_GOAL.note was removed".into()),
        "{effects:?}"
    );
    next.reactor().recover().await?;
    let stored = next.read().require(&sprint).await?;
    assert_eq!(stored.state[GLOBAL]["goal"], "next");
    Ok(())
}

fn plan(name: &str, key: &ph_sdk::DocumentKey, text: &str, after: &[&str]) -> ph_reactor::Plan {
    ph_reactor::Plan {
        key: name.into(),
        document_id_or_slug: key.document_id.clone(),
        scope: GLOBAL.into(),
        branch: None,
        actions: vec![goal(text)],
        depends_on: after.iter().map(|name| name.to_string()).collect(),
    }
}
async fn goal_of(client: &Client, key: &ph_sdk::DocumentKey) -> Result<ph_model::Value> {
    Ok(client.read().require(key).await?.state[GLOBAL]["goal"].clone())
}

#[tokio::test]
async fn held_writes_run_in_their_accepted_order_and_before_newer_ones() -> Result<()> {
    let policy = ModelPolicy::default();
    let client: Client = Reactor::memory(ph_examples::registry()?)?.into();
    let sprint = client
        .create_named(ph_examples::SPRINT, "Plan")
        .await?
        .key();
    // The batch lists the last job first, so job ids do not give its order.
    let mut plans = vec![
        plan("first", &sprint, "first", &[]),
        plan("middle", &sprint, "middle", &["first"]),
        plan("last", &sprint, "last", &["middle"]),
    ];
    plans.reverse();
    idle::idle(client.reactor()).await;
    let reactor = client.reactor();
    reactor.accept_batch(plans, Admission::Local).await?;

    for _ in 0..2 {
        let reduced = restart(&client, vec![ph_examples::drive()?])?;
        assert_eq!(check_models(reduced.reactor(), &policy).await?.held, 3);
        reduced.reactor().recover().await?;
    }
    // Installing the model without a restart must not let a write overtake.
    let live = restart(&client, vec![ph_examples::drive()?])?;
    check_models(live.reactor(), &policy).await?;
    let previous = live.reactor().registry();
    live.reactor()
        .model_update(&previous, false)
        .await?
        .publish(std::sync::Arc::new(ph_examples::registry()?));
    let error = live.apply(&sprint, goal("newer")).await.unwrap_err();
    assert!(format!("{error:#}").contains("restart"), "{error:#}");
    assert_eq!(live.reactor().held_writes(), 3);

    // A write that a crash left in the queue still runs after them.
    client
        .reactor()
        .accept(&sprint, vec![goal("newest")], Admission::Local)
        .await?;
    let complete = restart(&client, vec![ph_examples::sprint()?, ph_examples::drive()?])?;
    assert_eq!(check_models(complete.reactor(), &policy).await?.held, 0);
    complete.reactor().recover().await?;
    assert_eq!(goal_of(&complete, &sprint).await?, "newest");
    let history = complete
        .reactor()
        .local()
        .operations(&sprint, &Default::default())
        .await?;
    let applied: Vec<_> = history
        .iter()
        .filter(|op| op.operation.action.kind == "SET_GOAL")
        .map(|op| op.operation.action.input["goal"].as_str().unwrap())
        .collect();
    assert_eq!(applied, ["first", "middle", "last", "newest"]);
    complete.apply(&sprint, goal("writable")).await?;
    Ok(())
}

#[tokio::test]
async fn an_accepted_upgrade_waits_for_its_version() -> Result<()> {
    use ph_sdk::{Creation, ModelBuilder, ModelType};
    #[derive(Default, serde::Serialize, serde::Deserialize, ModelType)]
    struct Note {
        title: String,
    }
    let model = |version| {
        ModelBuilder::new("lab/held-note", "HeldNote", version, Note::default())
            .global::<Note>("editing", "retitle", |state, input, _| {
                state.title = input.title;
                Ok(())
            })
            .build()
    };
    let family = || -> Result<Vec<Model>> {
        let second = model(2)?.with_upgrade(1, |document, _| Ok(document.clone()));
        Ok(vec![model(1)?, second])
    };
    let mut registry = Registry::new();
    registry.register_all(family()?)?;
    let client: Client = Reactor::memory(registry)?.into();
    let note = client
        .create_at("lab/held-note", Some(1), Creation::default())
        .await?
        .document()
        .await?;
    let key = note.key();
    let upgrade = Action::scoped(
        ph_sdk::DOCUMENT,
        "UPGRADE_DOCUMENT",
        json!({
            "documentId": key.document_id, "model": "lab/held-note",
            "fromVersion": 1, "toVersion": 2, "revision": note.revisions
        }),
    );
    idle::idle(client.reactor()).await;
    let job = client
        .reactor()
        .accept(&key, vec![upgrade], Admission::Local)
        .await?;

    let policy = ModelPolicy::default();
    let old = restart(&client, vec![model(1)?])?;
    assert_eq!(check_models(old.reactor(), &policy).await?.held, 1);
    old.reactor().recover().await?;
    assert_eq!(old.read().require(&key).await?.version(), 1);
    let new = restart(&client, family()?)?;
    assert_eq!(check_models(new.reactor(), &policy).await?.held, 0);
    new.reactor().recover().await?;
    let done = new.reactor().handle(&job.id).await?;
    done.readable().await?.ensure_applied()?;
    assert_eq!(new.read().require(&key).await?.version(), 2);
    Ok(())
}

#[tokio::test]
async fn erasure_ignores_held_writes_and_frees_the_model() -> Result<()> {
    let policy = ModelPolicy::default();
    let strict = ModelPolicy {
        strict: true,
        ..Default::default()
    };
    let client: Client = Reactor::memory(ph_examples::registry()?)?.into();
    let sprint = client
        .create_named(ph_examples::SPRINT, "Plan")
        .await?
        .key();
    check_models(client.reactor(), &policy).await?;
    client.delete(&sprint, ph_sdk::Propagation::Orphan).await?;
    // The deletion is stored, and this write can no longer apply.
    idle::idle(client.reactor()).await;
    client
        .reactor()
        .accept(&sprint, vec![goal("late")], Admission::Local)
        .await?;
    let reduced = restart(&client, vec![ph_examples::drive()?])?;
    assert_eq!(check_models(reduced.reactor(), &policy).await?.held, 1);
    reduced.reactor().recover().await?;
    reduced.reactor().purge(&sprint.document_id).await?;
    assert_eq!(reduced.reactor().held_writes(), 0);
    let report = check_models(reduced.reactor(), &strict).await?;
    assert!(report.missing.is_empty(), "{:?}", report.missing);

    // The same for a document whose write depends on a held one.
    let sprint = client
        .create_named(ph_examples::SPRINT, "Next")
        .await?
        .key();
    let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
    client.delete(&drive, ph_sdk::Propagation::Orphan).await?;
    let mut dependent = plan("after", &drive, "", &["held"]);
    dependent.actions = vec![Action::new("SET_NAME", json!({"name": "Late"}))];
    let plans = vec![plan("held", &sprint, "kept", &[]), dependent];
    idle::idle(client.reactor()).await;
    client
        .reactor()
        .accept_batch(plans, Admission::Local)
        .await?;
    let reduced = restart(&client, vec![ph_examples::drive()?])?;
    assert_eq!(check_models(reduced.reactor(), &policy).await?.held, 2);
    reduced.reactor().purge(&drive.document_id).await?;
    assert_eq!(reduced.reactor().held_writes(), 1);
    let complete = restart(&client, vec![ph_examples::sprint()?, ph_examples::drive()?])?;
    check_models(complete.reactor(), &policy).await?;
    complete.reactor().recover().await?;
    assert_eq!(goal_of(&complete, &sprint).await?, "kept");
    Ok(())
}
