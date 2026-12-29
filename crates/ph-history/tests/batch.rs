//! A replay with a model that reduces several operations in one call has the
//! same results as one call for each. The generated histories compare both too.
use crate::upgrades::{ALICE, BOB, Lab, denied, entries};
use anyhow::{Result, ensure};
use ph_history::{Evidence, History, Projection, Replay};
use ph_model::{Change, Edit, Model, ModelError, Registry, Transition};
use ph_wire::{Action, DocumentKey, GLOBAL};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

/// The same models, which answer at most `most` actions in one batch. The
/// counters have the calls and the answers of all batches.
pub fn batched(registry: &Registry, most: usize) -> Result<(Registry, Arc<[AtomicUsize; 2]>)> {
    let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let models = registry.iter().map(|model| {
        let (single, counts) = (model.clone(), counts.clone());
        model.clone().with_batch(move |states, actions| {
            let mut context = json!({ "state": states });
            let reduce = |action: &Value| {
                let scope = action["scope"].as_str().unwrap();
                let next = single.reduce(&context["state"][scope], action, &context)?;
                context["state"][scope] = next.state.clone();
                Ok(Edit {
                    change: Some(Change::Set(next.state)),
                    dispatches: next.dispatches,
                })
            };
            let answers: Vec<_> = actions.iter().take(most).map(reduce).collect();
            counts[0].fetch_add(1, Relaxed);
            counts[1].fetch_add(answers.len(), Relaxed);
            answers
        })
    });
    let mut batched = Registry::new();
    batched.register_all(models.collect::<Vec<_>>())?;
    Ok((batched, counts))
}

/// Compare a replay with the one of the batched models.
pub fn compare(
    registry: &Registry,
    key: &DocumentKey,
    history: &History,
    evidence: &Evidence,
) -> Result<Projection> {
    let single = Replay::new(registry).derive(key, history, evidence);
    for most in [1, 3, 1000] {
        let (registry, _) = batched(registry, most)?;
        let batch = Replay::new(&registry).derive(key, history, evidence);
        let (single, batch) = match (&single, &batch) {
            (Ok(single), Ok(batch)) => (single, batch),
            (Err(single), Err(batch)) => {
                assert_eq!(format!("{single:#}"), format!("{batch:#}"));
                continue;
            }
            _ => panic!("{single:?} is not {batch:?}"),
        };
        assert_eq!(single.rows, batch.rows);
        assert_eq!(single.applied, batch.applied);
        assert_eq!(single.dispatches, batch.dispatches);
        assert_eq!(single.document.state, batch.document.state);
        assert_eq!(single.document.hashes, batch.document.hashes);
    }
    single
}

/// The calls and the answers of a replay.
fn work(lab: &Lab) -> Result<[usize; 2]> {
    let (registry, counts) = batched(&lab.registry, usize::MAX)?;
    Replay::new(&registry).derive(&lab.key, &lab.history, &lab.evidence)?;
    Ok([0, 1].map(|n| counts[n].load(Relaxed)))
}

#[test]
fn a_thousand_operations_need_a_few_calls() -> Result<()> {
    let mut lab = Lab::new()?;
    let notes = (0..1000).map(|n| Action::new("NOTE", json!({"text":n.to_string()})));
    for row in lab.history.plan(&lab.key, notes.collect(), 1000)?.rows {
        lab.history.push(row)?;
    }
    assert_eq!(work(&lab)?, [4, 1000]);
    Ok(())
}

/// Nobody knows before the reduction that this policy refuses a row.
#[test]
fn an_unexpected_refusal_starts_a_new_batch() -> Result<()> {
    let mut lab = Lab::new()?;
    // Each edit of this model changes what the condition reads.
    let model = lab.registry.get("lab/steps", 1).unwrap();
    let counting = Model::new(model.definition().clone(), 1, |state, action, _| {
        let mut next = state.clone();
        let entries = next["entries"].as_array_mut().unwrap();
        entries.push(action["input"]["text"].clone());
        next["seen"] = json!(entries.len());
        Ok(Transition::new(next))
    })?;
    lab.registry = Registry::new();
    lab.registry.register(counting)?;
    let seen = json!({"attr":"doc.global.seen"});
    lab.share(2, Some(json!({"lt":[seen,{"lit":2}]})))?;
    for (time, who, text) in [
        (3, ALICE, "a"),
        (4, BOB, "b"),
        (5, BOB, "c"),
        (6, ALICE, "d"),
        (7, ALICE, "e"),
    ] {
        lab.note(who, time, text)?;
    }
    let p = lab.derive()?;
    ensure!(entries(&p) == "v1 a b d e #4", "{}", entries(&p));
    assert_eq!(denied(&p), ["c"]);
    // The first batch has all five, and the second one the last two.
    assert_eq!(work(&lab)?, [2, 7]);
    Ok(())
}

/// An undo reduces its scope again, also with batches.
#[test]
fn an_undo_reduces_the_other_rows_together() -> Result<()> {
    let mut lab = Lab::new()?;
    for (time, text) in (3..).zip(["a", "b", "c", "d"]) {
        lab.note(ALICE, time, text)?;
    }
    let target = lab.derive()?.targets[GLOBAL].undo_target.clone();
    let undo = lab.at(9, Action::new("RETRACT", json!({"target":target})))?;
    lab.push(ALICE, undo)?;
    assert_eq!(entries(&lab.derive()?), "v1 1:a 1:b 1:c #0");
    assert_eq!(work(&lab)?, [2, 7]);
    Ok(())
}

/// A host that cannot take the batch gets each row alone, and an error of the
/// host still fails the replay.
#[test]
fn a_batch_can_have_no_answer_or_an_error_of_the_host() -> Result<()> {
    let mut lab = Lab::new()?;
    for (time, text) in (3..).zip(["a", "b", "c"]) {
        lab.note(ALICE, time, text)?;
    }
    let derive = |answers: Vec<ph_model::Result<Edit>>| {
        let mut registry = Registry::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let models = lab.registry.iter().map(|model| {
            let (answers, calls) = (answers.clone(), calls.clone());
            model.clone().with_batch(move |_, _| {
                calls.fetch_add(1, Relaxed);
                answers.clone()
            })
        });
        registry.register_all(models.collect::<Vec<_>>())?;
        let replay = Replay::new(&registry);
        let result = replay.derive(&lab.key, &lab.history, &lab.evidence);
        result.map(|p| (entries(&p), calls.load(Relaxed)))
    };
    assert_eq!(derive(vec![])?, ("v1 1:a 1:b 1:c #0".into(), 1));
    let stopped = ModelError::Stopped("the process ended".into());
    let error = derive(vec![Err(stopped.clone())]).unwrap_err();
    assert_eq!(error.downcast_ref::<ModelError>(), Some(&stopped));
    Ok(())
}

/// A model that answers only the first action of each batch soon gets single
/// calls.
#[test]
fn a_batch_that_ends_early_makes_the_next_ones_smaller() -> Result<()> {
    let mut lab = Lab::new()?;
    for time in 3..60 {
        lab.note(ALICE, time, "a")?;
    }
    for (most, few) in [(1, 5), (2, 6), (1000, 1)] {
        let (registry, counts) = batched(&lab.registry, most)?;
        let replay = Replay::new(&registry);
        replay.derive(&lab.key, &lab.history, &lab.evidence)?;
        let calls = counts[0].load(Relaxed);
        ensure!((1..=few).contains(&calls), "{calls} batches of {most}");
    }
    compare(&lab.registry, &lab.key, &lab.history, &lab.evidence)?;
    Ok(())
}
