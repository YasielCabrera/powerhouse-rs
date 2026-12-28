//! A failure that can go away does not fail the write. One that stays ends
//! after a few attempts.
use anyhow::{Context, Result};
use ph_model::{Model, ModelError, Registry};
use ph_reactor::{
    Action, Admission, Answers, Config, Creation, DocumentKey, Job, JobStatus, Questions, Reactor,
    Subject, UnknownSigner,
};
use ph_signing::Identity;
use ph_store::MemoryStore;
use ph_wire::Fault;
use serde_json::json;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

type Reduced = Arc<Mutex<Vec<String>>>;

/// A model that asks `fail` before each reducer, and the goals it was asked.
fn model(
    fail: impl Fn(&str) -> Option<ModelError> + Send + Sync + 'static,
) -> Result<(Registry, Reduced)> {
    let sprint = ph_examples::sprint()?;
    let calls = Reduced::default();
    let log = calls.clone();
    let mut registry = Registry::new();
    registry.register(Model::new(
        sprint.definition().clone(),
        sprint.version(),
        move |state, action, context| {
            let goal = action["input"]["goal"].as_str().unwrap_or_default();
            log.lock().unwrap().push(goal.to_owned());
            match fail(goal) {
                Some(error) => Err(error),
                None => sprint.reduce(state, action, context),
            }
        },
    )?)?;
    Ok((registry, calls))
}
fn config(milliseconds: u64) -> Config {
    Config {
        retry_delay: Duration::from_millis(milliseconds),
        ..Config::default()
    }
}
async fn sprint(reactor: &Reactor) -> Result<DocumentKey> {
    let handle = reactor.create(ph_examples::SPRINT, Creation::default());
    Ok(handle.await?.document().await?.key())
}
fn goal(text: &str) -> Vec<Action> {
    vec![Action::new("SET_GOAL", json!({ "goal": text }))]
}
/// A change that another application signed, so that the host must know its key.
fn foreign(key: &DocumentKey, text: &str) -> Result<Vec<Action>> {
    let mut actions = goal(text);
    Identity::ephemeral().sign_for(&key.document_id, &key.branch, &mut actions[0], "")?;
    Ok(actions)
}
fn client() -> Admission {
    Admission::Client(Subject::default())
}
/// The retry count of the first job of a document, as the inspection API
/// shows it.
async fn retries(reactor: &Reactor, key: &DocumentKey) -> Result<usize> {
    let state = serde_json::to_value(reactor.queue_state().await?)?;
    let jobs = ["pendingJobs", "executingJobs"].map(|list| state[list].as_array().unwrap());
    let counts = jobs.into_iter().flatten();
    let counts = counts.filter(|job| job["documentId"] == key.document_id.as_str());
    Ok(counts
        .filter_map(|job| job["retryCount"].as_u64())
        .sum::<u64>() as usize)
}
async fn failed_once(reactor: &Reactor, key: &DocumentKey) -> Result<()> {
    let count = async {
        while retries(reactor, key).await? == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    };
    let limit = Duration::from_secs(20);
    tokio::time::timeout(limit, count)
        .await
        .context("no retry")?
}

#[tokio::test]
async fn only_a_failure_that_can_go_away_is_tried_again() -> Result<()> {
    let stopped = || ModelError::Stopped("worker exited".into());
    let timed_out = || ModelError::TimedOut("worker timed out".into());
    type Failure = Box<dyn Fn() -> ModelError + Send + Sync>;
    // The failures before the model works, and the calls until the job ends.
    let cases: [(&str, Failure, usize, usize, bool); 8] = [
        ("one stop", Box::new(stopped), 1, 2, true),
        ("three stops", Box::new(stopped), 3, 4, true),
        ("always stops", Box::new(stopped), 99, 4, false),
        (
            "restart",
            Box::new(|| ModelError::Restarting("not yet".into())),
            2,
            3,
            true,
        ),
        ("one timeout", Box::new(timed_out), 1, 2, true),
        ("always late", Box::new(timed_out), 99, 2, false),
        (
            "too large",
            Box::new(|| ModelError::Host("too large".into())),
            1,
            1,
            false,
        ),
        (
            "no package",
            Box::new(|| ModelError::Unavailable("no package".into())),
            1,
            1,
            false,
        ),
    ];
    for (name, error, failures, calls, applied) in cases {
        let left = AtomicUsize::new(failures);
        let fail = move |_: &str| {
            let failed = left.try_update(SeqCst, SeqCst, |left| left.checked_sub(1));
            failed.ok().map(|_| error())
        };
        let (registry, reduced) = model(fail)?;
        let reactor = Reactor::builder(registry).config(config(1)).build()?;
        let key = sprint(&reactor).await?;
        let handle = reactor.submit(&key, goal("a")).await?;
        assert_eq!(handle.written().await.is_ok(), applied, "{name}");
        let job = reactor.job(&handle.id).await?.context("no job")?;
        assert_eq!(reduced.lock().unwrap().len(), calls, "{name}");
        assert_eq!(job.ensure_applied().is_ok(), applied, "{name}: {job:?}");
        assert_eq!(job.failed_attempts.len(), calls - 1, "{name}");
        if name == "always late" {
            assert_eq!(
                job.error.as_deref(),
                Some(
                    "Job failed after 2 attempts:\n\
                     [Attempt 1] model host failed: worker timed out\n\
                     [Attempt 2] model host failed: worker timed out"
                )
            );
        }
        // The document accepts writes after a job that failed.
        if !applied && failures == 1 {
            let job = reactor.submit(&key, goal("b")).await?.written().await?;
            job.ensure_applied()?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_rejection_of_the_reducer_is_final() -> Result<()> {
    let refuse = |_: &str| Some(ModelError::Invalid("no".into()));
    let (registry, reduced) = model(refuse)?;
    let reactor = Reactor::builder(registry).config(config(1)).build()?;
    let key = sprint(&reactor).await?;
    let job = reactor.submit(&key, goal("a")).await?.written().await?;
    assert_eq!(reduced.lock().unwrap().len(), 1);
    assert_eq!(job.failed_attempts, [""; 0]);
    Ok(())
}

#[tokio::test]
async fn later_jobs_of_the_document_wait_and_other_documents_go_on() -> Result<()> {
    let broken = Arc::new(AtomicBool::new(true));
    let down = broken.clone();
    let fail = move |goal: &str| {
        (goal == "first" && down.load(SeqCst)).then(|| ModelError::Stopped("exited".into()))
    };
    let (registry, reduced) = model(fail)?;
    let settings = Config {
        max_retries: 10,
        // One executor, so a job that waits must not keep it.
        executors: 1,
        ..config(100)
    };
    let reactor = Reactor::builder(registry).config(settings).build()?;
    let (key, other) = (sprint(&reactor).await?, sprint(&reactor).await?);
    let first = reactor.submit(&key, goal("first")).await?;
    let second = reactor.submit(&key, goal("second")).await?;
    failed_once(&reactor, &key).await?;
    let done = reactor.submit(&other, goal("other")).await?;
    done.written().await?.ensure_applied()?;
    assert!(!reduced.lock().unwrap().contains(&"second".to_owned()));
    let waiting = reactor.job(&second.id).await?.context("no job")?;
    assert_eq!(waiting.status, JobStatus::Pending);

    broken.store(false, SeqCst);
    first.written().await?.ensure_applied()?;
    second.readable().await?.ensure_applied()?;
    let document = reactor.local().require(&key).await?;
    assert_eq!(document.state["global"]["goal"], "second");
    Ok(())
}

#[tokio::test]
async fn the_count_survives_a_restart() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let open = |delay| -> Result<_> {
        let (registry, reduced) = model(|_| Some(ModelError::Stopped("exited".into())))?;
        let settings = Config {
            max_retries: 2,
            ..config(delay)
        };
        let builder = Reactor::builder(registry).store(store.clone());
        Ok((builder.config(settings).build()?, reduced))
    };
    // The first retry waits longer than the steps before the restart take.
    let (before, _) = open(3000)?;
    let key = sprint(&before).await?;
    let id = before.submit(&key, goal("a")).await?.id;
    failed_once(&before, &key).await?;
    // Neither the stop nor the start waits for the next attempt.
    before.finish().await?;
    let (after, reduced) = open(1)?;
    assert_eq!(retries(&after, &key).await?, 1);
    after.recover().await?;
    assert_eq!(reduced.lock().unwrap().len(), 0);
    let job = async {
        loop {
            let job = after.job(&id).await?.context("no job")?;
            if job.status.finished() {
                return anyhow::Ok(job);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let job = tokio::time::timeout(Duration::from_secs(20), job).await??;
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(reduced.lock().unwrap().len(), 2);
    assert!(
        job.error
            .unwrap()
            .starts_with("Job failed after 3 attempts:")
    );
    Ok(())
}

/// Earlier versions wrote jobs without these fields, and ignore them.
#[test]
fn a_job_without_a_retry_has_the_fields_of_earlier_versions() -> Result<()> {
    let job = Job::missing("a");
    let fields = serde_json::to_value(&job)?;
    assert!(fields.get("failedAttempts").is_none(), "{fields}");
    assert!(fields.get("retryAt").is_none(), "{fields}");
    assert!(
        serde_json::from_value::<Job>(fields)?
            .failed_attempts
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn a_trust_service_gets_a_short_time_to_answer() -> Result<()> {
    let settings = || Config {
        trust_retry: Duration::from_millis(400),
        ..Config::default()
    };
    for (failures, accepted) in [(1, true), (usize::MAX, false)] {
        let left = Arc::new(AtomicUsize::new(0));
        let remaining = left.clone();
        let trust = move |_: &Action| {
            let failed = remaining.try_update(SeqCst, SeqCst, |left| left.checked_sub(1));
            match failed {
                Ok(_) => Err(ph_identity::IdentityError::Unavailable.into()),
                Err(_) => Ok(None),
            }
        };
        let reactor = Reactor::builder(ph_examples::registry()?)
            .trust(Arc::new(trust))
            .config(settings())
            .build()?;
        let key = sprint(&reactor).await?;
        left.store(failures, SeqCst);
        // Three signed actions share the time of the request.
        let actions = [
            foreign(&key, "a")?,
            foreign(&key, "b")?,
            foreign(&key, "c")?,
        ]
        .concat();
        let started = std::time::Instant::now();
        let result = reactor.submit_as(&key, actions, client()).await;
        assert!(started.elapsed() < Duration::from_secs(5));
        if accepted {
            result?.written().await?.ensure_applied()?;
            continue;
        }
        let error = result.err().context("nobody checked the signer")?;
        assert!(Fault::TRUST_UNAVAILABLE.caused(&error), "{error:#}");
        assert!(usize::MAX - left.load(SeqCst) > 1);
        // Nothing of the request is in the store.
        assert_eq!(reactor.queue_state().await?.total_pending, 0);
        left.store(0, SeqCst);
        let state = reactor.local().require(&key).await?.state;
        assert_ne!(state["global"]["goal"], "c");
    }
    Ok(())
}

/// The channel of a peer tries again by itself.
#[tokio::test]
async fn one_question_is_enough_for_the_documents_of_a_peer() -> Result<()> {
    let asked = Arc::new(AtomicUsize::new(0));
    let count = asked.clone();
    let trust = move |_: &Action| -> Result<Option<String>> {
        count.fetch_add(1, SeqCst);
        Err(ph_identity::IdentityError::Unavailable.into())
    };
    let reactor = Reactor::builder(ph_examples::registry()?)
        .trust(Arc::new(trust))
        .config(Config {
            trust_retry: Duration::from_secs(3600),
            ..Config::default()
        })
        .build()?;
    let author = Reactor::memory(ph_examples::registry()?)?;
    let mut signers = vec![];
    for _ in 0..3 {
        let key = sprint(&author).await?;
        let rows = author.local().operations(&key, &Default::default()).await?;
        let error = reactor.ingest("peer", &rows).await.err();
        let error = error.context("nobody checked the signer")?;
        assert!(Fault::TRUST_UNAVAILABLE.caused(&error), "{error:#}");
        let signer = error.downcast_ref::<UnknownSigner>();
        signers.push(signer.context("the signer is missing")?.clone());
    }
    assert_eq!(asked.load(SeqCst), 1);
    assert!(signers.iter().all(|signer| *signer == signers[0]));

    // Another signer has to wait until somebody asks without a rush.
    let other = Reactor::memory(ph_examples::registry()?)?;
    let key = sprint(&other).await?;
    let rows = other.local().operations(&key, &Default::default()).await?;
    let error = reactor.ingest("peer", &rows).await.err();
    let error = error.context("nobody checked the signer")?;
    let unknown = error.downcast_ref::<UnknownSigner>();
    let unknown = unknown.context("the signer is missing")?;
    assert!(signers[0].asked && !unknown.asked);
    assert_ne!(unknown.signer, signers[0].signer);
    assert_eq!(asked.load(SeqCst), 1);
    let (mut questions, mut answers) = (Questions::default(), Answers::default());
    let signer = questions.add(&rows[0].operation.action)?;
    let signer = signer.context("the action has a delegation")?;
    assert_eq!(signer, unknown.signer);
    reactor.ask(&[signer], &mut questions, &mut answers).await;
    assert!(answers.has_silence());
    assert_eq!(answers.is_silent(&unknown.signer), Some(true));
    assert_eq!(answers.is_silent(&signers[0].signer), None);
    assert_eq!(asked.load(SeqCst), 2);
    Ok(())
}

/// The answer about the key itself must not come from such an action.
#[test]
fn a_delegation_needs_no_question() -> Result<()> {
    let data = include_str!("../../ph-identity/tests/fixtures/renown.json");
    let mut data: serde_json::Value = serde_json::from_str(data)?;
    let delegated: Action = serde_json::from_value(data["action"].clone())?;
    let signatures = &mut data["action"]["context"]["signer"]["signatures"];
    let mut own = signatures[1].take();
    own[3] = "".into();
    *signatures = json!([own]);
    let ordinary: Action = serde_json::from_value(data["action"].take())?;

    let mut questions = Questions::default();
    assert_eq!(questions.add(&delegated)?, None);
    assert!(questions.add(&ordinary)?.is_some());
    Ok(())
}

#[tokio::test]
async fn a_signer_without_a_grant_is_refused_at_once() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let (asked, known) = (calls.clone(), Arc::new(AtomicBool::new(true)));
    let open = known.clone();
    let trust = move |_: &Action| {
        asked.fetch_add(1, SeqCst);
        if open.load(SeqCst) {
            return Ok(None);
        }
        Err(ph_identity::IdentityError::NotAdmitted.into())
    };
    let reactor = Reactor::builder(ph_examples::registry()?)
        .trust(Arc::new(trust))
        .build()?;
    let key = sprint(&reactor).await?;
    known.store(false, SeqCst);
    calls.store(0, SeqCst);
    let actions = foreign(&key, "a")?;
    let result = reactor.submit_as(&key, actions, client()).await;
    let error = result.err().context("the signer has no grant")?;
    assert!(!Fault::TRUST_UNAVAILABLE.caused(&error), "{error:#}");
    assert_eq!(calls.load(SeqCst), 1);
    Ok(())
}
