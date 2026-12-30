//! A model on another computer. Its answers have to be the ones of a local
//! model, and a job that waits for them holds up nothing else.
use anyhow::{Context, Result, ensure};
use ph_model::{Model, ModelError, Registry};
use ph_model_js::{Remote, RemoteChain, Replies, bind_remote};
use ph_reactor::{Action, Config, Creation, DocumentKey, JobStatus, Reactor};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

/// Does what `chain.mjs` does, with a model of Rust.
struct Far {
    model: Model,
    /// The steps of each message.
    messages: Mutex<Vec<usize>>,
    /// How many of the next messages find nobody.
    away: AtomicUsize,
    /// The most answers to one message.
    most: AtomicUsize,
    open: Semaphore,
}
impl Remote for Far {
    fn timeout(&self) -> Duration {
        Duration::from_secs(10)
    }
    fn answer(&self, chain: RemoteChain) -> Replies<'_> {
        Box::pin(async move {
            let lost = |left: usize| left.checked_sub(1);
            if self.away.try_update(SeqCst, SeqCst, lost).is_ok() {
                return Err(ModelError::Away {
                    cause: "nobody is there".into(),
                    pause: Duration::from_millis(10),
                });
            }
            self.messages.lock().unwrap().push(chain.steps);
            let _open = self.open.acquire().await.unwrap();
            let message: Value = serde_json::from_str(&format!("{{{}}}", chain.text)).unwrap();
            let mut after: Vec<Value> = vec![];
            let mut replies = vec![];
            for step in message["steps"].as_array().unwrap() {
                let state = match step["state"].as_i64().unwrap() {
                    value @ 0.. => message["values"][value as usize].clone(),
                    step => after[(-1 - step) as usize].clone(),
                };
                let action = &message["actions"][step["action"].as_u64().unwrap() as usize];
                let reply = match self.model.reduce(&state, action, &Value::Null) {
                    Ok(next) => {
                        after.push(next.state.clone());
                        json!({"change":{"=":next.state},"dispatches":next.dispatches})
                    }
                    Err(ModelError::Domain(error)) => {
                        after.push(state);
                        json!({"error":{"kind":"domain","code":error.code,"message":error.message}})
                    }
                    Err(error) => {
                        after.push(state);
                        json!({"error":{"kind":"invalid","message":error.to_string()}})
                    }
                };
                replies.push(reply.to_string());
            }
            replies.truncate(self.most.load(SeqCst));
            Ok(replies)
        })
    }
}

fn reactors() -> Result<(Reactor, Reactor, Arc<Far>)> {
    let sprint = ph_examples::sprint()?;
    let far = Arc::new(Far {
        model: sprint.clone(),
        messages: Default::default(),
        away: AtomicUsize::new(0),
        most: AtomicUsize::new(usize::MAX),
        open: Semaphore::new(1),
    });
    let described = json!([{"definition":sprint.definition(),"version":sprint.version()}]);
    let mut distant = Registry::new();
    distant.register_all(bind_remote(described, far.clone())?)?;
    distant.register(ph_examples::drive()?)?;
    let mut local = Registry::new();
    local.register(sprint)?;
    let config = Config {
        executors: 1,
        ..Config::default()
    };
    let distant = Reactor::builder(distant).config(config).build()?;
    Ok((distant, Reactor::memory(local)?, far))
}
async fn create(reactor: &Reactor) -> Result<DocumentKey> {
    let handle = reactor.create(ph_examples::SPRINT, Creation::default());
    Ok(handle.await?.document().await?.key())
}
fn goal(text: String) -> Action {
    Action::new("SET_GOAL", json!({ "goal": text }))
}
/// Changes, a refusal, a new name and a retraction.
fn actions(count: usize) -> Vec<Action> {
    let mut actions: Vec<Action> = vec![];
    for n in 0..count {
        actions.push(match n % 50 {
            10 => Action::new("SET_GOAL", json!({"goal":7})),
            20 => Action::new("SET_NAME", json!(format!("name {n}"))),
            30 => Action::new("RETRACT", json!({"target":actions[n - 5].id})),
            _ => goal(format!("goal {n}")),
        });
    }
    actions
}

#[tokio::test]
async fn a_distant_model_gives_the_same_operations() -> Result<()> {
    let (distant, local, far) = reactors()?;
    let (key, same) = (create(&distant).await?, create(&local).await?);
    let actions = actions(400);
    distant
        .submit(&key, actions.clone())
        .await?
        .written()
        .await?
        .ensure_success()?;
    local
        .submit(&same, actions)
        .await?
        .written()
        .await?
        .ensure_success()?;
    let messages = far.messages.lock().unwrap().clone();
    ensure!(messages.len() == 1, "{messages:?}");
    let (own, other) = (distant.replay(&key).await?, local.replay(&same).await?);
    let rows = |rows: &[ph_wire::Operation]| -> Vec<_> {
        let rows = rows.iter();
        rows.map(|row| (row.hash.clone(), row.error.clone(), row.index))
            .collect()
    };
    assert_eq!(rows(&own.rows)[2..], rows(&other.rows)[2..]);
    assert_eq!(own.document.state["global"], other.document.state["global"]);
    assert_eq!(own.targets, other.targets);
    Ok(())
}

#[tokio::test]
async fn a_job_waits_while_the_other_computer_is_away() -> Result<()> {
    let (distant, _, far) = reactors()?;
    let key = create(&distant).await?;
    far.away.store(6, SeqCst);
    far.most.store(3, SeqCst);
    let actions = (0..8).map(|n| goal(format!("goal {n}")));
    let job = distant
        .submit(&key, actions.collect())
        .await?
        .written()
        .await?;
    job.ensure_applied()?;
    // A wait is no attempt, so there can be any number of them.
    assert_eq!(job.failed_attempts, [""; 0]);
    assert_eq!(*far.messages.lock().unwrap(), [8, 5, 2]);

    // A reader does not wait. Its error is one that goes away.
    far.away.store(1, SeqCst);
    let error = distant.replay(&key).await.unwrap_err();
    assert!(ph_reactor::is_outage(&error), "{error:#}");
    assert!(ph_wire::Fault::SERVER_BUSY.caused(&error), "{error:#}");
    distant.replay(&key).await?;
    Ok(())
}

/// This server has one executor.
#[tokio::test]
async fn other_documents_go_on_while_a_job_waits() -> Result<()> {
    let (distant, _, far) = reactors()?;
    let mut waiting = vec![];
    let closed = far.open.acquire().await?;
    for _ in 0..6 {
        let key = create(&distant).await?;
        waiting.push(distant.submit(&key, vec![goal("late".into())]).await?);
    }
    let drive = distant
        .create(ph_examples::DRIVE, Creation::default())
        .await?;
    let limit = Duration::from_secs(30);
    let drive = tokio::time::timeout(limit, drive.document())
        .await
        .context("it waits")??;
    let rename = Action::new("RENAME_DRIVE", json!({"name":"now"}));
    let renamed = distant.submit(&drive.key(), vec![rename]).await?;
    tokio::time::timeout(limit, renamed.written())
        .await
        .context("it waits")??;
    for job in &waiting {
        assert!(!job.info().await?.status.finished());
    }
    drop(closed);
    for job in waiting {
        assert_ne!(job.readable().await?.status, JobStatus::Failed);
    }
    Ok(())
}
