//! However many callers wait for a slow store, one task reads it.
use crate::watched::{Pause, Watched};
use anyhow::Result;
use futures::{future::join_all, poll};
use ph_reactor::{Action, Creation, MemoryStore, Reactor};
use serde_json::json;
use std::{pin::pin, sync::Arc};
use tokio::{runtime::Handle, sync::Notify};

fn pause(store: &Watched, namespace: &'static str) -> Pause {
    let pause = Pause {
        namespace,
        read: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
    };
    *store.pause.lock().unwrap() = Some(pause.clone());
    pause
}

/// Callers ask while the first read of `slow` waits. Half of them leave again,
/// also the one that started the look.
async fn one_task<T: PartialEq + std::fmt::Debug>(
    store: &Watched,
    slow: &'static str,
    ask: impl AsyncFn() -> Result<T>,
) -> Result<T> {
    let tasks = Handle::current().metrics();
    let before = tasks.num_alive_tasks();
    let pause = pause(store, slow);
    {
        let mut leaving = pin!(join_all((0..50).map(|_| ask())));
        assert!(poll!(&mut leaving).is_pending());
        pause.read.notified().await;
    }
    let mut staying = pin!(join_all((0..50).map(|_| ask())));
    assert!(poll!(&mut staying).is_pending());
    assert_eq!(tasks.num_alive_tasks(), before + 1);
    pause.resume.notify_one();
    let mut answers = staying.await.into_iter().collect::<Result<Vec<_>>>()?;
    let first = answers.pop().unwrap();
    assert!(answers.iter().all(|answer| *answer == first));
    while tasks.num_alive_tasks() > before {
        tokio::task::yield_now().await;
    }
    Ok(first)
}

#[tokio::test]
async fn callers_that_wait_for_a_slow_store_share_one_task() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    r.structure().await?;
    let job = r.create(ph_examples::SPRINT, Creation::default()).await?;
    let key = job.document().await?.key();
    let input = json!({"documentId":key.document_id});
    let delete = Action::scoped("document", "DELETE_DOCUMENT", input);
    r.execute(&key, vec![delete]).await?.ensure_applied()?;
    r.purge(&key.document_id).await?;

    let looked = one_task(&store, "feed", async || r.structure().await).await?;
    assert_eq!(looked.through, r.store().head().await?);
    let erased = one_task(&store, "reactor.purged", async || {
        let list = r.erasures(looked).await?;
        Ok(list.get(&key.document_id).map(|erased| erased.ordinal))
    });
    assert_eq!(erased.await?, Some(looked.erased));
    Ok(())
}

#[tokio::test]
async fn nobody_gets_a_look_that_began_before_an_event_they_ask_about() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let create = async || {
        r.create(ph_examples::SPRINT, Creation::default())
            .await?
            .document()
            .await
    };
    let before = r.structure().await?;
    for restarts in [false, true] {
        create().await?;
        let pause = pause(&store, "feed");
        let mut first = pin!(r.structure());
        assert!(poll!(&mut first).is_pending());
        pause.read.notified().await;
        // The look that runs has read the log already.
        create().await?;
        if restarts {
            r.look_again();
        }
        let head = r.store().head().await?;
        let mut later = pin!(r.structure());
        assert!(poll!(&mut later).is_pending());
        pause.resume.notify_one();
        let (first, later) = tokio::join!(first, later);
        let (first, later) = (first?, later?);
        assert_eq!(later.through, head);
        if restarts {
            assert_eq!(
                (first.epoch, later.epoch),
                (before.epoch + 1, before.epoch + 1)
            );
        } else {
            assert!(first.through < head);
        }
    }
    Ok(())
}
