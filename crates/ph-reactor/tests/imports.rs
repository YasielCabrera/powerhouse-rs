use anyhow::Result;
use ph_reactor::{
    Action, ActionCandidate, ActionEvaluations, Creation, DocumentKey, JobStatus, LoadPlan, Reactor,
};
use ph_store_sqlite::SqliteStore;
use ph_wire::{DOCUMENT, GLOBAL, HEADER};
use serde_json::json;
use std::{path::Path, sync::Arc};

async fn open(path: &Path) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(SqliteStore::open(path).await?))
        .build()
}

#[tokio::test]
async fn signed_load_validates_all_jobs_and_recovers_after_admission() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("jobs.sqlite");
    let source = Reactor::memory(ph_examples::registry()?)?;
    let key = source
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?
        .key();
    for a in [
        Action::new("SET_SLUG", json!({"slug":"plan"})),
        Action::new("SET_GOAL", json!({"goal":"Ship"})),
        Action::new(
            "SET_PREFERRED_EDITOR",
            json!({"preferredEditor":"lab/desk"}),
        ),
    ] {
        source.execute(&key, vec![a]).await?.ensure_applied()?;
    }
    let projection = source.replay(&key).await?;
    let plan = |scope: &str| LoadPlan {
        key: scope.into(),
        document_id: key.document_id.clone(),
        document_type: None,
        scope: scope.into(),
        branch: key.branch.clone(),
        operations: projection
            .rows
            .iter()
            .filter(|o| o.action.scope == scope)
            .cloned()
            .collect(),
        depends_on: if scope == DOCUMENT {
            vec![]
        } else {
            vec![DOCUMENT.into()]
        },
        external_deps: vec![],
    };
    let plans = vec![plan(GLOBAL), plan(HEADER), plan(DOCUMENT)];
    let mut json = json!(plans);
    for job in json.as_array_mut().unwrap() {
        for row in job["operations"].as_array_mut().unwrap() {
            ph_wire::expand_signatures(&mut row["action"])?;
        }
    }
    let plans = LoadPlan::parse(json)?;
    let ids = {
        let dest = open(&path).await?;
        for scenario in 0..6 {
            let mut invalid = plans.clone();
            match scenario {
                0 => invalid[0].operations[0].id = "bogus".into(),
                1 => invalid[0].scope = "local".into(),
                2 => invalid[1].operations[0].action.input = json!({"slug":"forged"}),
                3 => invalid[0].depends_on = vec!["absent".into()],
                4 => invalid[2].depends_on = vec![GLOBAL.into()],
                _ => invalid[1].external_deps = vec!["missing-job".into()],
            }
            assert!(
                dest.accept_load_batch("inbox", invalid).await.is_err(),
                "scenario {scenario}"
            );
            assert_eq!(dest.queue_state().await?.total_pending, 0);
            assert!(!dest.is_document_id_taken(&key.document_id).await?);
        }
        let pending = dest.accept_load_batch("inbox", plans.clone()).await?;
        assert_eq!(dest.queue_state().await?.total_pending, 3);
        assert_eq!(pending.jobs[0].0, DOCUMENT);
        pending
            .jobs
            .into_iter()
            .map(|(_, h)| h.id)
            .collect::<Vec<_>>()
    };
    let dest = open(&path).await?;
    dest.recover().await?;
    for id in &ids {
        let info = dest.local().wait_for_job(id).await?;
        assert_eq!(info.status, JobStatus::ReadReady);
        assert_eq!(&*info.meta.batch_job_ids, ids.as_slice());
    }
    let actual = dest.replay(&key).await?;
    assert_eq!(actual.rows, projection.rows);
    assert_eq!(actual.document.header.meta["preferredEditor"], "lab/desk");
    assert_eq!(actual.document.revision(HEADER), 2);
    assert_eq!(actual.document.revision(GLOBAL), 1);
    assert_eq!(
        dest.local()
            .resolve_id_or_slug(&DocumentKey::main("plan"))
            .await?,
        key.document_id
    );
    let mut retry = plans;
    retry[0].external_deps = vec![ids[0].clone()];
    let replayed = dest.load_batch("inbox", retry).await?;
    assert_eq!(replayed.len(), 3);
    assert_eq!(dest.replay(&key).await?.rows, projection.rows);
    Ok(())
}

#[tokio::test]
async fn ordered_reads_and_write_description_use_their_own_consistency_boundary() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let a = r
        .create(
            ph_examples::SPRINT,
            Creation {
                slug: "spring".into(),
                ..Default::default()
            },
        )
        .await?
        .document()
        .await?
        .key();
    let b = r
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?
        .key();
    let by_slug = DocumentKey::main("spring");
    let view = r.local();
    assert!(r.is_document_id_taken(&a.document_id).await?);
    assert!(!r.is_document_id_taken("spring").await?);
    for invalid in [by_slug.clone(), DocumentKey::main("missing")] {
        assert!(
            view.get_many(&[a.clone(), invalid], None, None)
                .await
                .is_err()
        );
    }
    r.pause_projections();
    let op = r
        .submit(&a, vec![Action::new("SET_GOAL", json!({"goal":"Launch"}))])
        .await?;
    let token = op.written().await?.consistency_token;
    let descriptor = view.describe(&by_slug).await?;
    assert_eq!(descriptor.document_id, a.document_id);
    assert_eq!(descriptor.revision[GLOBAL], 1);
    assert_eq!(view.require(&by_slug).await?.revision(GLOBAL), 0);
    r.resume_projections().await?;
    let keys = [b.clone(), a.clone(), b.clone()];
    let result = view
        .get_many(&keys, Some(&[GLOBAL.to_owned()]), Some(&token))
        .await?;
    assert_eq!(result.iter().map(|d| d.key()).collect::<Vec<_>>(), keys);
    assert_eq!(result[1].state[GLOBAL]["goal"], "Launch");
    assert!(result[1].state.get("local").is_none());
    assert!(view.undo_redo_availability(&a, GLOBAL).await?.can_undo);
    assert_eq!(
        view.evaluate_actions(&a, &[]).await?,
        ActionEvaluations::default()
    );
    let outcome = view
        .evaluate_actions(&a, &[ActionCandidate::new(GLOBAL, "SET_GOAL", None)])
        .await?;
    assert!(
        outcome.all_allowed && outcome.any_allowed && !outcome.any_denied && !outcome.all_denied
    );
    let denied = r.local().with_permissions(|_, _| false);
    assert!(denied.describe(&a).await.is_err());
    assert!(denied.get_many(&keys, None, None).await.is_err());
    assert!(!denied.is_served(&a, None).await?);
    assert!(denied.evaluate_actions(&a, &[]).await.is_err());
    Ok(())
}
