//! The history from the newest operation back, in pages.
use anyhow::Result;
use ph_reactor::{
    Action, Creation, DocumentKey, Effective, MemoryStore, Operation, OperationFilter, Reactor,
    Subject, View,
};
use ph_wire::{AUTH, DOCUMENT, GLOBAL, HEADER};
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};

use crate::watched;
use watched::Watched;

fn goal(value: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":value}))
}
fn id(op: &Operation) -> (String, u32) {
    (op.action.scope.clone(), op.index)
}
/// All pages of this size.
async fn pages(view: &View, key: &DocumentKey, limit: usize) -> Result<Vec<Operation>> {
    let mut all = vec![];
    let mut older = None;
    loop {
        let page = view.recent_operations(key, older.as_ref(), limit).await?;
        assert!(page.items.len() <= limit);
        all.extend(page.items);
        older = page.older;
        if older.is_none() {
            return Ok(all);
        }
    }
}

#[tokio::test]
async fn pages_have_each_operation_once_also_after_a_late_edit_and_an_undo() -> Result<()> {
    let open = || Reactor::memory(ph_examples::registry()?);
    let (a, b) = (open()?, open()?);
    let options = Creation::default();
    let key = a.create(ph_examples::SPRINT, options).await?;
    let key = key.document().await?.key();
    let rows = |r: Reactor, key: DocumentKey| async move {
        let all = OperationFilter::default();
        r.local().operations(&key, &all).await
    };
    b.ingest("a", &rows(a.clone(), key.clone()).await?)
        .await?
        .ensure_applied()?;
    // Both edit at the same time, so the exchange moves operations.
    for i in 0..12 {
        for r in [&a, &b] {
            r.execute(&key, vec![goal(&format!("{i}"))])
                .await?
                .ensure_applied()?;
        }
    }
    a.ingest("b", &rows(b, key.clone()).await?)
        .await?
        .ensure_applied()?;
    let undo = a
        .local()
        .expand_retractions(&key, vec![Action::new("UNDO", json!({"count":2}))])
        .await?;
    a.execute(&key, undo.into_iter().flatten().collect())
        .await?
        .ensure_applied()?;

    let view = a.local();
    let effective = OperationFilter {
        effective: true,
        ..Default::default()
    };
    let wanted: BTreeSet<_> = view
        .operations(&key, &effective)
        .await?
        .iter()
        .map(|row| id(&row.operation))
        .collect();
    let stored = view.operations(&key, &OperationFilter::default()).await?;
    assert!(stored.len() > wanted.len(), "the exchange moved nothing");
    let whole = pages(&view, &key, 1000).await?;
    assert_eq!(whole.last().unwrap().action.kind, "CREATE_DOCUMENT");
    assert_eq!(whole[0].action.kind, "RETRACT");
    for limit in [1, 2, 7, 1000] {
        let found = pages(&view, &key, limit).await?;
        assert_eq!(found.len(), wanted.len(), "{limit}");
        assert_eq!(found.iter().map(id).collect::<BTreeSet<_>>(), wanted);
        let order = |rows: &[Operation]| rows.iter().map(id).collect::<Vec<_>>();
        assert_eq!(order(&found), order(&whole), "{limit}");
        // One scope for itself has the same operations.
        for scope in [GLOBAL, "document", "auth"] {
            let mut own = vec![];
            let mut below = None;
            loop {
                let page = view.scope_operations(&key, scope, below, limit).await?;
                assert!(page.items.len() <= limit);
                own.extend(page.items);
                below = page.below;
                if below.is_none() {
                    break;
                }
            }
            let whole = whole.iter().filter(|op| op.action.scope == scope);
            assert_eq!(order(&own), whole.map(id).collect::<Vec<_>>());
        }
    }
    let global: Vec<_> = whole
        .iter()
        .filter(|op| op.action.scope == GLOBAL)
        .collect();
    assert!(global.windows(2).all(|two| two[0].index > two[1].index));
    Ok(())
}

#[tokio::test]
async fn the_newest_page_of_a_long_history_reads_only_its_own_rows() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let options = Creation::default();
    let key = r.create(ph_examples::SPRINT, options).await?;
    let key = key.document().await?.key();
    let mut reads = vec![];
    for edits in [100, 2000] {
        let actions = (0..edits).map(|i| goal(&format!("{i}")));
        r.execute(&key, actions.collect()).await?.ensure_applied()?;
        store.take();
        let page = r.local().recent_operations(&key, None, 50).await?;
        assert_eq!(page.items.len(), 50);
        assert!(page.older.is_some());
        reads.push(store.take().read);
    }
    assert!(reads[1] <= reads[0] + 5, "{reads:?}");
    // A page deep in the history costs the same as the newest one.
    let view = r.local();
    let mut deep = vec![];
    for below in [None, Some(1000), Some(200)] {
        store.take();
        let page = view.scope_operations(&key, GLOBAL, below, 100).await?;
        assert_eq!(page.items[0].index, below.unwrap_or(2100) - 1);
        assert_eq!(page.below, Some(below.unwrap_or(2100) - 100));
        deep.push(store.take().read);
    }
    assert!(deep.iter().all(|read| *read <= deep[0]), "{deep:?}");
    let none = view.scope_operations(&key, "local", None, 100).await?;
    assert!(none.items.is_empty() && none.below.is_none());
    let after = view.document_after(&key, GLOBAL, 100).await?.unwrap();
    assert_eq!(after.state["global"]["goal"], "0");
    assert_eq!(after.revisions[GLOBAL], 101);
    assert!(view.document_after(&key, GLOBAL, 5000).await?.is_none());
    Ok(())
}

/// All pages of what this filter finds.
async fn effective(
    view: &View,
    key: &DocumentKey,
    filter: &OperationFilter,
    kept: &mut Option<Effective>,
) -> Result<Vec<Operation>> {
    let mut all = vec![];
    loop {
        let page = view.effective_page(key, filter, all.len(), 7, kept);
        let page = page.await?;
        assert!(page.items.len() <= 7);
        let end = page.items.is_empty();
        all.extend(page.items);
        assert!(all.len() <= page.total);
        if end {
            assert_eq!(all.len(), page.total);
            return Ok(all);
        }
    }
}

/// The document has a new revision after each edit, and other rows after a
/// change of the rights.
#[tokio::test]
async fn all_pages_of_one_revision_need_one_replay() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let made = r.create(ph_examples::SPRINT, Creation::default()).await?;
    let key = made.document().await?.key();
    let goals = (0..30).map(|i| goal(&i.to_string())).collect();
    r.execute(&key, goals).await?.ensure_applied()?;
    let undo = r.local().undo_redo_availability(&key, GLOBAL).await?;
    assert!(undo.can_undo);
    let filters = [
        OperationFilter {
            effective: true,
            ..Default::default()
        },
        OperationFilter {
            effective: true,
            action_types: Some(vec!["SET_GOAL".into()]),
            ..Default::default()
        },
    ];
    let view = r.local();
    let mut kept = None;
    for text in ["first", "second"] {
        r.execute(&key, vec![goal(text)]).await?.ensure_applied()?;
        store.take_logs();
        view.operations(&key, &filters[0]).await?;
        let one_replay = store.take_logs();
        assert!(!one_replay.is_empty());
        let mut found = vec![];
        for filter in &filters {
            found.push(effective(&view, &key, filter, &mut kept).await?);
        }
        assert_eq!(store.take_logs(), one_replay);
        for (filter, found) in filters.iter().zip(found) {
            let rows = view.operations(&key, filter).await?;
            let rows = rows.iter().map(|row| &row.operation);
            assert!(rows.eq(found.iter()));
            assert_eq!(found.last().unwrap().action.input["goal"], text);
        }
    }

    // Another person reads all of it, and then only a part, and then nothing.
    const READER: &str = "0x000000000000000000000000000000000000aaaa";
    let grant = |scope: &str| {
        json!({"id": scope, "description": "", "effect": "allow",
            "principal": {"address": READER}, "capability": {"can": "read", "scope": scope}})
    };
    let scopes = [GLOBAL, DOCUMENT, AUTH, HEADER];
    let mut init = json!({"version": 1, "grants": scopes.map(grant)});
    let owner = json!({"id": "owner", "description": "", "effect": "allow",
        "principal": {"anyone": true}, "capability": {"can": "execute", "scope": AUTH}});
    init["grants"].as_array_mut().unwrap().push(owner);
    let auth = |kind, input| vec![Action::scoped(AUTH, kind, input)];
    let init = r.execute(&key, auth("INITIALIZE_AUTH", init)).await?;
    init.ensure_applied()?;
    let reader = r.view(Subject {
        address: Some(READER.into()),
        key: None,
    });
    let mut kept = None;
    let goals = |rows: &[Operation]| {
        rows.iter()
            .filter(|op| op.action.kind == "SET_GOAL")
            .count()
    };
    let page = reader.effective_page(&key, &filters[0], 0, 5, &mut kept);
    assert!(page.await?.total > 30);
    let found = effective(&reader, &key, &filters[0], &mut kept).await?;
    assert_eq!(goals(&found), 32);
    let remove = auth("REMOVE_GRANT", json!({"id": GLOBAL}));
    r.execute(&key, remove).await?.ensure_applied()?;
    let page = reader.effective_page(&key, &filters[1], 7, 7, &mut kept);
    assert!(page.await.is_ok_and(|page| page.total == 0));
    Ok(())
}
