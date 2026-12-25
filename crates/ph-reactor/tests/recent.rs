//! The history from the newest operation back, in pages.
use anyhow::Result;
use ph_reactor::{
    Action, Creation, DocumentKey, MemoryStore, Operation, OperationFilter, Reactor, View,
};
use ph_wire::GLOBAL;
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};

#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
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
