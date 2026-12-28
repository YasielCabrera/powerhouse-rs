use anyhow::{Context, Result};
use ph_store::{Commit, Store};
use serde_json::json;

const MEMBERS: &str = "reactor.group-members";
const HEAD: &str = "reactor.head";

/// Leave a group on `main` as an upgrade does that cannot replay it. The
/// Reactor must have nothing left to do for the group.
pub async fn close(store: &dyn Store, group: &str, head: &str) -> Result<()> {
    let members = store.get(MEMBERS, group).await?;
    let mut roster = members.value.context("the group has no members")?;
    roster["ruled"] = json!(false);
    let known = store.get(HEAD, head).await?;
    let mut value = known.value.context("the group is not there")?;
    value["checkpoint"] = json!(null);
    let mut batch = Commit::default();
    batch
        .guard(MEMBERS, group, members.revision)
        .put(MEMBERS, group, roster)
        .guard(HEAD, head, known.revision)
        .put(HEAD, head, value);
    store.commit(batch).await?;
    Ok(())
}
