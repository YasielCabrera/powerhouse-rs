//! Groups whose home is another server. This one keeps a copy of those that its
//! documents name, because each decision about a document needs their members
//! and their history. Only [`GroupHome`] changes the copies.
use crate::{
    DocumentKey, HEAD, Reactor, SubjectBindings,
    admission::Input,
    damage::damage,
    execution::{Head, account, event_row, is_replay},
    loads::Held,
    over_limit, refusal,
};
use anyhow::{Result, ensure};
use ph_policy::GROUP_DOCUMENT_TYPE;
use ph_store::Commit;
use ph_wire::{Action, Fault, Row, Weight};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};

/// The peer that the copies come from, in the log.
const HOME: &str = "home";
/// The place of each copy in the log of the home, by the ID of the group.
pub(crate) const PLACES: &str = "reactor.group-place";
/// The operations of one answer of the home.
const PAGE: usize = 256;
/// The bytes of one answer, if it has more than one operation.
const PAGE_BYTES: usize = 1024 * 1024;

/// Asks the server with the groups.
#[async_trait::async_trait]
pub trait GroupHome: Send + Sync {
    /// Return when the copies of these groups have everything that the home
    /// had a moment ago. A group that the home does not have needs no copy.
    /// Without an answer of the home this must fail, because a group that
    /// nobody knows can also forbid something.
    async fn confirm(&self, groups: BTreeSet<String>) -> Result<()>;
    /// The same for all copies of this server, at the start of a request. The
    /// request can need no group, so a failure only shows in `is_fresh`.
    async fn renew(&self);
    /// Whether all copies are confirmed now.
    fn is_fresh(&self) -> bool;
}

/// What a server knows about a group of the home.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GroupPlace {
    /// Of the present state, or 0 if more operations can wait.
    #[serde(default)]
    pub revision: u64,
    /// The last place in the log of the home.
    pub through: u64,
    /// The operation there. A home with an earlier store can have another one,
    /// and then the copy needs everything again. An earlier version has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// How many operations the home sent since it began with the first one, or
    /// nothing if the copy was complete since then. A copy with others comes
    /// from another log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent: Option<usize>,
}
/// Operations of a group, in the order of the log of the home.
#[derive(Debug, Serialize, Deserialize)]
pub struct GroupPage {
    pub place: GroupPlace,
    pub rows: Vec<Row>,
    /// The accounts of the signers that the home verified.
    pub accounts: SubjectBindings,
}

impl Reactor {
    /// Take the groups from another server from now on. This server then
    /// refuses to make a group.
    pub fn take_groups_from(&self, home: Arc<dyn GroupHome>) -> Result<()> {
        let set = self.0.group_home.set(home);
        ensure!(set.is_ok(), "the groups have a home already");
        Ok(())
    }
    /// Whether the groups of this server are only copies.
    pub fn copies_groups(&self) -> bool {
        self.0.group_home.get().is_some()
    }
    /// False if somebody could have lost a right that this server still sees.
    pub fn groups_are_fresh(&self) -> bool {
        self.0.group_home.get().is_none_or(|home| home.is_fresh())
    }
    pub(crate) async fn renew_groups(&self) {
        if let Some(home) = self.0.group_home.get() {
            home.renew().await;
        }
    }
    pub(crate) async fn confirm_groups(&self, groups: BTreeSet<String>) -> Result<()> {
        let Some(home) = self.0.group_home.get() else {
            return Ok(());
        };
        if groups.is_empty() || !self.config().replay.auth_groups {
            return Ok(());
        }
        // The copy is a write of its own.
        Held::without(self, home.confirm(groups)).await
    }
    /// Before a job for this document: the groups that its decisions need.
    pub(crate) async fn confirm_named(&self, key: &DocumentKey, actions: &[Action]) -> Result<()> {
        if !self.copies_groups() {
            return Ok(());
        }
        let made = |action: &Action| {
            action.kind == "CREATE_DOCUMENT" && action.input["model"] == GROUP_DOCUMENT_TYPE
        };
        let (_, head) = self.head(key).await?;
        let is_group = |head: &Head| head.document.header.document_type == GROUP_DOCUMENT_TYPE;
        ensure!(
            !actions.iter().any(made) && !head.as_ref().is_some_and(is_group),
            group_elsewhere()
        );
        let mut groups: BTreeSet<String> = head
            .map(|head| head.groups.iter().cloned().collect())
            .unwrap_or_default();
        let new = actions.iter().flat_map(refusal::groups);
        groups.extend(new.map(|(_, group)| group.to_owned()));
        self.confirm_groups(groups).await
    }

    /// What this group has after `known`, or `None` if it is not here. Only for
    /// a server that applies the same permissions: the page has everything,
    /// whoever may read the group.
    pub async fn group_page(&self, id: &str, known: GroupPlace) -> Result<Option<GroupPage>> {
        let key = DocumentKey::main(id);
        let (revision, head) = self.head(&key).await?;
        let is_group = |head: &Head| head.document.header.document_type == GROUP_DOCUMENT_TYPE;
        let Some(head) = head.filter(is_group) else {
            return Ok(None);
        };
        let (same, through) = (known.revision == revision, known.through);
        let mut page = GroupPage {
            place: GroupPlace { revision, ..known },
            rows: vec![],
            accounts: Default::default(),
        };
        // An earlier version of the home had no operation at the place. It sent
        // each operation where a replay put it last, so the ones that are
        // missing can be there only as replays.
        let moved = through > 0 && page.place.operation.is_none();
        let first = || GroupPlace {
            revision,
            sent: Some(0),
            ..Default::default()
        };
        // The page begins with the operation that the copy has already.
        let mut last = page.place.operation.clone();
        let mut after = through - u64::from(last.is_some() && through > 0);
        if through == 0 {
            page.place = first();
        } else if same && moved {
            return Ok(Some(page));
        }
        let (mut bytes, mut ids) = (0, BTreeSet::new());
        'log: loop {
            let store = self.store();
            let most = if same && last.is_some() { 1 } else { PAGE + 1 };
            let events = store.document(id, &key.branch, after, most as u32);
            let events = events.await?;
            let done = events.len() <= PAGE;
            if let Some(last) = last.take() {
                let mut known = events.iter().take(1);
                if !known.any(|event| event.ordinal == through && event.operation_id == last) {
                    after = 0;
                    page.place = first();
                    continue;
                }
                if same {
                    return Ok(Some(page));
                }
            }
            for event in events {
                after = event.ordinal;
                if after == page.place.through {
                    continue;
                }
                // The copy finds the new places of old operations itself.
                let new = match moved {
                    true => !ids.contains(&event.operation_id),
                    false => !is_replay(&event),
                };
                if new {
                    let row = event_row(&event)?;
                    bytes += Weight::measure(&row)?.bytes();
                    let full = page.rows.len() == PAGE || bytes > PAGE_BYTES;
                    if full && !page.rows.is_empty() {
                        page.place.revision = 0;
                        if moved {
                            page.place.operation = None;
                        }
                        break 'log;
                    }
                    if let Some(account) = account(&event) {
                        let id = event.operation_id.clone();
                        page.accounts.insert(id, account.to_owned());
                    }
                    page.rows.push(row);
                    ids.insert(event.operation_id.clone());
                    page.place.sent = page.place.sent.map(|sent| sent + 1);
                }
                page.place.through = after;
                page.place.operation = Some(event.operation_id);
            }
            if done {
                break;
            }
        }
        let mut accounts = self.earlier_accounts(&key, Some(&head)).await?;
        accounts.retain(|id, _| ids.contains(id));
        page.accounts.extend(accounts);
        Ok(Some(page))
    }
    /// The place that the copy of this group has reached, for the first
    /// question after a start. The home can have changed since then. Without a
    /// place that this server can read, the copy takes everything again.
    pub async fn group_place(&self, id: &str) -> Result<GroupPlace> {
        let place = self.record::<GroupPlace>(PLACES, id).await;
        let place = place.map_or_else(
            |error| match damage(&error) {
                Some(damage) => {
                    self.leave_out(damage);
                    Ok(None)
                }
                None => Err(error),
            },
            |(_, place)| Ok(place),
        )?;
        Ok(GroupPlace {
            revision: 0,
            ..place.unwrap_or_default()
        })
    }

    /// Add a page of [`Reactor::group_page`] to the copy, and return the place
    /// for the next one. The home checked who signed it, also with credentials
    /// that ended since then, so nobody is asked again. The place comes after
    /// the operations, because the copy can get the same ones twice.
    ///
    /// A home from an earlier backup can lack operations of the copy. Then this
    /// removes the copy and returns `None`, and the next one begins with
    /// nothing.
    pub async fn copy_group(&self, id: &str, page: GroupPage) -> Result<Option<GroupPlace>> {
        let mut place = page.place;
        if !page.rows.is_empty() {
            self.add_to_copy(id, page.rows, page.accounts).await?;
        } else if place.sent.is_none() {
            return Ok(Some(place));
        }
        if place.revision != 0
            && let Some(sent) = place.sent.take()
            && self.count_operations(id).await? != sent
        {
            self.forget_copy(id).await?;
            return Ok(None);
        }
        if place.operation.is_some() {
            let mut batch = Commit::default();
            batch.put(PLACES, id, json!(place));
            self.store().commit(batch).await?;
        }
        Ok(Some(place))
    }
    async fn count_operations(&self, id: &str) -> Result<usize> {
        let (mut count, mut after) = (0, 0);
        loop {
            let events = self.store().document(id, "main", after, PAGE as u32);
            let events = events.await?;
            count += events.iter().filter(|event| !is_replay(event)).count();
            match events.last() {
                Some(event) if events.len() == PAGE => after = event.ordinal,
                _ => return Ok(count),
            }
        }
    }
    async fn forget_copy(&self, id: &str) -> Result<()> {
        tracing::warn!(
            "the copy of group {id} has other operations than its home, and starts again"
        );
        // Without the copy, its place would be wrong.
        let mut batch = Commit::default();
        batch.delete(PLACES, id);
        self.store().commit(batch).await?;
        self.forget_document(id, &[DocumentKey::main(id)]).await
    }
    async fn add_to_copy(&self, id: &str, rows: Vec<Row>, accounts: SubjectBindings) -> Result<()> {
        let key = DocumentKey::main(id);
        if self.head(&key).await?.1.is_none() {
            // The operations of a copy that `forget_copy` removed.
            while !self.store().is_purge_done(id).await? {
                ensure!(self.store().purge_rest().await?, over_limit());
            }
        }
        for row in &rows {
            row.check()?;
            ensure!(
                row.context.key() == key && row.context.document_type == GROUP_DOCUMENT_TYPE,
                "the home sent another document"
            );
        }
        let actions = rows.into_iter().map(|row| row.operation.action);
        let input = Input {
            key: key.clone(),
            actions: actions.collect(),
            bindings: accounts,
            source_peer: Some(HOME.to_owned()),
            document_type: Some(GROUP_DOCUMENT_TYPE.to_owned()),
            parents: vec![],
            successors: vec![],
            model_version: None,
            creation: None,
            submitter: None,
            arrived: None,
            head: None,
            import: false,
        };
        let handle = self.enqueue(vec![input], None).await?.pop();
        self.start(key);
        let handle = handle.ok_or_else(over_limit)?;
        handle.written().await?.ensure_success()
    }
    /// Whether this server has this document as the copy of a group.
    pub async fn is_group_copy(&self, id: &str) -> Result<bool> {
        if !self.copies_groups() {
            return Ok(false);
        }
        let (_, head) = self.head(&DocumentKey::main(id)).await?;
        Ok(head.is_some_and(|head| head.document.header.document_type == GROUP_DOCUMENT_TYPE))
    }
    /// The IDs of all groups in the store, also of deleted ones.
    pub async fn stored_groups(&self) -> Result<Vec<String>> {
        let (mut found, mut after) = (vec![], None);
        loop {
            let kind = Some(GROUP_DOCUMENT_TYPE);
            for key in self.documents("main", kind, &mut after).await? {
                found.push(DocumentKey::from_storage_key(&key)?.document_id);
            }
            if after.is_none() {
                return Ok(found);
            }
        }
    }
    /// The groups that the permissions of this group name.
    pub async fn named_groups(&self, id: &str) -> Result<BTreeSet<String>> {
        let head = self
            .record::<Head>(HEAD, &DocumentKey::main(id).storage_key())
            .await?;
        Ok(head
            .1
            .map(|head| head.groups.iter().cloned().collect())
            .unwrap_or_default())
    }
}

/// The refusal of a group on a server that only copies them.
pub fn group_elsewhere() -> Fault {
    Fault::BAD_USER_INPUT.because(
        "A group lives in the first object of this server. Send this request without a Drive-Id.",
    )
}
