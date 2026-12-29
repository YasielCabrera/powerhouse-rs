//! Groups whose home is another server. This one keeps a copy of those that its
//! documents name, because each decision about a document needs their members
//! and their history. Only [`GroupHome`] changes the copies.
use crate::{
    DocumentKey, HEAD, Reactor, SubjectBindings, admission::Input, execution::Head, loads::Held,
    over_limit, refusal,
};
use anyhow::{Result, ensure};
use ph_policy::GROUP_DOCUMENT_TYPE;
use ph_wire::{Action, Coordinates, Fault, Row, Weight};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// The peer that the copies come from, in the log.
const HOME: &str = "home";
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
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct GroupPlace {
    /// Of the present state, or 0 if more operations wait.
    pub revision: u64,
    /// The last place in the log of the home.
    pub through: u64,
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
        let mut place = GroupPlace { revision, ..known };
        if known.revision == revision {
            return Ok(Some(GroupPage {
                place,
                rows: vec![],
                accounts: Default::default(),
            }));
        }
        let mut log = self.log(&key, Some(&head)).await?;
        // A late operation moves others behind it, and only their last place
        // counts.
        let mut places = BTreeMap::new();
        for (scope, ordinals) in &log.ordinals {
            for (operation, ordinal) in log.history.stream(scope).iter().zip(ordinals) {
                places.insert(&operation.id, (*ordinal, scope, operation));
            }
        }
        let mut new: Vec<_> = places
            .into_values()
            .filter(|(ordinal, ..)| *ordinal > known.through)
            .collect();
        new.sort_by_key(|(ordinal, ..)| *ordinal);
        let all = new.len();
        let mut rows = vec![];
        let mut bytes = 0;
        for (ordinal, scope, operation) in new {
            let row = Row {
                context: Coordinates {
                    document_id: id.to_owned(),
                    branch: key.branch.clone(),
                    scope: scope.clone(),
                    ordinal,
                    document_type: GROUP_DOCUMENT_TYPE.to_owned(),
                },
                operation: operation.clone(),
            };
            bytes += Weight::measure(&row)?.bytes();
            if rows.len() == PAGE || (!rows.is_empty() && bytes > PAGE_BYTES) {
                break;
            }
            place.through = ordinal;
            rows.push(row);
        }
        if rows.len() < all {
            place.revision = 0;
        }
        let ids: BTreeSet<_> = rows.iter().map(|row| &row.operation.id).collect();
        log.accounts.retain(|id, _| ids.contains(id));
        Ok(Some(GroupPage {
            place,
            rows,
            accounts: log.accounts,
        }))
    }

    /// Add a page of [`Reactor::group_page`] to the copy. The home checked who
    /// signed it, also with credentials that ended since then, so nobody is
    /// asked again.
    pub async fn copy_group(&self, id: &str, page: GroupPage) -> Result<()> {
        if page.rows.is_empty() {
            return Ok(());
        }
        let key = DocumentKey::main(id);
        for row in &page.rows {
            row.check()?;
            ensure!(
                row.context.key() == key && row.context.document_type == GROUP_DOCUMENT_TYPE,
                "the home sent another document"
            );
        }
        let actions = page.rows.into_iter().map(|row| row.operation.action);
        let input = Input {
            key: key.clone(),
            actions: actions.collect(),
            bindings: page.accounts,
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
