//! Per-stream operation cursors used by the read client, browser RPC and
//! GraphQL. Storage ordinals are private to a replica, even after rejoin.
use crate::{
    DocumentKey, Operation, OperationFilter, View, event_row,
    view::{Selection, may_send, pause},
};
use anyhow::{Context, Result, ensure};
use ph_history::merged_order;
use ph_store::{Store, Stream};
use ph_wire::Fault;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Debug)]
pub struct OperationPage {
    pub items: Vec<Operation>,
    pub next_cursor: Option<String>,
    pub has_previous: bool,
}

/// Operations from the newest one back.
#[derive(Clone, Debug, Default)]
pub struct Recent {
    pub items: Vec<Operation>,
    /// Where the next page starts. None after the oldest operation.
    pub older: Option<Older>,
}
/// A place in the history of one document. For each scope, the operations
/// below this index are not read yet.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Older(BTreeMap<String, u64>);

/// Operations of one scope from the newest one back.
#[derive(Clone, Debug, Default)]
pub struct ScopePage {
    pub items: Vec<Operation>,
    /// Read the next page below this index. None after the oldest operation.
    pub below: Option<u32>,
}

/// One scope while a page is read from its end.
struct Backwards {
    stream: Stream,
    /// The rows below this index are not read.
    unread: u64,
    /// The rows from this index on are superseded by a later one.
    live: u64,
    found: VecDeque<Operation>,
}
impl Backwards {
    fn new(key: &DocumentKey, scope: &str, end: u64) -> Self {
        Self {
            stream: Stream::new(&key.document_id, &key.branch, scope),
            unread: end,
            live: end,
            found: VecDeque::new(),
        }
    }
    /// Read until there is an operation, or none is left. `wanted` is how many
    /// the caller still needs.
    async fn fill(
        &mut self,
        store: &dyn Store,
        visible: &BTreeSet<String>,
        wanted: usize,
    ) -> Result<()> {
        while self.found.is_empty() && self.unread > 0 {
            let size = self.unread.min(wanted.max(16) as u64);
            let from = self.unread - size;
            let rows = store.stream(&self.stream, from, size as u32).await?;
            for event in rows.iter().rev() {
                let op = event_row(event)?.operation;
                if event.index >= self.live {
                    continue;
                }
                self.live = event.index.saturating_sub(op.skip.into());
                if may_send(visible, &op) {
                    self.found.push_back(op);
                }
            }
            self.unread = from.min(self.live);
        }
        Ok(())
    }
    /// The next page starts below this index.
    fn end(&self) -> u64 {
        let next = self.found.front().map(|op| u64::from(op.index) + 1);
        next.unwrap_or(self.unread)
    }
}

fn offset(value: &str) -> Result<u32> {
    if value.is_empty() {
        return Ok(0);
    }
    value
        .parse()
        .context(Fault::BAD_USER_INPUT.because("invalid operation cursor"))
}

impl View {
    /// Each scope advances independently. A sparse action filter resumes at
    /// the physical index after its last match, never at a result row count.
    pub async fn operation_page(
        &self,
        key: &DocumentKey,
        filter: &OperationFilter,
        cursor: &str,
        limit: Option<u32>,
    ) -> Result<OperationPage> {
        ensure!(
            cursor.len() <= 4096,
            Fault::BAD_USER_INPUT.because("oversized cursor")
        );
        ensure!(
            limit.is_none_or(|n| (1..=10000).contains(&n)),
            Fault::BAD_USER_INPUT.because("invalid page size")
        );
        let composite = cursor
            .strip_prefix("c:")
            .map(serde_json::from_str::<BTreeMap<String, String>>)
            .transpose()
            .context(Fault::BAD_USER_INPUT.because("invalid composite cursor"))?;
        let start = if composite.is_some() {
            0
        } else {
            offset(cursor)?
        };
        let key = self.reactor.resolve(key).await?;
        let mut scopes = BTreeMap::new();
        // Where a scope goes on if the page has no room for the rest of it.
        let mut cut = BTreeMap::new();
        // Determine which streams participate before applying action and time
        // filters. A cursor can only narrow a previously authorized view.
        let visible = self.access(&key).await?;
        if let Some(head) = self.reactor.head(&key).await?.1 {
            for scope in head.document.revisions.keys() {
                if !visible.contains(scope)
                    || filter.scopes.as_ref().is_some_and(|s| !s.contains(scope))
                {
                    continue;
                }
                let position = if let Some(parts) = &composite {
                    let Some(v) = parts.get(scope) else { continue };
                    offset(v)?
                } else {
                    start
                };
                scopes.insert(scope.clone(), (position, Vec::new()));
            }
        }
        let multi = composite.is_some() || scopes.len() > 1;
        if filter.effective {
            for row in self.operations(&key, filter).await? {
                let op = row.operation;
                if let Some((start, stream)) = scopes.get_mut(&op.action.scope)
                    && op.index >= *start
                {
                    stream.push(op);
                }
            }
        } else {
            // Read each stream from its position, and only as far as needed
            // to know whether another page follows.
            let selection = Selection::new(filter)?;
            let wanted = limit.map_or(usize::MAX, |limit| limit as usize + 1);
            let mut filling = self.reactor.filling();
            for (scope, (start, found)) in &mut scopes {
                let stream = Stream::new(&key.document_id, &key.branch, scope);
                let start = (*start).max(filter.since_revision.unwrap_or_default());
                if !cut.is_empty() {
                    cut.insert(scope.clone(), start);
                    continue;
                }
                let mut next = u64::from(start);
                'scope: while found.len() < wanted {
                    let size = filling.step((wanted - found.len()).clamp(64, 1024)) as u32;
                    let events = self.reactor.store().stream(&stream, next, size).await?;
                    for event in &events {
                        next = event.index + 1;
                        let op = event_row(event)?.operation;
                        if may_send(&visible, &op) && selection.contains(&op)? {
                            if !filling.takes(&op)? {
                                cut.insert(scope.clone(), op.index);
                                break 'scope;
                            }
                            found.push(op);
                        }
                    }
                    if events.len() < size as usize {
                        break;
                    }
                    pause().await;
                }
            }
        }
        let mut active = BTreeMap::new();
        let mut items = Vec::new();
        for (scope, (_, mut ops)) in scopes {
            ops.sort_by_key(|op| op.index);
            if let Some(limit) = limit.map(|n| n as usize)
                && ops.len() > limit
            {
                ops.truncate(limit);
                let last = ops.last().context("missing operation")?.index;
                active.insert(
                    scope,
                    last.checked_add(1)
                        .context("operation cursor overflow")?
                        .to_string(),
                );
            } else if let Some(index) = cut.get(&scope) {
                active.insert(scope, index.to_string());
            }
            items.extend(ops);
        }
        items.sort_by_key(|op| op.index);
        let next_cursor = if active.is_empty() {
            None
        } else if multi {
            Some(format!("c:{}", serde_json::to_string(&active)?))
        } else {
            active.into_values().next()
        };
        Ok(OperationPage {
            items,
            next_cursor,
            has_previous: !matches!(cursor, "" | "0"),
        })
    }

    /// The newest operations first, without the ones that a later operation
    /// replaced. A page reads about as many rows as it returns, also in a long
    /// history. The rows have the results of the time when they were stored.
    pub async fn recent_operations(
        &self,
        key: &DocumentKey,
        older: Option<&Older>,
        limit: usize,
    ) -> Result<Recent> {
        ensure!((1..=1000).contains(&limit), "invalid page size");
        let key = self.reactor.resolve(key).await?;
        let visible = self.access(&key).await?;
        let Some(head) = self.reactor.head(&key).await?.1 else {
            return Ok(Recent::default());
        };
        let mut scopes = vec![];
        for (scope, length) in &head.document.revisions {
            let end = match older {
                Some(Older(places)) => places.get(scope).copied().unwrap_or_default(),
                None => u64::from(*length),
            };
            if visible.contains(scope) && end > 0 {
                scopes.push(Backwards::new(&key, scope, end));
            }
        }
        let mut items: Vec<Operation> = vec![];
        while items.len() < limit {
            for scope in &mut scopes {
                let store = self.reactor.store();
                let wanted = limit - items.len();
                scope.fill(store.as_ref(), &visible, wanted).await?;
            }
            let newest = scopes
                .iter_mut()
                .filter(|scope| !scope.found.is_empty())
                .max_by(|a, b| merged_order(&a.found[0], &b.found[0]));
            let Some(scope) = newest else { break };
            items.extend(scope.found.pop_front());
        }
        let places = scopes.into_iter().map(|scope| {
            let end = scope.end();
            (scope.stream.scope, end)
        });
        let places: BTreeMap<_, _> = places.filter(|(_, end)| *end > 0).collect();
        Ok(Recent {
            items,
            older: (!places.is_empty()).then_some(Older(places)),
        })
    }
    /// The effective operations of one scope below this index, or from its
    /// newest one. A caller that knows where a page starts reads only that
    /// page, also deep in a long history.
    pub async fn scope_operations(
        &self,
        key: &DocumentKey,
        scope: &str,
        below: Option<u32>,
        limit: usize,
    ) -> Result<ScopePage> {
        ensure!((1..=1000).contains(&limit), "invalid page size");
        let key = self.reactor.resolve(key).await?;
        let visible = self.access(&key).await?;
        let Some(head) = self.reactor.head(&key).await?.1 else {
            return Ok(ScopePage::default());
        };
        let length = head.document.revisions.get(scope).copied();
        let length = length.filter(|_| visible.contains(scope));
        let end = length.unwrap_or_default().min(below.unwrap_or(u32::MAX));
        let mut rows = Backwards::new(&key, scope, end.into());
        let mut items = vec![];
        while items.len() < limit {
            let store = self.reactor.store();
            let wanted = limit - items.len();
            rows.fill(store.as_ref(), &visible, wanted).await?;
            let Some(op) = rows.found.pop_front() else {
                break;
            };
            items.push(op);
        }
        let below = u32::try_from(rows.end())?;
        Ok(ScopePage {
            items,
            below: (below > 0).then_some(below),
        })
    }
}
