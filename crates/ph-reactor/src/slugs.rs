//! Which document a slug names. Peers can use the same slug without knowing of
//! each other. As in TypeScript, the last document that claims it gets it, and
//! the first one keeps the text in its header. TypeScript counts the arrival.
//! Here the time of the claim counts, so that all peers agree.
use crate::{
    DocumentKey, HEAD, Reactor, SLUG, View,
    damage::{parse, unless_damaged},
    execution::Head,
};
use anyhow::{Result, ensure};
use ph_store::{Append, Commit, Stream};
use ph_wire::{Fault, HEADER, Operation, parse_millis};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The slug that leads to this document.
fn claimed(head: &Head) -> &str {
    let document = &head.document;
    match document.deleted() && !document.keep_slug {
        true => "",
        false => &document.header.slug,
    }
}
fn slug_key(slug: &str, key: &DocumentKey) -> String {
    DocumentKey::new(slug, &key.branch).storage_key()
}

impl View {
    /// The document that this reader means with an ID or a slug. If the record
    /// of the slug is damaged, somebody who may not see the document with this
    /// ID hears no more about it than about its other records.
    pub async fn resolve(&self, key: &DocumentKey) -> Result<DocumentKey> {
        let named = self.reactor.resolve(key).await;
        if let Err(error) = &named
            && crate::damage(error).is_some()
            && Box::pin(self.hides(key)).await
        {
            return Ok(key.clone());
        }
        named
    }
    /// Whether there is a document with this ID that the reader may not see.
    async fn hides(&self, key: &DocumentKey) -> bool {
        let head = self.reactor.latest(HEAD, &key.storage_key()).await;
        head.map_or(true, |head| head.value.is_some())
            && self.access(key).await.is_ok_and(|scopes| scopes.is_empty())
    }
}
impl Reactor {
    /// The document with this ID or slug. If one document has it as its ID and
    /// another one as its slug, nobody knows which one the caller wants.
    pub async fn resolve(&self, key: &DocumentKey) -> Result<DocumentKey> {
        key.validate()?;
        let name = key.storage_key();
        let slug = self.latest(SLUG, &name).await?;
        let id = slug
            .value
            .map(|value| parse::<String>(SLUG, &name, slug.revision, value));
        let id = id.transpose()?;
        let Some(id) = id.filter(|id| *id != key.document_id) else {
            return Ok(key.clone());
        };
        // Only a slug needs the state, because most callers have an ID.
        let head = self.latest(HEAD, &name).await?;
        if let Some(value) = head.value {
            let head: Head = parse(HEAD, &name, head.revision, value)?;
            ensure!(
                head.document.deleted() || !head.document.ready(),
                Fault::AMBIGUOUS_IDENTIFIER.because(format!(
                    "\"{}\" is the ID of one document and the slug of another one. Use the ID of the other one, or give it another slug",
                    key.document_id
                ))
            );
        }
        Ok(DocumentKey::new(id, &key.branch))
    }

    /// Move the slug to a document that takes it with one of these new rows.
    /// Only a client can choose another slug, so it gets none that is taken. A
    /// document of a peer has its slug already.
    pub(crate) async fn claim_slug<'a>(
        &self,
        key: &DocumentKey,
        previous: Option<&Head>,
        current: &Head,
        mut rows: impl Iterator<Item = &'a Operation>,
        client: bool,
        batch: &mut Commit,
    ) -> Result<()> {
        let slug = claimed(current);
        let takes = !slug.is_empty()
            && rows.any(|op| {
                op.denied_reason.is_none()
                    && op.error.is_none()
                    && match op.action.kind.as_str() {
                        "CREATE_DOCUMENT" => true,
                        "SET_SLUG" => op.action.input["slug"] == slug,
                        _ => false,
                    }
            });
        if !takes && previous.map_or("", claimed) == slug {
            return Ok(());
        }
        // An ID always leads to its own document.
        if takes && client && (slug != key.document_id || previous.is_none()) {
            self.refuse_taken(key, slug, batch).await?;
        }
        self.settle_slug(key, previous, current, false, batch).await
    }
    async fn refuse_taken(&self, key: &DocumentKey, slug: &str, batch: &mut Commit) -> Result<()> {
        let name = slug_key(slug, key);
        // An earlier document of the same job can take the slug or release it.
        let mut changes = batch.changes.iter().rev();
        let holder = match changes.find(|(space, key, _)| space == SLUG && *key == name) {
            Some((_, _, value)) => value.clone().map(serde_json::from_value).transpose()?,
            None => self.record::<String>(SLUG, &name).await?.1,
        };
        if let Some(id) = holder.filter(|id| *id != key.document_id) {
            let holder = DocumentKey::new(id, &key.branch);
            let head = self.head(&holder).await?.1;
            ensure!(
                head.is_some_and(|head| claimed(&head) != slug),
                slug_taken(slug)
            );
        }
        if slug != key.document_id {
            let document = self.store().get(HEAD, &name).await?;
            ensure!(document.value.is_none(), slug_taken(slug));
            batch.guard(HEAD, &name, document.revision);
        }
        Ok(())
    }
    /// The same after a replay, also if the document did not change its slug.
    /// With `repairs`, every document that claims a slug comes here.
    pub(crate) async fn settle_slug(
        &self,
        key: &DocumentKey,
        previous: Option<&Head>,
        current: &Head,
        repairs: bool,
        batch: &mut Commit,
    ) -> Result<()> {
        let (before, after) = (previous.map_or("", claimed), claimed(current));
        if before != after && !before.is_empty() {
            let slug = slug_key(before, key);
            let (revision, holder) = self.record::<String>(SLUG, &slug).await?;
            if holder.as_ref() == Some(&key.document_id) {
                batch.guard(SLUG, &slug, revision).delete(SLUG, slug);
            }
        }
        if after.is_empty() {
            return Ok(());
        }
        let slug = slug_key(after, key);
        let (record, damaged) = unless_damaged(self.store().get(SLUG, &slug).await)?;
        if damaged && !repairs {
            // Nobody can tell who had it. A rebuild compares all claims.
            return Ok(());
        }
        let (revision, holder) = (record.revision, record.value);
        let holder: Option<String> = holder.map(serde_json::from_value).transpose()?;
        if holder.as_ref() == Some(&key.document_id) {
            return Ok(());
        }
        // An ID leads to its document also without this record.
        if let Some(holder) = holder.filter(|id| id != after) {
            let holder = DocumentKey::new(holder, &key.branch);
            // A damaged holder loses it, and compares both claims when somebody
            // rebuilds it.
            if let Some(head) = self.sound_head(&holder).await?.1
                && claimed(&head) == after
                && (after == key.document_id
                    || self.claim(&holder, &head, &[]).await?
                        > self.claim(key, current, &batch.appends).await?)
            {
                return Ok(());
            }
        }
        batch
            .guard(SLUG, &slug, revision)
            .put(SLUG, slug, json!(key.document_id));
        Ok(())
    }
    /// When the document took its slug, and its ID for two at the same time. A
    /// denied operation took nothing, and its last copy in the log decides.
    /// `new` has the operations that the store does not have yet.
    async fn claim(&self, key: &DocumentKey, head: &Head, new: &[Append]) -> Result<(i64, String)> {
        let header = &head.document.header;
        let mut claims = BTreeMap::new();
        let mut see = |payload: &Value| {
            let operation = &payload["operation"];
            let action = &operation["action"];
            if action["type"] == "SET_SLUG" && action["input"]["slug"] == header.slug.as_str() {
                let time = action["timestampUtcMs"].as_str().unwrap_or_default();
                let accepted = operation["deniedReason"].is_null() && operation["error"].is_null();
                let time = accepted.then(|| parse_millis(time)).transpose()?;
                claims.insert(action["id"].to_string(), time);
            }
            anyhow::Ok(())
        };
        let stream = Stream::new(&key.document_id, &key.branch, HEADER);
        let mut from = 0;
        loop {
            let rows = self.store().stream(&stream, from, 512).await?;
            let Some(last) = rows.last() else {
                break;
            };
            from = last.index + 1;
            for row in &rows {
                see(&row.payload)?;
            }
        }
        for row in new.iter().filter(|row| row.stream == stream) {
            see(&row.payload)?;
        }
        let created = parse_millis(&header.created_at_utc_iso)?;
        let last = claims.into_values().flatten().fold(created, i64::max);
        Ok((last, key.document_id.clone()))
    }
}
pub(crate) fn slug_taken(slug: &str) -> Fault {
    Fault::DOCUMENT_SLUG_ALREADY_EXISTS.because(format!(
        "Another document has the slug or the ID \"{slug}\". Choose another slug"
    ))
}
