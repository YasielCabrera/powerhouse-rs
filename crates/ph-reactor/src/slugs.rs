//! Which document a slug names. Peers can use the same slug without knowing of
//! each other. As in TypeScript, the last document that claims it gets it, and
//! the first one keeps the text in its header. TypeScript counts the arrival.
//! Here the time of the claim counts, so that all peers agree.
use crate::{DocumentKey, HEAD, Reactor, SLUG, execution::Head};
use anyhow::{Result, ensure};
use ph_store::{Append, Commit, Stream};
use ph_wire::{Action, Fault, HEADER, parse_millis};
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

impl Reactor {
    /// The document with this ID or slug. If one document has it as its ID and
    /// another one as its slug, nobody knows which one the caller wants.
    pub async fn resolve(&self, key: &DocumentKey) -> Result<DocumentKey> {
        key.validate()?;
        let name = key.storage_key();
        let (head, slug) = futures::try_join!(self.latest(HEAD, &name), self.latest(SLUG, &name))?;
        let id: Option<String> = slug.value.map(serde_json::from_value).transpose()?;
        let Some(id) = id.filter(|id| *id != key.document_id) else {
            return Ok(key.clone());
        };
        if let Some(head) = head.value {
            let head: Head = serde_json::from_value(head)?;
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

    /// Move the slug to a document that takes it now.
    pub(crate) async fn claim_slug(
        &self,
        key: &DocumentKey,
        previous: Option<&Head>,
        current: &Head,
        batch: &mut Commit,
    ) -> Result<()> {
        if previous.map_or("", claimed) == claimed(current) {
            return Ok(());
        }
        self.settle_slug(key, previous, current, batch).await
    }
    /// The same after a replay, also if the document did not change its slug.
    pub(crate) async fn settle_slug(
        &self,
        key: &DocumentKey,
        previous: Option<&Head>,
        current: &Head,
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
        let (revision, holder) = self.record::<String>(SLUG, &slug).await?;
        if holder.as_ref() == Some(&key.document_id) {
            return Ok(());
        }
        // An ID leads to its document also without this record.
        if let Some(holder) = holder.filter(|id| id != after) {
            let holder = DocumentKey::new(holder, &key.branch);
            if let (_, Some(head)) = self.head(&holder).await?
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
    /// When the document took its slug, and its ID for two at the same time.
    /// `new` has the operations that the store does not have yet.
    async fn claim(&self, key: &DocumentKey, head: &Head, new: &[Append]) -> Result<(i64, String)> {
        let header = &head.document.header;
        let mut at = parse_millis(&header.created_at_utc_iso)?;
        let mut see = |payload: &Value| {
            let action = &payload["operation"]["action"];
            if action["type"] == "SET_SLUG" && action["input"]["slug"] == header.slug.as_str() {
                let time = action["timestampUtcMs"].as_str().unwrap_or_default();
                at = at.max(parse_millis(time)?);
            }
            anyhow::Ok(())
        };
        let stream = Stream::new(&key.document_id, &key.branch, HEADER);
        for row in new.iter().filter(|row| row.stream == stream) {
            see(&row.payload)?;
        }
        let mut from = 0;
        loop {
            let rows = self.store().stream(&stream, from, 512).await?;
            let Some(last) = rows.last() else {
                return Ok((at, key.document_id.clone()));
            };
            from = last.index + 1;
            for row in &rows {
                see(&row.payload)?;
            }
        }
    }

    /// Refuse a slug of another document. Only a client can choose another one.
    /// A document of a peer has its slug already.
    pub(crate) async fn refuse_taken_slugs(
        &self,
        key: &DocumentKey,
        actions: &[Action],
    ) -> Result<()> {
        let mut wanted = BTreeMap::new();
        for action in actions {
            if !matches!(action.kind.as_str(), "CREATE_DOCUMENT" | "SET_SLUG") {
                continue;
            }
            let target = action.write_key(key);
            let slug = action.input["slug"].as_str().unwrap_or_default();
            if slug == target.document_id || ph_wire::validate_name(slug).is_err() {
                continue;
            }
            let name = slug_key(slug, &target);
            let (_, holder) = self.record::<String>(SLUG, &name).await?;
            let other = holder.is_some_and(|id| id != target.document_id)
                || self.latest(HEAD, &name).await?.value.is_some()
                || wanted
                    .insert(name, target.document_id.clone())
                    .is_some_and(|id| id != target.document_id);
            ensure!(!other, slug_taken(slug));
        }
        Ok(())
    }
}
pub(crate) fn slug_taken(slug: &str) -> Fault {
    Fault::DOCUMENT_SLUG_ALREADY_EXISTS.because(format!(
        "Another document has the slug or the ID \"{slug}\". Choose another slug"
    ))
}
