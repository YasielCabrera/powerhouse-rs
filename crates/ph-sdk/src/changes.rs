//! The event-only subscription used by Powerhouse read clients. Unlike
//! `Client::watch` this has no initial value. Subscribe before loading a page.
use crate::{Change, Client, Document, DocumentKey, Event, Reactor, View};
use anyhow::Result;
use futures::{Stream, StreamExt};
use ph_reactor::unless_closed;
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::pin::Pin;
use tokio::sync::broadcast::error::RecvError;

/// Which changes to follow. An empty field permits all.
#[derive(Default, Clone, Debug, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ChangeSearch {
    /// The document type.
    #[serde(rename = "type")]
    pub document_type: Option<String>,
    /// Only children of this document.
    pub parent_id: Option<String>,
    /// Only these document IDs.
    pub ids: Option<Vec<String>>,
    /// Only these slugs.
    pub slugs: Option<Vec<String>>,
    /// The branch.
    pub branch: Option<String>,
    /// Only these scopes.
    pub scopes: Option<Vec<String>>,
    /// Fill the `relationships` of each changed document with those that the
    /// reader may see. That reads a record of each linked document, so a change
    /// of a large drive costs much. A client cannot ask for it.
    #[serde(skip)]
    pub relationships: bool,
}

impl ChangeSearch {
    /// Read the filters of a GraphQL subscription.
    pub fn from_filters(search: &Value, view: &Value) -> Result<Self> {
        anyhow::ensure!(
            view["revision"].is_null(),
            "a live subscription cannot select a historical revision"
        );
        let mut filter: Self = if search.is_null() {
            Self::default()
        } else {
            serde_json::from_value(search.clone())?
        };
        filter.scopes = serde_json::from_value(view["scopes"].clone())?;
        filter.branch = serde_json::from_value(view["branch"].clone())?;
        Ok(filter)
    }

    fn matches_id(&self, id: &str) -> bool {
        self.ids
            .as_ref()
            .is_none_or(|ids| ids.iter().any(|s| s == id))
    }
    fn matches(&self, doc: &Document) -> bool {
        self.matches_id(&doc.header.id)
            && self
                .document_type
                .as_ref()
                .is_none_or(|ty| ty == &doc.header.document_type)
            && self
                .slugs
                .as_ref()
                .is_none_or(|slugs| slugs.contains(&doc.header.slug))
    }
}

/// The relationship that a change is about.
#[derive(Default, Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeContext {
    /// The parent document.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// The child document.
    pub child_id: String,
    /// Whether the child was erased and not only deleted.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub purged: bool,
}

/// One change of documents.
#[derive(Clone, Debug)]
pub struct DocumentChange {
    /// What happened.
    pub kind: Change,
    /// The documents after the change. They have their `relationships` only if
    /// the search asks for them, and never their `folders`.
    pub documents: Vec<Document>,
    /// The relationship, if the change is about one.
    pub context: Option<ChangeContext>,
}

impl DocumentChange {
    /// Serialize the public IReactorReadClient event, distinct from the
    /// GraphQL enum and flattened document representation.
    pub fn as_ph_event(&self) -> Value {
        let kind = match self.kind {
            Change::Created => "created",
            Change::Updated => "updated",
            Change::Deleted => "deleted",
            Change::ChildAdded => "child_added",
            Change::ChildRemoved => "child_removed",
            Change::ParentAdded => "parent_added",
            Change::ParentRemoved => "parent_removed",
        };
        let mut value = json!({
            "type":kind,
            "documents":self.documents.iter().map(Document::as_ph_document).collect::<Vec<_>>(),
        });
        if let Some(context) = &self.context {
            value["context"] = json!(context);
        }
        value
    }
    fn removed(child_id: String, purged: bool) -> Self {
        Self {
            kind: Change::Deleted,
            documents: vec![],
            context: Some(ChangeContext {
                child_id,
                purged,
                ..Default::default()
            }),
        }
    }
}

/// A stream of changes. It ends when you drop it.
pub type ChangeFeed = Pin<Box<dyn Stream<Item = Result<DocumentChange>> + Send>>;

impl Client {
    /// Dropping the stream unsubscribes. A runner that falls behind must
    /// resubscribe and reload its selection after a lag error.
    pub fn changes(&self, search: ChangeSearch) -> ChangeFeed {
        document_changes(self.read(), search)
    }
}

/// Turn one event of the Reactor into a change, if the search and the view
/// permit it.
pub async fn project_change(
    view: &View,
    search: &ChangeSearch,
    event: Event,
) -> Result<Option<DocumentChange>> {
    let Event::Document {
        key,
        change,
        related,
    } = event
    else {
        if let Event::Purged {
            id,
            document_type,
            applied_deletion: true,
            audience,
        } = event
            && search.matches_id(&id)
            && search
                .document_type
                .as_ref()
                .is_none_or(|ty| ty == &document_type)
            && view.hears_of(audience.as_ref())
        {
            return Ok(Some(DocumentChange::removed(id, true)));
        }
        return Ok(None);
    };
    if key.branch != search.branch.as_deref().unwrap_or("main") {
        return Ok(None);
    }
    // A closed group hides the documents that name it, and never ends the feed.
    let outline = async |key: &DocumentKey, scopes: Option<&[String]>, deleted: bool| {
        let doc = view.outline_scopes(key, scopes, deleted).await;
        anyhow::Ok(unless_closed(doc)?.flatten())
    };
    if let Some(child_id) = related {
        // The Reactor emits both perspectives of an edge. The read client
        // delivers one parent event and applies the search to the child.
        if !matches!(change, Change::ChildAdded | Change::ChildRemoved)
            || search
                .parent_id
                .as_ref()
                .is_some_and(|id| id != &key.document_id)
            || !search.matches_id(&child_id)
            || outline(&key, None, true).await?.is_none()
        {
            return Ok(None);
        }
        let child = DocumentKey::new(&child_id, &key.branch);
        let child = outline(&child, None, true).await?;
        if !child.is_some_and(|doc| search.matches(&doc)) {
            return Ok(None);
        }
        return Ok(Some(DocumentChange {
            kind: change,
            documents: vec![],
            context: Some(ChangeContext {
                parent_id: Some(key.document_id),
                child_id,
                purged: false,
            }),
        }));
    }
    if !search.matches_id(&key.document_id) {
        return Ok(None);
    }
    let scopes = search.scopes.as_deref();
    let Some(mut doc) = outline(&key, scopes, true).await? else {
        return Ok(None);
    };
    if !search.matches(&doc) {
        return Ok(None);
    }
    if let Some(parent) = &search.parent_id {
        let parent = DocumentKey::new(parent, &key.branch);
        let sources = view.sources(&key, None).await?;
        let mut parents = sources
            .iter()
            .filter(|r| ph_reactor::is_child(&r.relationship_type));
        if !parents.any(|r| r.source_id == parent.document_id)
            || outline(&parent, None, false).await?.is_none()
        {
            return Ok(None);
        }
    }
    if change == Change::Deleted {
        return Ok(Some(DocumentChange::removed(key.document_id, false)));
    }
    if doc.deleted() {
        return Ok(None);
    }
    if doc.is_apart() {
        // The nodes of a document-drive are not in its outline.
        let complete = view.bare_scopes(&key, scopes, false).await;
        let Some(complete) = unless_closed(complete)?.flatten() else {
            return Ok(None);
        };
        doc = complete;
    }
    if search.relationships {
        let edges = view.edges(&key, false, None).await;
        doc.relationships = unless_closed(edges)?.unwrap_or_default();
    }
    Ok(Some(DocumentChange {
        kind: change,
        documents: vec![doc],
        context: None,
    }))
}

/// The events of a [`ChangeFeed`] before the store is read for them, with
/// [`project_change`]. Who follows several feeds can so read for one at a time.
pub fn change_events(reactor: &Reactor) -> impl Stream<Item = Result<Event>> + Send + use<> {
    let rx = reactor.subscribe();
    futures::stream::unfold(rx, async |mut rx| {
        let event = match rx.recv().await {
            Err(RecvError::Closed) => return None,
            Err(RecvError::Lagged(_)) | Ok(Event::Missed) => Err(Fault::lagged().into()),
            Ok(event) => Ok(event),
        };
        Some((event, rx))
    })
}

/// Resolve access at delivery time, after any intervening permission change.
/// Order is the local commit notification order. A lag is never a silent gap.
pub fn document_changes(view: View, search: ChangeSearch) -> ChangeFeed {
    let mut events = Box::pin(change_events(view.reactor()));
    Box::pin(async_stream::try_stream! {
        while let Some(event) = events.next().await {
            if let Some(change) = project_change(&view, &search, event?).await? {
                yield change;
            }
        }
    })
}
