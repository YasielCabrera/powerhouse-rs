use crate::{CancellationToken, Change, Client, Document, DocumentKey, Event, View};
use anyhow::Result;
use futures::Stream;
use ph_reactor::unless_closed;
use std::pin::Pin;
use tokio::sync::broadcast::error::RecvError;

/// One step of a subscription.
#[derive(Debug, Clone)]
pub enum Update {
    /// A document changed.
    Changed {
        /// What happened.
        change: Change,
        /// The document after the change.
        document: Box<Document>,
        /// The other document of a relationship.
        related: Option<String>,
    },
    /// A previously visible item has been purged, deleted or revoked.
    Removed(DocumentKey),
    /// The bounded event stream was overtaken. Fetch a new snapshot.
    Resync,
}
/// A stream of updates.
pub type Subscription = Pin<Box<dyn Stream<Item = Result<Update>> + Send>>;

impl Client {
    /// Follow one document, or all of them, as the owner of the store.
    pub fn watch(&self, key: Option<DocumentKey>, cancel: CancellationToken) -> Subscription {
        subscribe(self.read(), key, cancel)
    }
}
/// As [`Client::watch`], with the permissions of a view.
pub fn subscribe(view: View, key: Option<DocumentKey>, cancel: CancellationToken) -> Subscription {
    let mut events = view.reactor().subscribe();
    Box::pin(async_stream::try_stream! {
        let mut seen=std::collections::BTreeSet::new();
        let initial=match &key{Some(k)=>view.get(k).await?,None=>None};
        if let Some(doc)=initial{
            seen.insert(doc.key());
            yield Update::Changed{change:Change::Created,document:Box::new(doc),related:None};
        }
        loop {
            let message=tokio::select!{
                biased;
                _=cancel.cancelled()=>break,
                event=events.recv()=>event,
            };
            match message {
                Err(RecvError::Closed)=>break,
                Err(RecvError::Lagged(_))|Ok(Event::Missed)=>{seen.clear();yield Update::Resync;},
                Ok(Event::Document{key:k,change,related}) if key.as_ref().is_none_or(|wanted|wanted==&k)=>{
                    if let Some(doc)=unless_closed(view.get(&k).await)?.flatten() {
                        let related=match related {
                            Some(id) if unless_closed(view.get(&DocumentKey::new(&id,&k.branch)).await)?.flatten().is_some()=>Some(id),
                            _=>None,
                        };
                        seen.insert(k);
                        yield Update::Changed{change,document:Box::new(doc),related};
                    } else if seen.remove(&k) {yield Update::Removed(k);}
                },
                Ok(Event::Purged{id,..})=>{
                    let matching:Vec<_>=seen.iter().filter(|k|k.document_id==id).cloned().collect();
                    for k in matching{seen.remove(&k);yield Update::Removed(k);}
                },
                _=>()
            }
        }
    })
}
