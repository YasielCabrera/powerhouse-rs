use crate::{
    Backend, Changes, DocumentKey, Error, Failure, Filter, Request, Result, Router, Value, cap,
    client::DOCUMENT, json,
};
use anyhow::{Context, ensure};
use futures::{Stream, StreamExt, stream};
use lru::LruCache;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

const PREFIX: &str = "router:v1:";
const MAX_RETRY: Duration = Duration::from_secs(30);
/// Where the next page of one backend starts.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cursor {
    /// The name of the backend.
    pub backend: String,
    /// The cursor of that backend.
    pub cursor: String,
}
/// Make one cursor from the cursors of several backends.
pub fn encode_cursor(items: &[Cursor]) -> Result<String> {
    Ok(format!("{PREFIX}{}", serde_json::to_string(items)?))
}
/// Read the cursors of the backends from a cursor of [`encode_cursor`].
pub fn decode_cursor(s: &str) -> Result<Vec<Cursor>> {
    ensure!(s.len() <= 1024 * 1024, Error::InvalidCursor);
    let cursors: Vec<Cursor> =
        serde_json::from_str(s.strip_prefix(PREFIX).context(Error::InvalidCursor)?)
            .map_err(|_| Error::InvalidCursor)?;
    let mut names = BTreeSet::new();
    ensure!(
        !cursors.is_empty()
            && cursors
                .iter()
                .all(|c| !c.backend.is_empty() && names.insert(&c.backend)),
        Error::InvalidCursor
    );
    Ok(cursors)
}
/// What a list does when a backend fails.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub enum Mode {
    /// The list fails.
    #[default]
    Strict,
    /// The list has the other backends, and names the failure.
    Tolerant,
}
/// One page from several backends.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page {
    /// The items.
    pub results: Vec<Value>,
    /// Where the next page starts.
    pub next_cursor: Option<String>,
    /// The backends that failed, with [`Mode::Tolerant`].
    pub failures: Vec<Failure>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BackendPage {
    items: Vec<Value>,
    has_next_page: bool,
    cursor: Option<String>,
}
fn filter_args(f: &Filter) -> Value {
    json!({"search":{"type":f.document_type,"parentId":f.parent_id},"view":{"branch":f.branch.as_deref().unwrap_or("main"),"scopes":f.scopes}})
}

impl Router {
    fn participants(&self, cursor: Option<&str>) -> Result<Vec<Cursor>> {
        match cursor.filter(|s| !s.is_empty()) {
            None => Ok(self
                .backends
                .iter()
                .map(|b| Cursor {
                    backend: b.name.clone(),
                    cursor: String::new(),
                })
                .collect()),
            Some(s) if !s.starts_with(PREFIX) && self.backends.len() == 1 => Ok(vec![Cursor {
                backend: self.primary().name.clone(),
                cursor: s.to_owned(),
            }]),
            Some(s) => decode_cursor(s),
        }
    }
    async fn page_for(
        &self,
        c: &Cursor,
        query: &Request,
        limit: u32,
    ) -> Result<(&Backend, BackendPage)> {
        let b = self.backend(&c.backend)?;
        let mut query = query.clone();
        query.variables["paging"] = json!({"cursor":c.cursor,"limit":limit});
        let limit = self.options.list_timeout;
        query.timeout = Some(limit);
        let reply = tokio::time::timeout(limit, self.call(b).send(query)).await;
        let reply = reply.with_context(|| format!("no list in {limit:?}"))??;
        let page: BackendPage = serde_json::from_value(reply)?;
        ensure!(
            !page.has_next_page
                || page
                    .cursor
                    .as_deref()
                    .is_some_and(|k| !k.is_empty() && k != c.cursor),
            "backend returned a non-advancing cursor"
        );
        Ok((b, page))
    }
    async fn merge(
        &self,
        request: Request,
        branch: &str,
        limit: u32,
        cursor: Option<&str>,
        mode: Mode,
    ) -> Result<Page> {
        ensure!((1..=10_000).contains(&limit), "invalid page limit");
        let who = self.participants(cursor)?;
        let asked = who.iter().map(|c| self.page_for(c, &request, limit));
        let responses = futures::future::join_all(asked).await;
        let mut next = vec![];
        let mut results = vec![];
        let mut seen = BTreeMap::new();
        let mut failures = vec![];
        let mut answers = 0;
        for (cursor, result) in who.into_iter().zip(responses) {
            let (backend, page) = match result {
                Ok(r) => r,
                Err(err) => {
                    failures.push(Failure {
                        backend: cursor.backend,
                        reason: err.to_string(),
                    });
                    continue;
                }
            };
            answers += 1;
            for item in page.items {
                if let Some(id) = item["id"].as_str().filter(|s| !s.is_empty()) {
                    let key = DocumentKey::new(id, branch);
                    if let Some(&i) = seen.get(id) {
                        if self.cached(&key).is_some_and(|b| b.name == backend.name) {
                            results[i] = item;
                        }
                        continue;
                    }
                    seen.insert(id.to_owned(), results.len());
                    if request.field == "findDocuments" && self.cached(&key).is_none() {
                        let expires = self.provisional(backend, &BTreeSet::new());
                        self.remember(&key, backend, expires);
                    }
                }
                results.push(item);
            }
            if let Some(value) = page.cursor.filter(|s| page.has_next_page && !s.is_empty()) {
                next.push(Cursor {
                    backend: backend.name.clone(),
                    cursor: value,
                });
            }
        }
        if !failures.is_empty() && (mode == Mode::Strict || answers == 0) {
            return Err(Error::Partial(failures).into());
        }
        Ok(Page {
            results,
            next_cursor: if next.is_empty() {
                None
            } else {
                Some(encode_cursor(&next)?)
            },
            failures,
        })
    }
    /// Like the TypeScript router, limit applies per participating backend.
    pub async fn find(
        &self,
        filter: &Filter,
        limit: u32,
        cursor: Option<&str>,
        mode: Mode,
    ) -> Result<Page> {
        ensure!(
            !filter.include_deleted,
            "GraphQL find does not return deleted documents"
        );
        let query = format!(
            "query Find($search:SearchFilterInput,$view:ViewFilterInput,$paging:PagingInput){{findDocuments(search:$search,view:$view,paging:$paging){{items{{{DOCUMENT}}}hasNextPage cursor}}}}"
        );
        self.merge(
            Request::new("findDocuments", query, filter_args(filter)),
            filter.branch.as_deref().unwrap_or("main"),
            limit,
            cursor,
            mode,
        )
        .await
    }
    /// List the document models of all backends.
    pub async fn models(
        &self,
        namespace: Option<&str>,
        limit: u32,
        cursor: Option<&str>,
        mode: Mode,
    ) -> Result<Page> {
        let query = "query Models($ns:String,$paging:PagingInput){documentModels(namespace:$ns,paging:$paging){items{id name namespace version specification}hasNextPage cursor}}";
        self.merge(
            Request::new("documentModels", query, json!({"ns":namespace})),
            "main",
            limit,
            cursor,
            mode,
        )
        .await
    }

    /// The changes of all backends, each one once. An item is one of these:
    ///
    /// - `{"backend","event"}`: a change that this backend reported.
    /// - `{"backend","error"}`: this backend failed. The others continue.
    /// - `{"backend","resumed":true}`: it is followed again. Read its documents
    ///   again, because changes in between are not repeated.
    ///
    /// The stream ends only when you drop it. The call fails when no backend
    /// accepts the subscription. Subscriptions keep the original credentials.
    pub async fn watch(&self, filter: &Filter) -> Result<Changes> {
        let q = format!(
            "subscription Watch($search:SearchFilterInput,$view:ViewFilterInput){{documentChanges(search:$search,view:$view){{type documents{{{DOCUMENT}}}context{{parentId childId}}}}}}"
        );
        let request = Request::new("documentChanges", q, filter_args(filter));
        let opened = self.backends.iter().map(|b| b.subscribe(&request));
        let opened = futures::future::join_all(opened).await;
        if opened.iter().all(Result::is_err) {
            let failed = self.backends.iter().zip(opened);
            let failures = failed.filter_map(|(b, result)| {
                Some(Failure {
                    backend: b.name.clone(),
                    reason: format!("{:#}", result.err()?),
                })
            });
            return Err(Error::Partial(failures.collect()).into());
        }
        let retry = self.options.watch_retry;
        let sources = self.backends.iter().zip(opened).map(|(backend, first)| {
            Box::pin(persist(backend.clone(), request.clone(), first, retry))
        });
        let mut items = stream::select_all(sources);
        let mut seen = LruCache::new(cap(self.options.subscription_capacity)?);
        Ok(Box::pin(async_stream::stream! {
            while let Some((source, item)) = items.next().await {
                if let Some(event) = item.get("event") {
                    let id = Sha256::digest(event.to_string());
                    if seen.get(&id).is_some_and(|s: &String| s != &source) {
                        continue;
                    }
                    seen.put(id, source.clone());
                }
                yield Ok(item);
            }
        }))
    }
}

/// Follow one backend for ever, and report when it fails and when it is back.
fn persist(
    backend: Backend,
    request: Request,
    first: Result<Changes>,
    retry: Duration,
) -> impl Stream<Item = (String, Value)> + Send {
    let name = backend.name.clone();
    let report = move |key: &str, value: Value| (name.clone(), json!({"backend":name,key:value}));
    async_stream::stream! {
        let mut current = first;
        let mut delay = retry;
        loop {
            let error = match current {
                Ok(mut changes) => loop {
                    match changes.next().await {
                        Some(Ok(event)) => {
                            delay = retry;
                            yield report("event", event);
                        }
                        Some(Err(error)) => break format!("{error:#}"),
                        None => break "the subscription ended".into(),
                    }
                },
                Err(error) => format!("{error:#}"),
            };
            yield report("error", json!(error));
            current = loop {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_RETRY);
                if let Ok(changes) = backend.subscribe(&request).await {
                    break Ok(changes);
                }
            };
            yield report("resumed", json!(true));
        }
    }
}
