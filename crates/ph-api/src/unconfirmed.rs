//! What a caller has to look for after the server lost its store in the middle
//! of a write.
use crate::{
    Kept, Refusal, RequestContext, STORE_MOVED, STORE_UNAVAILABLE, WRITE_UNCONFIRMED,
    http::room::NoAnswer, store_unavailable,
};
use anyhow::Error;
use async_graphql::{Response, ServerError, Value as GraphqlValue};
use ph_reactor::Unanswered;
use ph_wire::Fault;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::sync::{Arc, Mutex, MutexGuard};

/// A write that the store can have, although the caller gets an error. A client
/// finds the same names in the error.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Unconfirmed {
    /// The job that the store took last.
    pub job_id: Option<String>,
    /// The new documents that the store has already.
    pub document_ids: Vec<String>,
}
impl Unconfirmed {
    /// Read it from the fields of an error. None if there is nothing to look for.
    pub fn read(fields: &Value) -> Option<Self> {
        Self::deserialize(fields).ok()?.known()
    }
    fn known(self) -> Option<Self> {
        (self != Self::default()).then_some(self)
    }
    /// The writes of both. An error knows better which job is the last one.
    fn add(&mut self, other: Self) {
        self.job_id = other.job_id.or(self.job_id.take());
        for id in other.document_ids {
            if !self.document_ids.contains(&id) {
                self.document_ids.push(id);
            }
        }
    }
    /// The fields of an error that names it.
    pub fn fields(&self) -> Map<String, Value> {
        let mut fields = Map::new();
        if let Some(job) = &self.job_id {
            fields.insert("jobId".into(), json!(job));
        }
        if !self.document_ids.is_empty() {
            fields.insert("documentIds".into(), json!(self.document_ids));
        }
        fields
    }
    fn names(&self) -> String {
        let job = self.job_id.iter().map(|job| format!("the job {job}"));
        let new = self.document_ids.iter();
        let new = new.map(|id| format!("the new document {id}"));
        job.chain(new).collect::<Vec<_>>().join(", ")
    }
    /// The text of an error that does not say that a part is done.
    fn before(&self, error: &str) -> String {
        let all = self.names();
        format!(
            "The server did a part of this request already, so do not send all of it again. Look for {all} first, and send only what is missing. The other part failed: {error}"
        )
    }
    /// `full` is whether the disk of the store has no room.
    pub(crate) fn text(&self, full: bool) -> String {
        let (unsure, then) = match full {
            true => (
                "The disk of the store is full, so the server does not know",
                "its disk was full",
            ),
            false => (
                "The server lost the connection to its store, so it does not know",
                "the server lost the connection to it",
            ),
        };
        let new = match self.document_ids.as_slice() {
            [] => None,
            [id] => Some((format!("the new document {id}"), "this document")),
            ids => Some((
                format!("the new documents {}", ids.join(", ")),
                "these documents",
            )),
        };
        match (&self.job_id, new) {
            (Some(job), Some((new, them))) => format!(
                "{unsure} whether all of this write is done. The store has {new} already. When the server answers again, look for {them} and for the job {job} first, for example with the query jobStatus. Then send only what is missing."
            ),
            (None, Some((new, them))) => format!(
                "The store took {new}, and then {then}. When the server answers again, look for {them} first. Then send only what is missing, because the same write again would create another document."
            ),
            (job, None) => format!(
                "{unsure} whether this write is done. When the server answers again, look for the job {} first, for example with the query jobStatus. Send the write again only if there is no such job or if it failed. If it succeeded, read the document, and send only what is missing.",
                job.as_deref().unwrap_or_default()
            ),
        }
    }
}

/// What a caller must look for before it writes again, because the store went
/// away and nobody knows the end of the write.
pub fn unconfirmed(error: &Error) -> Option<Unconfirmed> {
    // It comes back through package code.
    if let Some(refusal) = error.downcast_ref::<Refusal>() {
        let own = refusal.code() == WRITE_UNCONFIRMED;
        return Unconfirmed::read(&json!(refusal.extensions())).filter(|_| own);
    }
    if !error.is::<Unanswered>() {
        store_unavailable(error)?;
    }
    named(error).known()
}
/// What the server noted in its own error, whatever the reason of the error is.
fn named(error: &Error) -> Unconfirmed {
    let kept = error.downcast_ref::<Kept>();
    let job = error.downcast_ref::<Unanswered>();
    let job = job.map(|unanswered| &unanswered.job);
    Unconfirmed {
        job_id: job.or(kept.and_then(|kept| kept.job.as_ref())).cloned(),
        document_ids: kept.map(|kept| kept.created.clone()).unwrap_or_default(),
    }
}

/// Whether clients send a request with this error again as a whole.
fn is_repeated(error: &ServerError) -> bool {
    let code = error.extensions.as_ref().and_then(|e| e.get("code"));
    let Some(GraphqlValue::String(code)) = code else {
        return false;
    };
    let faults = [
        Fault::SERVER_BUSY,
        Fault::TRUST_UNAVAILABLE,
        Fault::DRIVE_MOVING,
    ];
    [STORE_UNAVAILABLE, STORE_MOVED].contains(&code.as_str())
        || faults.iter().any(|fault| fault.name() == code)
}
/// Whether [`RequestContext::name_accepted`] changed an error of this answer.
pub(crate) fn is_partly_done(response: &Response) -> bool {
    let named = |error: &ServerError| {
        let fields = error.extensions.as_ref();
        fields.is_some_and(|e| e.get("jobId").is_some() || e.get("documentIds").is_some())
    };
    let mut errors = response.errors.iter();
    errors.any(|error| is_repeated(error) && named(error))
}

/// What the store took for one request until now. Empty outside of a request,
/// so a context that an application keeps does not collect it.
#[derive(Clone, Default)]
pub(crate) struct Accepted(Option<Arc<Mutex<Unconfirmed>>>);
impl Accepted {
    fn get(&self) -> Option<MutexGuard<'_, Unconfirmed>> {
        let known = self.0.as_ref()?;
        Some(known.lock().unwrap_or_else(|e| e.into_inner()))
    }
    fn add(&self, known: Unconfirmed) {
        if let Some(mut all) = self.get() {
            all.add(known);
        }
    }
    pub fn job(&self, id: &str) {
        if let Some(mut known) = self.get() {
            known.job_id = Some(id.to_owned());
        }
    }
    /// The store has this new document, so nobody needs the job that created it.
    pub fn document(&self, id: &str, job: &str) {
        if let Some(mut known) = self.get() {
            known.document_ids.push(id.to_owned());
            if known.job_id.as_deref() == Some(job) {
                known.job_id = None;
            }
        }
    }
}

impl RequestContext {
    /// The same caller for one request of a client, such as a GraphQL operation
    /// with all of its fields. It notes what the store takes, for
    /// [`Self::with_accepted`].
    pub fn one_request(&self) -> Self {
        let mut ctx = self.clone();
        ctx.accepted = Accepted(Some(Arc::default()));
        ctx
    }
    /// The same for a part of a request, such as a field or a call of package
    /// code. What the store takes belongs to the whole request. A caller
    /// without a request gets one for this part.
    pub fn within_request(&self) -> Self {
        match self.accepted.0 {
            Some(_) => self.clone(),
            None => self.one_request(),
        }
    }
    /// Whether the store took something for this request, so that nobody may
    /// simply repeat it.
    pub fn has_accepted(&self) -> bool {
        let accepted = self.accepted.get();
        accepted.is_some_and(|accepted| *accepted != Unconfirmed::default())
    }
    /// The error that ends the request, or a part of it. If the server lost its
    /// store after the store took something for this request, the error names
    /// it. Then no resolver and no tool has to do that for its own reads after
    /// a write. Code that catches the error can fail later, so the request also
    /// notes what the error names itself.
    pub fn with_accepted(&self, error: Error) -> Error {
        let known = unconfirmed(&error);
        let refusal = error.downcast_ref::<Refusal>();
        // The names in a `Refusal` come from here.
        if refusal.is_none() {
            self.accepted.add(named(&error));
        }
        let lost = known.is_some()
            || store_unavailable(&error).is_some()
            || refusal.is_some_and(|refusal| refusal.code() == STORE_UNAVAILABLE);
        let accepted = self.accepted.get().map(|accepted| accepted.clone());
        let Some(mut all) = accepted.filter(|_| lost) else {
            return error;
        };
        if refusal.is_none() {
            let error = Kept::with_created(error, &all.document_ids);
            return match all.job_id {
                Some(job) => Kept::with_job(error, &job),
                None => error,
            };
        }
        // Its text is ready, so it needs a new one.
        let known = known.unwrap_or_default();
        all.add(known.clone());
        match all == known {
            true => error,
            false => Refusal::unconfirmed(&all, &error).into(),
        }
    }
    /// Name what the store took in each error after which clients send the
    /// whole request again, and in one about an answer without a place, which
    /// has no other name for a new document. The code stays.
    pub(crate) fn name_accepted(&self, response: &mut Response) {
        let known = self.accepted.get().and_then(|known| known.clone().known());
        let Some(known) = known else {
            return;
        };
        for error in &mut response.errors {
            error.message = match (is_repeated(error), NoAnswer::made(error)) {
                (true, _) => known.before(&error.message),
                (_, true) => format!("{} The server took {}.", error.message, known.names()),
                _ => continue,
            };
            let Some(extensions) = &mut error.extensions else {
                continue;
            };
            for (name, value) in known.fields() {
                if let Ok(value) = GraphqlValue::from_json(value) {
                    extensions.set(name, value);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_store::StoreError;

    fn outage() -> Error {
        StoreError::Backend("connection reset".into()).into()
    }

    #[tokio::test]
    async fn an_error_names_what_the_store_took_last() -> anyhow::Result<()> {
        let reactor = ph_sdk::Reactor::memory(ph_examples::registry()?)?;
        let ctx = crate::Host::open(reactor).request(Default::default());
        let known = |job: Option<&str>, documents: &[&str]| Unconfirmed {
            job_id: job.map(str::to_owned),
            document_ids: documents.iter().map(ToString::to_string).collect(),
        };
        let named = |ctx: &RequestContext| unconfirmed(&ctx.with_accepted(outage()));
        // A context that lives longer than a request.
        ctx.accepted.job("a");
        assert_eq!(named(&ctx), None);

        let one = ctx.one_request();
        assert_eq!(named(&one), None);
        // Work that goes on in another task notes it too.
        one.clone().accepted.job("a");
        assert_eq!(named(&one), Some(known(Some("a"), &[])));
        // A part of the request has the same, and another request does not.
        let part = one.within_request();
        assert!(part.has_accepted() && !ctx.one_request().has_accepted());
        assert_eq!(named(&part), Some(known(Some("a"), &[])));
        assert_eq!(named(&one.one_request()), None);
        // Only the job of the new document is not needed any more.
        part.accepted.document("other", "b");
        assert_eq!(named(&one), Some(known(Some("a"), &["other"])));

        let one = ctx.within_request();
        one.accepted.job("a");
        one.accepted.document("new", "a");
        assert_eq!(named(&one), Some(known(None, &["new"])));
        one.accepted.job("b");
        let both = known(Some("b"), &["new"]);
        assert_eq!(named(&one), Some(both.clone()));
        // An error knows its job better, also after the code caught it.
        let other = ctx.one_request();
        other.accepted.document("new", "a");
        other.accepted.job("b");
        let error = other.with_accepted(Kept::with_lost(outage(), "a"));
        assert_eq!(unconfirmed(&error), Some(known(Some("a"), &["new"])));
        assert_eq!(named(&other), Some(known(Some("a"), &["new"])));
        // The end of this write is known.
        let error = one.with_accepted(anyhow::anyhow!("MissingTask"));
        assert_eq!(unconfirmed(&error), None);
        assert!(error.downcast_ref::<Kept>().is_none());

        // Package code gives the same back.
        let refusal = Refusal::of(&one.with_accepted(outage()));
        assert_eq!(refusal.code(), WRITE_UNCONFIRMED);
        let fields = Unconfirmed::read(&json!(refusal.extensions()));
        let back = Refusal::returned(refusal.to_string(), refusal.code(), fields);
        assert_eq!(unconfirmed(&back.into()), Some(both.clone()));
        // It also gives back what a later read or write got.
        let back = |code: &str, known| Refusal::returned("Lost".into(), code, known);
        let error = one.with_accepted(back(STORE_UNAVAILABLE, None).into());
        assert_eq!(unconfirmed(&error), Some(both.clone()));
        assert!(error.to_string().contains("the job b"), "{error}");
        let earlier = Some(known(Some("a"), &[]));
        let error = one.with_accepted(back(WRITE_UNCONFIRMED, earlier).into());
        assert_eq!(unconfirmed(&error), Some(known(Some("a"), &["new"])));
        let error = one.with_accepted(back(WRITE_UNCONFIRMED, Some(both)).into());
        assert_eq!(error.to_string(), "Lost");
        let error = one.with_accepted(back("NOT_FOUND", None).into());
        assert_eq!(unconfirmed(&error), None);
        let error = ctx
            .one_request()
            .with_accepted(back(STORE_UNAVAILABLE, None).into());
        assert_eq!(unconfirmed(&error), None);
        Ok(())
    }
}
