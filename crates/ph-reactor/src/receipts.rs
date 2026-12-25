//! A receipt says what a job did. The log already has the operations that the
//! job wrote, so the stored receipt only names their places. With copies of
//! them, the receipts of a replica needed more room than its whole history.
use crate::{Job, Outcome, Reactor, refusal::check_done};
use anyhow::{Context, Result, ensure};
use ph_store::{Commit, Stream};
use ph_wire::{Coordinate, Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;

/// One operation of a result that is in the log: its position in the result,
/// and the position of its place in the consistency token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Logged(usize, usize);

/// The most events that one read of the store returns.
const PAGE: usize = 256;

type Place<'a> = (&'a str, &'a str, &'a str, u64);
fn place(at: &Coordinate) -> Place<'_> {
    let index = at.operation_index.into();
    (&at.document_id, &at.branch, &at.scope, index)
}

impl Job {
    /// The stored form of a job that ends with this commit.
    pub(crate) fn receipt(&self, batch: &Commit) -> Result<Value> {
        let mut stored = self.clone();
        let Some(result) = &mut stored.result else {
            return Ok(json!(stored));
        };
        let places = self.consistency_token.coordinates.iter().enumerate();
        let places: HashMap<_, _> = places.map(|(n, at)| (place(at), n)).collect();
        let written: HashMap<_, _> = batch
            .appends
            .iter()
            .filter_map(|row| {
                let at = &row.stream;
                let place = (&*at.document_id, &*at.branch, &*at.scope, row.index);
                Some((row.operation_id.as_str(), *places.get(&place)?))
            })
            .collect();
        let operations = std::mem::take(&mut result.operations);
        for (position, op) in operations.into_iter().enumerate() {
            match written.get(op.id.as_str()) {
                Some(at) => {
                    check_done(&op)?;
                    result.outcomes.remove(&op.id);
                    result.logged.push(Logged(position, *at));
                }
                // The result of an earlier job, such as a repeated action.
                None => result.operations.push(op),
            }
        }
        Ok(json!(stored))
    }
}

impl Reactor {
    /// Read the operations that the receipt leaves out. False if a purge
    /// removed them, which removes the receipt in the same commit.
    pub(crate) async fn complete(&self, job: &mut Job) -> Result<bool> {
        let Some(result) = &mut job.result else {
            return Ok(true);
        };
        let logged = std::mem::take(&mut result.logged);
        if logged.is_empty() {
            return Ok(true);
        }
        let places = &job.consistency_token.coordinates;
        let mut wanted = Vec::with_capacity(logged.len());
        for Logged(position, at) in logged {
            let at = places.get(at).context("invalid receipt")?;
            wanted.push((place(at), position));
        }
        wanted.sort_unstable();
        let mut found = Vec::with_capacity(wanted.len());
        // A job appends its operations of one stream one after the other.
        for run in wanted
            .chunk_by(|((a, b, c, n), _), ((x, y, z, m), _)| (a, b, c, n + 1) == (x, y, z, *m))
        {
            for page in run.chunks(PAGE) {
                let ((document, branch, scope, index), _) = page[0];
                let stream = Stream::new(document, branch, scope);
                let limit = page.len() as u32;
                let events = self.store().stream(&stream, index, limit).await?;
                if events.len() < page.len() {
                    let purged = self.store().is_purged(document).await?;
                    ensure!(purged, "the log has no operation of the receipt {}", job.id);
                    return Ok(false);
                }
                for (event, (_, position)) in events.into_iter().zip(page) {
                    let mut payload = event.payload;
                    let op: Operation = serde_json::from_value(payload["operation"].take())?;
                    found.push((*position, op));
                }
            }
        }
        found.sort_unstable_by_key(|(position, _)| *position);
        // Each position counts those before it, so insert them in order.
        let mut others = std::mem::take(&mut result.operations).into_iter();
        for (position, op) in found {
            let before = position.saturating_sub(result.operations.len());
            result.operations.extend(others.by_ref().take(before));
            result.outcomes.insert(op.id.clone(), Outcome::from(&op));
            result.operations.push(op);
        }
        result.operations.extend(others);
        Ok(true)
    }
}
