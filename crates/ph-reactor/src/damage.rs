//! Documents with a record that nobody can read. They must look neither new nor
//! deleted, and the others go on without them.
use crate::Reactor;
use ph_store::{Around, Damage, Record, Scan, StoreError, scan_around};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{collections::BTreeSet, sync::Mutex};

/// How many of them a program remembers. It tells of a later one again.
const TOLD: usize = 10_000;

/// Read a stored value. One of another form is damaged like one that is no
/// JSON.
pub(crate) fn parse<T: DeserializeOwned>(
    namespace: &str,
    key: &str,
    revision: u64,
    value: Value,
) -> Result<T, StoreError> {
    serde_json::from_value(value).map_err(|_| Damage::new(namespace, key, revision).into())
}
/// The damaged record that caused an error.
pub fn damage(error: &anyhow::Error) -> Option<&Damage> {
    error.chain().find_map(|cause| match cause.downcast_ref()? {
        StoreError::Damaged(damage) => Some(&**damage),
        _ => None,
    })
}
/// What an operator can do about it, if it is something special.
fn remedy(damage: &Damage) -> Option<String> {
    let key = &damage.key;
    Some(match damage.namespace.as_str() {
        _ if damage.position().is_some() => {
            "Restore the store from a backup, because nothing else has this operation".into()
        }
        "processor.checkpoint" => format!(
            "Restore the store from a backup, or run `ph-rs processors replay {key}`. This processor then gets all operations again"
        ),
        "reactor.head" | "reactor.view" | "reactor.access" | "reactor.card" | "reactor.drive"
        | "reactor.drive-node" | "reactor.link" | "reactor.link-replaced"
        | "reactor.link-incoming" | "reactor.type" | "reactor.recent" | "reactor.keyframe" => {
            "Run `ph-rs rebuild`, which calculates it again from the operations".into()
        }
        "runtime.checked" | "sync.manifest" => {
            "The server writes it again when it starts".into()
        }
        "sync.quarantine" => {
            "Restore the store from a backup. Or use `syncClearDeadLetter` for this document, which drops operations that wait for it".into()
        }
        "reactor.settings" => "Restore the store from a backup".into(),
        _ => return None,
    })
}
fn advice(damage: &Damage) -> String {
    const OTHERS: &str = "Run `ph-rs doctor` for all damaged records. If `ph-rs rebuild` does not repair it, restore the store from a backup";
    remedy(damage).unwrap_or_else(|| OTHERS.into())
}
/// Name a damaged record, and what repairs it.
pub(crate) fn named(damage: &Damage) -> String {
    match remedy(damage) {
        Some(remedy) => format!("{damage}. {remedy}"),
        None => damage.to_string(),
    }
}
/// Name the damaged record that ended a program, and what repairs it.
pub fn explained(error: anyhow::Error) -> anyhow::Error {
    let text = damage(&error).map(|damage| format!("{damage}. {}", advice(damage)));
    text.map_or(error, |text| anyhow::anyhow!(text))
}
/// The revision of a record, and its value if somebody can read it.
pub(crate) fn unless_damaged(
    record: Result<Record, StoreError>,
) -> Result<(Record, bool), StoreError> {
    match record {
        Ok(record) => Ok((record, false)),
        Err(StoreError::Damaged(damage)) => {
            let revision = damage.revision;
            Ok((
                Record {
                    revision,
                    value: None,
                },
                true,
            ))
        }
        Err(error) => Err(error),
    }
}

/// The damaged records that the log has.
#[derive(Default)]
pub(crate) struct Reported(Mutex<BTreeSet<(String, String, u64)>>);
impl Reported {
    /// Tell the operator about it, once and not at each attempt.
    pub fn report(&self, damage: &Damage) {
        let place = (
            damage.namespace.clone(),
            damage.key.clone(),
            damage.revision,
        );
        let mut told = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if told.len() >= TOLD {
            told.clear();
        }
        if told.insert(place) {
            tracing::error!(
                document = damage.document(),
                "{damage}, and the others go on without it. {}",
                advice(damage)
            );
        }
    }
}

impl Reactor {
    /// Tell the operator what this leaves out, once and not at each attempt.
    pub fn leave_out(&self, damage: &Damage) {
        self.0.reported.report(damage);
    }
    /// The value of a record. A damaged one is `null`, which is the form of no
    /// record.
    pub(crate) async fn value_or_null(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<Option<Value>, StoreError> {
        let (record, damaged) = unless_damaged(self.store().get(namespace, key).await)?;
        Ok(record.value.or(damaged.then_some(Value::Null)))
    }
    /// The next records of a namespace without the damaged ones.
    pub(crate) async fn scan_sound(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Around, StoreError> {
        let store = self.store().as_ref();
        let found = scan_around(store, namespace, prefix, after, limit).await?;
        found
            .damaged
            .iter()
            .for_each(|damage| self.leave_out(damage));
        Ok(found)
    }
    /// The same for several scans, mostly with one question.
    pub(crate) async fn scans_sound(
        &self,
        scans: &[Scan<'_>],
        limit: u32,
    ) -> Result<Vec<Around>, StoreError> {
        match self.store().scans(scans, limit).await {
            Err(StoreError::Damaged(_)) => {}
            pages => {
                let page = |entries| Around {
                    entries,
                    ..Default::default()
                };
                return Ok(pages?.into_iter().map(page).collect());
            }
        }
        let mut pages = vec![];
        for scan in scans {
            let page = self.scan_sound(scan.namespace, scan.prefix, scan.after, limit);
            pages.push(page.await?);
        }
        Ok(pages)
    }
}
