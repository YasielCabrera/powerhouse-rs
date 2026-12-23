//! The rows of host-owned sources. Each row is a record of its own, so adding
//! one never rewrites the others:
//!
//! | Namespace | Key | Value |
//! | --- | --- | --- |
//! | `analytics.rows` | time, source, number | A row that counts from its time on |
//! | `analytics.spans` | time, source, number | A row with an end or a function |
//! | `analytics.days` | day, source, group | The sum of the rows of one day |
//! | `analytics.heads` | source | The number of its next row |
//! | `analytics.index` | source, number | Where the row and its day are |
//! | `analytics.paths` | path, dimension | A path that a row used |
//! | `analytics.labels` | path, dimension | The label of that path |
//!
//! A result contains the balance of everything before its start. The sums of
//! the earlier days give this balance, so a query reads the single rows of its
//! own days only. One commit changes a row together with all records about it.
use crate::{Dimension, Function, Parameters, Series, calendar::iso, parse, path};
use anyhow::{Context, Result, bail};
use ph_store::{Commit, Entry, Keys, Store};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Mutex;

const ROWS: &str = "analytics.rows";
const SPANS: &str = "analytics.spans";
const DAYS: &str = "analytics.days";
const HEADS: &str = "analytics.heads";
const INDEX: &str = "analytics.index";
const PATHS: &str = "analytics.paths";
const LABELS: &str = "analytics.labels";

/// Earlier versions kept all rows of a source in one value here.
const EARLIER: &str = "analytics.sources";
/// How many rows of such a value have their own records already.
const CONVERTED: &str = "analytics.converted";
const EARLIER_REVISION: &str = "analytics.snapshot";

/// Between the parts of a key. It sorts before every character of a path.
const END: char = '\u{1}';
/// In place of a character that a key cannot have.
const OTHER: char = '\u{2}';
const LAST: char = '\u{10ffff}';
/// The bytes of a text that a key shows.
const SHOWN: usize = 880;
/// Rows in one commit of a conversion, and keys in one lookup.
const PAGE: usize = 1000;

fn special(c: char) -> bool {
    c <= OTHER || c == LAST
}
/// What the keys of all texts that begin with this text begin with.
fn opening(text: &str) -> String {
    let shown = &text[..text.floor_char_boundary(SHOWN)];
    shown.replace(special, &OTHER.to_string())
}
/// A text as one part of a key. Different texts have different parts.
fn part(text: &str) -> String {
    if text.len() <= SHOWN && !text.contains(special) {
        return text.to_owned();
    }
    let digest = hex::encode(Sha256::digest(text.as_bytes()));
    format!("{}{OTHER}{digest}", opening(text))
}
fn keys(namespace: &str, start: impl Into<String>, end: impl Into<String>) -> Keys<'_> {
    Keys {
        namespace,
        start: start.into(),
        end: end.into(),
    }
}
fn under(namespace: &str, prefix: String) -> Keys<'_> {
    let end = format!("{prefix}{LAST}");
    keys(namespace, prefix, end)
}

#[derive(Clone, Serialize, Deserialize)]
struct Row {
    source: String,
    start: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    end: Option<String>,
    metric: String,
    value: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unit: Option<String>,
    #[serde(default, rename = "fn")]
    function: Function,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    params: Option<Parameters>,
    dimensions: BTreeMap<String, String>,
}
/// The rows of one source, one day and one group. A missing sum is too large
/// for a number.
#[derive(Serialize, Deserialize)]
struct Day {
    first: String,
    sum: Option<f64>,
    metric: String,
    unit: Option<String>,
    dimensions: BTreeMap<String, String>,
}
#[derive(Serialize, Deserialize)]
struct Head {
    source: String,
    next: u64,
}
#[derive(Serialize, Deserialize)]
struct Place {
    row: String,
    /// None for a row in `analytics.spans`.
    day: Option<String>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Known {
    pub dimension: String,
    /// It has the text of a label. A path without one has empty texts.
    #[serde(flatten)]
    pub value: Dimension,
}
fn known_key(path: &str, dimension: &str) -> String {
    format!("{}{END}{}", part(path), part(dimension))
}
/// The path `/` is the only one that ends with a slash.
pub(crate) fn bare(path: &str) -> &str {
    match path.trim_end_matches('/') {
        "" => path,
        path => path,
    }
}
pub(crate) fn has_text(value: &Dimension) -> bool {
    !(value.label.is_empty() && value.description.is_empty() && value.icon.is_empty())
}

fn without_text(paths: BTreeMap<String, String>) -> BTreeMap<String, Dimension> {
    let paths = paths.into_iter();
    paths
        .map(|(name, path)| (name, Dimension::new(path)))
        .collect()
}
impl From<Series> for Row {
    fn from(mut row: Series) -> Self {
        row.name_metric();
        let dimensions = row.dimensions.into_iter();
        Self {
            dimensions: dimensions
                .map(|(name, value)| (name, bare(&value.path).to_owned()))
                .collect(),
            source: row.source,
            start: row.start,
            end: row.end,
            metric: row.metric,
            value: row.value,
            unit: row.unit,
            function: row.function,
            params: row.params,
        }
    }
}
impl From<Row> for Series {
    fn from(row: Row) -> Self {
        Self {
            dimensions: without_text(row.dimensions),
            source: row.source,
            start: row.start,
            end: row.end,
            metric: row.metric,
            value: row.value,
            unit: row.unit,
            function: row.function,
            params: row.params,
        }
    }
}
impl From<Day> for Series {
    fn from(day: Day) -> Self {
        Self {
            start: day.first,
            metric: day.metric,
            value: day.sum.unwrap_or(f64::NAN),
            unit: day.unit,
            dimensions: without_text(day.dimensions),
            ..Default::default()
        }
    }
}

/// New rows with the labels that came with them.
#[derive(Default)]
pub(crate) struct Additions {
    rows: BTreeMap<String, Vec<Row>>,
    labels: BTreeMap<String, Dimension>,
}
impl Additions {
    /// A label belongs to the path, wherever a row uses it.
    pub fn push(&mut self, series: Series, label: Option<Dimension>) {
        let own = series.dimensions.values().cloned();
        for mut label in own.chain(label).filter(has_text) {
            label.path = bare(&label.path).to_owned();
            self.labels.insert(label.path.clone(), label);
        }
        let source = series.source.clone();
        self.rows.entry(source).or_default().push(Row::from(series));
    }
    /// Change this source even if it gets no rows.
    pub fn touch(&mut self, source: &str) {
        self.rows.entry(source.to_owned()).or_default();
    }
    pub fn sources(&self) -> impl Iterator<Item = &String> {
        self.rows.keys()
    }
}

/// What a query needs to see.
pub(crate) struct Need {
    pub metrics: BTreeSet<String>,
    /// Rows from before this time only count for the balance.
    pub start: Option<crate::Instant>,
    /// Rows from this time on do not count.
    pub end: Option<crate::Instant>,
    /// Selected paths of each dimension. Without any path it selects all.
    pub select: Vec<(String, Vec<String>)>,
}
impl Need {
    pub fn wants(&self, row: &Series) -> Result<bool> {
        Ok(self.metrics.contains(&row.metric)
            && match self.end {
                Some(end) => parse(&row.start)? < end,
                None => true,
            })
    }
}

type Change = BTreeMap<(&'static str, String), Option<Value>>;
/// The changes of one commit, with one value for each key.
#[derive(Default)]
struct Batch {
    guards: BTreeMap<(&'static str, String), u64>,
    changes: Change,
}
impl Batch {
    fn guard(&mut self, namespace: &'static str, key: &str, revision: u64) {
        self.guards.insert((namespace, key.to_owned()), revision);
    }
    fn set(&mut self, namespace: &'static str, key: String, value: impl Serialize) -> Result<()> {
        let value = serde_json::to_value(value)?;
        self.changes.insert((namespace, key), Some(value));
        Ok(())
    }
    fn delete(&mut self, namespace: &'static str, key: String) {
        self.changes.insert((namespace, key), None);
    }
    fn commit(self) -> Commit {
        let mut commit = Commit::default();
        for ((namespace, key), revision) in self.guards {
            commit.guard(namespace, key, revision);
        }
        for ((namespace, key), value) in self.changes {
            commit.changes.push((namespace.into(), key, value));
        }
        commit
    }
}

#[derive(Default)]
struct State {
    /// Two writers of this process would only repeat each other's work.
    writer: Mutex<()>,
    /// No value of an earlier version is left.
    current: AtomicBool,
}
#[derive(Clone)]
pub(crate) struct Rows {
    store: Arc<dyn Store>,
    state: Arc<State>,
}
impl Rows {
    pub fn new(store: Arc<dyn Store>) -> Self {
        Self {
            store,
            state: Default::default(),
        }
    }

    async fn read<T: DeserializeOwned + Send>(
        &self,
        ranges: &[Keys<'_>],
    ) -> Result<Vec<(String, T)>> {
        let mut found = Vec::new();
        self.visit(ranges, |_, key, value| found.push((key, value)))
            .await?;
        Ok(found)
    }
    async fn visit<T: DeserializeOwned>(
        &self,
        ranges: &[Keys<'_>],
        mut each: impl FnMut(usize, String, T) + Send,
    ) -> Result<()> {
        let mut failure = None;
        let mut entry = |range, entry: Entry| match serde_json::from_value(entry.value) {
            Ok(value) => each(range, entry.key, value),
            Err(error) => failure = Some(error),
        };
        self.store.visit(ranges, &mut entry).await?;
        match failure {
            Some(error) => Err(error).context("invalid analytics record"),
            None => Ok(()),
        }
    }
    /// The stored values with these keys.
    async fn lookup<T: DeserializeOwned>(
        &self,
        namespace: &str,
        keys: impl IntoIterator<Item = &String>,
    ) -> Result<BTreeMap<String, (u64, T)>> {
        let keys = keys.into_iter().map(String::as_str).collect::<Vec<_>>();
        let mut found = BTreeMap::new();
        for page in keys.chunks(PAGE) {
            for entry in self.store.lookup(namespace, page).await? {
                let value = serde_json::from_value(entry.value)?;
                found.insert(entry.key, (entry.revision, value));
            }
        }
        Ok(found)
    }

    /// Add rows, after the removal of all other rows of their sources with
    /// `replace`. Returns how many rows it removed.
    pub async fn change(&self, additions: &Additions, replace: bool) -> Result<usize> {
        self.convert().await?;
        let _only = self.state.writer.lock().await;
        for attempt in 0..32 {
            let mut batch = Batch::default();
            let removed = self
                .stage(additions, replace, attempt > 0, &mut batch)
                .await?;
            if batch.changes.is_empty() {
                return Ok(removed);
            }
            match self.store.commit(batch.commit()).await {
                Err(e) if e.is_conflict() => continue,
                result => result?,
            };
            return Ok(removed);
        }
        bail!("analytics source contention")
    }
    async fn stage(
        &self,
        additions: &Additions,
        replace: bool,
        again: bool,
        batch: &mut Batch,
    ) -> Result<usize> {
        let mut removed = 0;
        let mut days = BTreeMap::<String, Vec<(crate::Instant, &Row)>>::new();
        for (source, rows) in &additions.rows {
            let name = part(source);
            // Every change of a source changes its head. So the guard also
            // covers the sums of its days.
            let head = self.store.get(HEADS, &name).await?;
            batch.guard(HEADS, &name, head.revision);
            let mut next = match &head.value {
                Some(head) => Head::deserialize(head)?.next,
                None => 0,
            };
            let own = format!("{name}{END}");
            if replace && next > 0 {
                let places = self.read::<Place>(&[under(INDEX, own.clone())]).await?;
                removed += places.len();
                for (key, place) in places {
                    batch.delete(INDEX, key);
                    match place.day {
                        Some(day) => {
                            batch.delete(ROWS, place.row);
                            batch.delete(DAYS, day);
                        }
                        None => batch.delete(SPANS, place.row),
                    }
                }
                next = 0;
            }
            for row in rows {
                let time = parse(&row.start)?;
                let key = format!("{}{END}{own}{next:010}", iso(time));
                let single = matches!(row.function, Function::Single) && row.end.is_none();
                let day = single.then(|| {
                    let group = json!([row.metric, row.unit, row.dimensions]).to_string();
                    let group = hex::encode(&Sha256::digest(group.as_bytes())[..16]);
                    format!("{}{END}{own}{group}", time.format("%Y-%m-%d"))
                });
                batch.set(if single { ROWS } else { SPANS }, key.clone(), row)?;
                if let Some(day) = &day {
                    days.entry(day.clone()).or_default().push((time, row));
                }
                let place = Place { row: key, day };
                batch.set(INDEX, format!("{own}{next:010}"), place)?;
                next += 1;
            }
            if next > 0 {
                let source = source.clone();
                batch.set(HEADS, name, Head { source, next })?;
            } else if head.value.is_some() {
                batch.delete(HEADS, name);
            }
        }
        self.stage_days(days, batch).await?;
        self.stage_paths(additions, again, batch).await?;
        Ok(removed)
    }
    async fn stage_days(
        &self,
        days: BTreeMap<String, Vec<(crate::Instant, &Row)>>,
        batch: &mut Batch,
    ) -> Result<()> {
        let kept = |key: &&String| !batch.changes.contains_key(&(DAYS, (*key).clone()));
        let mut stored = self
            .lookup::<Day>(DAYS, days.keys().filter(kept).collect::<Vec<_>>())
            .await?;
        for (key, rows) in days {
            let (time, row) = rows[0];
            let mut day = match stored.remove(&key) {
                Some((_, day)) => day,
                None => Day {
                    first: iso(time),
                    sum: Some(0.),
                    metric: row.metric.clone(),
                    unit: row.unit.clone(),
                    dimensions: row.dimensions.clone(),
                },
            };
            for (time, row) in rows {
                day.first = day.first.min(iso(time));
                day.sum = day.sum.map(|sum| sum + row.value);
                day.sum = day.sum.filter(|sum| sum.is_finite());
            }
            batch.set(DAYS, key, day)?;
        }
        Ok(())
    }
    /// Remember each new path, and give the labels to the paths that exist.
    /// It takes a path that it does not find for a new one. Only when the commit
    /// failed, `again` looks for paths that somebody forgot, one by one.
    async fn stage_paths(
        &self,
        additions: &Additions,
        again: bool,
        batch: &mut Batch,
    ) -> Result<()> {
        let mut used = BTreeMap::new();
        for row in additions.rows.values().flatten() {
            for (dimension, path) in &row.dimensions {
                used.insert(known_key(path, dimension), (dimension, path));
            }
        }
        let stored = self.lookup::<Known>(PATHS, used.keys()).await?;
        for (key, (dimension, path)) in &used {
            if let Some((revision, _)) = stored.get(key) {
                // Nobody may forget the path while this row starts to use it.
                batch.guard(PATHS, key, *revision);
                continue;
            }
            let known = Known {
                dimension: (*dimension).clone(),
                value: Dimension::new(*path),
            };
            let revision = match again {
                true => self.store.get(PATHS, key).await?.revision,
                false => 0,
            };
            batch.guard(PATHS, key, revision);
            batch.set(PATHS, key.clone(), known)?;
        }
        let mut labels = BTreeMap::new();
        for (path, label) in &additions.labels {
            let prefix = format!("{}{END}", part(path));
            let mut names: BTreeSet<_> = self
                .read::<Known>(&[under(PATHS, prefix)])
                .await?
                .into_iter()
                .map(|(_, known)| known.dimension)
                .collect();
            let new = used.values().filter(|(_, used)| *used == path);
            names.extend(new.map(|(dimension, _)| (*dimension).clone()));
            for dimension in names {
                let value = label.clone();
                labels.insert(known_key(path, &dimension), Known { dimension, value });
            }
        }
        let stored = self.lookup::<Known>(LABELS, labels.keys()).await?;
        for (key, label) in labels {
            if stored.get(&key).is_none_or(|(_, stored)| *stored != label) {
                batch.set(LABELS, key, label)?;
            }
        }
        Ok(())
    }

    /// The rows that a query needs, all from the same commit. A row without a
    /// source is the sum of a day before the query starts.
    pub async fn select(&self, need: &Need) -> Result<Vec<Series>> {
        self.convert().await?;
        let end = need.end.map_or(LAST.to_string(), iso);
        let first = need.start.map(|start| {
            let day = need.end.map_or(start, |end| end.min(start));
            day.format("%Y-%m-%d").to_string()
        });
        let mut ranges = vec![
            keys(DAYS, "", first.clone().unwrap_or(END.to_string())),
            keys(ROWS, first.unwrap_or_default(), end.clone()),
            keys(SPANS, "", end),
        ];
        let labels = ranges.len();
        for (_, paths) in &need.select {
            let all = [String::new()];
            let paths = if paths.is_empty() { &all[..] } else { paths };
            let openings = paths.iter().map(|select| opening(path::fixed(select)));
            ranges.extend(openings.map(|prefix| under(LABELS, prefix)));
        }
        let mut found = Vec::<Series>::new();
        let mut texts = BTreeMap::new();
        let mut failure = None;
        let mut each = |range: usize, entry: Entry| {
            let read = || -> Result<()> {
                if range >= labels {
                    let Known { dimension, value } = serde_json::from_value(entry.value)?;
                    texts.insert((dimension, value.path.clone()), value);
                    return Ok(());
                }
                let metric = entry.value["metric"].as_str().unwrap_or_default();
                if need.metrics.contains(metric) {
                    found.push(match range {
                        0 => Day::deserialize(entry.value)?.into(),
                        _ => Row::deserialize(entry.value)?.into(),
                    });
                }
                Ok(())
            };
            if let Err(error) = read() {
                failure = Some(error);
            }
        };
        self.store.visit(&ranges, &mut each).await?;
        if let Some(error) = failure {
            return Err(error.context("invalid analytics record"));
        }
        for row in &mut found {
            for (name, value) in &mut row.dimensions {
                if let Some(text) = texts.get(&(name.clone(), value.path.clone())) {
                    value.clone_from(text);
                }
            }
        }
        Ok(found)
    }
    /// Every path that a row used, with its label.
    pub async fn paths(&self) -> Result<Vec<Known>> {
        self.convert().await?;
        let all = |namespace| under(namespace, String::new());
        let ranges = [all(PATHS), all(LABELS)];
        let mut found = BTreeMap::new();
        self.visit(&ranges, |_, key, known: Known| {
            found.insert(key, known);
        })
        .await?;
        Ok(found.into_values().collect())
    }
    /// Forget the paths that no row uses. This reads all days and spans.
    pub async fn forget_unused(&self) -> Result<usize> {
        self.convert().await?;
        let _only = self.state.writer.lock().await;
        for _ in 0..32 {
            let mut used = BTreeSet::new();
            let mut unused = BTreeMap::new();
            let mut failure = None;
            let all = |namespace| under(namespace, String::new());
            let ranges = [all(DAYS), all(SPANS), all(PATHS), all(LABELS)];
            let mut labels = BTreeSet::new();
            let mut each = |range: usize, entry: Entry| {
                match range {
                    2 => {
                        unused.insert(entry.key, entry.revision);
                        return;
                    }
                    3 => {
                        labels.insert(entry.key);
                        return;
                    }
                    _ => {}
                }
                match BTreeMap::<String, String>::deserialize(&entry.value["dimensions"]) {
                    Ok(paths) => {
                        used.extend(paths.iter().map(|(name, path)| known_key(path, name)))
                    }
                    Err(error) => failure = Some(error),
                }
            };
            self.store.visit(&ranges, &mut each).await?;
            if let Some(error) = failure {
                return Err(error).context("invalid analytics record");
            }
            unused.retain(|key, _| !used.contains(key));
            if unused.is_empty() {
                return Ok(0);
            }
            let mut batch = Batch::default();
            let count = unused.len();
            for (key, revision) in unused {
                batch.guard(PATHS, &key, revision);
                batch.delete(PATHS, key.clone());
                if labels.contains(&key) {
                    batch.delete(LABELS, key);
                }
            }
            match self.store.commit(batch.commit()).await {
                Err(e) if e.is_conflict() => continue,
                result => result?,
            };
            return Ok(count);
        }
        bail!("analytics source contention")
    }
    /// This source and all sources below it.
    pub async fn sources(&self, source: &str) -> Result<Vec<String>> {
        self.convert().await?;
        let below = format!("{source}/");
        let name = part(source);
        let ranges = [
            keys(HEADS, name.clone(), format!("{name}{END}")),
            under(HEADS, opening(&below)),
        ];
        let heads = self.read::<Head>(&ranges).await?.into_iter();
        let names = heads.map(|(_, head)| head.source);
        Ok(names
            .filter(|name| name == source || name.starts_with(&below))
            .collect())
    }

    /// Give each row of an earlier version its own record. A commit moves some
    /// rows of one source, and the last one of a source deletes the old value.
    /// So it can stop at any time and continue later. Nobody reads the rows
    /// before the end, which hides a source that is only half done.
    pub async fn convert(&self) -> Result<()> {
        if self.state.current.load(Ordering::Acquire) {
            return Ok(());
        }
        let _only = self.state.writer.lock().await;
        if self.state.current.load(Ordering::Acquire) {
            return Ok(());
        }
        let (mut started, mut again) = (false, false);
        while let Some(old) = self.store.scan(EARLIER, "", None, 1).await?.pop() {
            if !std::mem::replace(&mut started, true) {
                tracing::info!("preparing the stored analytics rows for this version");
            }
            match self.convert_source(old, again).await {
                Err(error) => match error.downcast_ref::<ph_store::StoreError>() {
                    Some(conflict) if conflict.is_conflict() => again = true,
                    _ => return Err(error.context("could not prepare the stored analytics rows")),
                },
                Ok(()) => again = false,
            }
        }
        if started {
            let mut commit = Commit::default();
            self.store
                .commit(commit.delete(EARLIER_REVISION, "sources").clone())
                .await?;
        }
        self.state.current.store(true, Ordering::Release);
        Ok(())
    }
    async fn convert_source(&self, old: Entry, again: bool) -> Result<()> {
        let rows: Vec<Series> = serde_json::from_value(old.value)?;
        let mut progress = self.store.get(CONVERTED, &old.key).await?;
        let mut done = match &progress.value {
            Some(done) => usize::deserialize(done)?,
            None => 0,
        };
        loop {
            let next = rows.len().min(done + PAGE);
            let mut additions = Additions::default();
            for row in rows.get(done..next).context("invalid conversion")? {
                additions.push(row.clone(), None);
            }
            let mut batch = Batch::default();
            self.stage(&additions, false, again, &mut batch).await?;
            batch.guard(EARLIER, &old.key, old.revision);
            batch.guard(CONVERTED, &old.key, progress.revision);
            let last = next == rows.len();
            if last {
                batch.delete(EARLIER, old.key.clone());
                batch.delete(CONVERTED, old.key.clone());
            } else {
                batch.set(CONVERTED, old.key.clone(), next)?;
            }
            self.store.commit(batch.commit()).await?;
            if last {
                return Ok(());
            }
            done = next;
            progress.revision += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_keep_the_order_and_the_limits() {
        let long = "é".repeat(700);
        for text in ["a/b", "a\0b", "a\u{1}b", "\u{10ffff}", &long] {
            let key = part(text);
            assert!(key.len() <= SHOWN + 65 && !key.contains(['\0', END, LAST]));
            assert!(key.starts_with(&opening(text)));
            let below = format!("{text}/c");
            assert!(part(&below).starts_with(&opening(&format!("{text}/"))));
            assert_ne!(part(&below), key);
        }
        assert_ne!(part("a\0b"), part("a\u{1}b"));
        assert_eq!(bare("a/b//"), "a/b");
        assert_eq!(bare("/"), "/");
    }
}
