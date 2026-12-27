//! The instruments, and what they measured since the last export.
use super::{attributes, lock, nanos};
use opentelemetry::{
    KeyValue,
    metrics::{
        Counter, Gauge, Histogram, HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter,
        SyncInstrument,
    },
};
use serde_json::{Value as Json, json};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, hash_map::Entry},
    sync::{Arc, Mutex},
    time::SystemTime,
};

/// So many different sets of labels can one instrument have. The rest is
/// counted together, as in the libraries of OpenTelemetry.
const SETS: usize = 1000;
const REST: &str = "otel.metric.overflow";
/// The limits of the parts of a histogram, from the specification.
const BOUNDS: [f64; 15] = [
    0., 5., 10., 25., 50., 75., 100., 250., 500., 750., 1000., 2500., 5000., 7500., 10000.,
];
const DELTA: u8 = 1;

type Text = Cow<'static, str>;

#[derive(Clone, Default)]
pub(super) struct Metrics(Arc<Mutex<State>>);
#[derive(Default)]
struct State {
    batch: Batch,
    news: bool,
}
impl Metrics {
    pub fn meter(&self, scope: &'static str) -> Meter {
        let of = self.clone();
        Meter::new(Arc::new(Scope { of, scope }))
    }
    pub fn has_news(&self) -> bool {
        lock(&self.0).news
    }
    /// What happened since the last call, if something did.
    pub fn take(&self) -> Option<Batch> {
        let mut state = lock(&self.0);
        state.news = false;
        let batch = std::mem::take(&mut state.batch);
        (!batch.instruments.is_empty()).then_some(batch)
    }
    /// The batch did not arrive. It goes out together with the next one.
    pub fn give_back(&self, earlier: Batch) {
        let batch = &mut lock(&self.0).batch;
        batch.since = earlier.since;
        for (name, earlier) in earlier.instruments {
            let points = batch.instruments.entry(name).or_insert_with(|| Points {
                unit: earlier.unit.clone(),
                sets: HashMap::new(),
            });
            for (labels, point) in earlier.sets {
                points.at(labels, |now| match now {
                    None => point,
                    Some(now) => now.after(point),
                });
            }
        }
    }
}
/// A meter for a server that sends no metrics.
pub(super) fn nothing() -> Meter {
    struct Nothing;
    impl InstrumentProvider for Nothing {}
    Meter::new(Arc::new(Nothing))
}

pub(super) struct Batch {
    since: SystemTime,
    instruments: BTreeMap<(&'static str, Text), Points>,
}
impl Default for Batch {
    fn default() -> Self {
        Self {
            since: opentelemetry::time::now(),
            instruments: BTreeMap::new(),
        }
    }
}
impl Batch {
    /// The list `scopeMetrics`.
    pub fn json(&self, now: SystemTime) -> Json {
        let mut scopes = BTreeMap::<_, Vec<Json>>::new();
        for ((scope, name), points) in &self.instruments {
            let metric = points.json(name, &nanos(self.since), &nanos(now));
            scopes.entry(scope).or_default().push(metric);
        }
        let scopes = scopes.into_iter();
        scopes
            .map(|(name, metrics)| json!({ "scope": { "name": name }, "metrics": metrics }))
            .collect()
    }
}

/// The values of one instrument, by their labels.
struct Points {
    unit: Text,
    sets: HashMap<Vec<KeyValue>, Point>,
}
#[derive(Clone, Copy)]
enum Number {
    Whole(u64),
    Real(f64),
}
impl Number {
    fn json(self) -> (&'static str, Json) {
        match self {
            Self::Whole(value) => ("asInt", value.to_string().into()),
            Self::Real(value) => ("asDouble", value.into()),
        }
    }
}
enum Point {
    Count(u64),
    Last(Number),
    Spread(Box<Spread>),
}
struct Spread {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    parts: [u64; BOUNDS.len() + 1],
}
impl Point {
    /// This point and an earlier one together.
    fn after(self, earlier: Self) -> Self {
        match (self, earlier) {
            (Self::Count(a), Self::Count(b)) => Self::Count(a + b),
            (Self::Spread(mut a), Self::Spread(b)) => {
                a.count += b.count;
                a.sum += b.sum;
                a.min = a.min.min(b.min);
                a.max = a.max.max(b.max);
                a.parts.iter_mut().zip(b.parts).for_each(|(a, b)| *a += b);
                Self::Spread(a)
            }
            (now, _) => now,
        }
    }
    fn one(value: f64) -> Self {
        let mut parts = [0; BOUNDS.len() + 1];
        parts[BOUNDS.partition_point(|bound| *bound < value)] = 1;
        Self::Spread(Box::new(Spread {
            count: 1,
            sum: value,
            min: value,
            max: value,
            parts,
        }))
    }
}
impl Points {
    /// Set the point with these labels, or the one for the rest.
    fn at(&mut self, labels: Vec<KeyValue>, value: impl FnOnce(Option<Point>) -> Point) {
        let full = self.sets.len() >= SETS && !self.sets.contains_key(&labels);
        let labels = match full {
            true => vec![KeyValue::new(REST, true)],
            false => labels,
        };
        match self.sets.entry(labels) {
            Entry::Occupied(entry) => {
                let (labels, now) = entry.remove_entry();
                self.sets.insert(labels, value(Some(now)));
            }
            Entry::Vacant(entry) => drop(entry.insert(value(None))),
        }
    }
    fn json(&self, name: &str, since: &str, now: &str) -> Json {
        let mut kind = "gauge";
        let points = self.sets.iter().map(|(labels, point)| {
            let mut json = json!({ "attributes": attributes(labels), "timeUnixNano": now });
            match point {
                Point::Last(value) => {
                    let (form, value) = value.json();
                    json[form] = value;
                }
                Point::Count(count) => {
                    kind = "sum";
                    json["startTimeUnixNano"] = since.into();
                    json["asInt"] = count.to_string().into();
                }
                Point::Spread(spread) => {
                    kind = "histogram";
                    json["startTimeUnixNano"] = since.into();
                    json["count"] = spread.count.to_string().into();
                    json["sum"] = spread.sum.into();
                    json["min"] = spread.min.into();
                    json["max"] = spread.max.into();
                    json["explicitBounds"] = json!(BOUNDS);
                    let parts = spread.parts.iter().map(u64::to_string);
                    json["bucketCounts"] = parts.collect();
                }
            }
            json
        });
        let mut data = json!({ "dataPoints": points.collect::<Vec<_>>() });
        if kind != "gauge" {
            data["aggregationTemporality"] = DELTA.into();
        }
        if kind == "sum" {
            data["isMonotonic"] = true.into();
        }
        let mut metric = json!({ "name": name, "unit": self.unit });
        metric[kind] = data;
        metric
    }
}

struct Scope {
    of: Metrics,
    scope: &'static str,
}
#[derive(Clone, Copy)]
enum Kind {
    Count,
    Last,
    Spread,
}
struct Instrument {
    of: Metrics,
    name: (&'static str, Text),
    unit: Text,
    kind: Kind,
}
impl Instrument {
    fn add(&self, value: Number, labels: &[KeyValue]) {
        let mut labels = labels.to_vec();
        labels.sort_by(|a, b| a.key.cmp(&b.key));
        let real = match value {
            Number::Whole(value) => value as f64,
            Number::Real(value) => value,
        };
        let point = match (self.kind, value) {
            // JSON has no form for these, and they say nothing.
            _ if !real.is_finite() => return,
            (Kind::Last, value) => Point::Last(value),
            (Kind::Count, Number::Whole(value)) => Point::Count(value),
            (Kind::Count | Kind::Spread, _) => Point::one(real),
        };
        let mut state = lock(&self.of.0);
        state.news |= !matches!(self.kind, Kind::Last);
        let instruments = &mut state.batch.instruments;
        let points = instruments
            .entry(self.name.clone())
            .or_insert_with(|| Points {
                unit: self.unit.clone(),
                sets: HashMap::new(),
            });
        points.at(labels, |earlier| match earlier {
            None => point,
            Some(earlier) => point.after(earlier),
        });
    }
}
impl SyncInstrument<u64> for Instrument {
    fn measure(&self, value: u64, labels: &[KeyValue]) {
        self.add(Number::Whole(value), labels);
    }
}
impl SyncInstrument<f64> for Instrument {
    fn measure(&self, value: f64, labels: &[KeyValue]) {
        self.add(Number::Real(value), labels);
    }
}
impl Scope {
    fn instrument(&self, name: Text, unit: Option<Text>, kind: Kind) -> Arc<Instrument> {
        Arc::new(Instrument {
            of: self.of.clone(),
            name: (self.scope, name),
            unit: unit.unwrap_or_default(),
            kind,
        })
    }
}
/// These are the kinds that this project uses. The others measure nothing.
impl InstrumentProvider for Scope {
    fn u64_counter(&self, it: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
        Counter::new(self.instrument(it.name, it.unit, Kind::Count))
    }
    fn u64_gauge(&self, it: InstrumentBuilder<'_, Gauge<u64>>) -> Gauge<u64> {
        Gauge::new(self.instrument(it.name, it.unit, Kind::Last))
    }
    fn f64_gauge(&self, it: InstrumentBuilder<'_, Gauge<f64>>) -> Gauge<f64> {
        Gauge::new(self.instrument(it.name, it.unit, Kind::Last))
    }
    fn u64_histogram(&self, it: HistogramBuilder<'_, Histogram<u64>>) -> Histogram<u64> {
        Histogram::new(self.instrument(it.name, it.unit, Kind::Spread))
    }
    fn f64_histogram(&self, it: HistogramBuilder<'_, Histogram<f64>>) -> Histogram<f64> {
        Histogram::new(self.instrument(it.name, it.unit, Kind::Spread))
    }
}
