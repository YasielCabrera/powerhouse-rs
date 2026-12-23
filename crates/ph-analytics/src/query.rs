use crate::{
    Calendar, Dimension, Filter, Function, Instant, Period, Row, SelectedDimension, Selection,
    Series, calendar::iso, parse, path, rows::Need,
};
use anyhow::{Context, Result, ensure};
use std::collections::{BTreeMap, BTreeSet};

struct Sample {
    start: Instant,
    end: Option<Instant>,
    cliff: Option<Instant>,
    amount: f64,
}
impl Sample {
    fn cumulative(&self, t: Instant) -> f64 {
        if t <= self.start || self.cliff.is_some_and(|c| t < c) {
            return 0.;
        }
        match self.end {
            Some(e) if t < e => {
                self.amount
                    * ((t - self.start).num_milliseconds() as f64
                        / (e - self.start).num_milliseconds() as f64)
            }
            _ => self.amount,
        }
    }
}
struct Group {
    row: Row,
    samples: Vec<Sample>,
}
type Key = (Vec<(String, String)>, String, Option<String>);
fn key(row: &Row) -> Key {
    (
        row.dimensions
            .iter()
            .map(|d| (d.name.clone(), d.dimension.path.clone()))
            .collect(),
        row.metric.clone(),
        row.unit.clone(),
    )
}

impl Filter {
    fn check(&self) -> Result<()> {
        ensure!(!self.dimensions.is_empty(), "No dimensions provided");
        let mut names = BTreeSet::new();
        ensure!(
            self.dimensions.len() <= 64
                && self
                    .dimensions
                    .iter()
                    .all(|d| d.lod <= 64 && names.insert(&d.name)),
            "duplicate dimension or excessive level of detail"
        );
        ensure!(
            self.conversions.len() <= 64,
            "too many currency conversions"
        );
        Ok(())
    }
    pub(crate) fn need(&self) -> Result<Need> {
        self.check()?;
        let rates = self.conversions.iter().map(|rate| &rate.metric);
        let paths = self.dimensions.iter();
        Ok(Need {
            metrics: self.metrics.iter().chain(rates).cloned().collect(),
            start: self.start.as_deref().map(parse).transpose()?,
            end: self.end.as_deref().map(parse).transpose()?,
            select: paths
                .map(|d| (d.name.clone(), vec![d.select.clone()]))
                .collect(),
        })
    }
}

pub fn query(series: &[Series], filter: &Filter, calendar: Calendar) -> Result<Vec<Period>> {
    filter.check()?;
    let start = filter.start.as_deref().map(parse).transpose()?;
    let end = filter.end.as_deref().map(parse).transpose()?;
    let metrics: BTreeSet<_> = filter.metrics.iter().collect();
    let mut first = None;
    let mut last = None;
    let mut groups = Vec::<Group>::new();
    let mut by_key = BTreeMap::<Key, usize>::new();
    let mut matching = vec![];
    for s in series {
        if !metrics.contains(&s.metric) {
            continue;
        }
        if let Some(unit) = filter
            .currency
            .as_deref()
            .filter(|c| !c.is_empty() && *c != "*")
            && !s
                .unit
                .as_ref()
                .is_some_and(|value| path::selected(value, unit))
        {
            continue;
        }
        if !filter.dimensions.iter().all(|d| {
            s.dimensions
                .get(&d.name)
                .is_some_and(|value| path::selected(&value.path, &d.select))
        }) {
            continue;
        }
        s.check()?;
        let time = parse(&s.start)?;
        if end.is_some_and(|t| time >= t) {
            continue;
        }
        matching.push((time, s));
    }
    matching.sort_by_key(|(t, _)| *t);
    let count = matching.len();
    for (time, s) in matching {
        let until = s.end.as_deref().map(parse).transpose()?;
        first.get_or_insert(time);
        last = Some(last.unwrap_or(time).max(until.unwrap_or(time)));
        let dimensions = filter
            .dimensions
            .iter()
            .map(|d| {
                let v = &s.dimensions[&d.name];
                SelectedDimension {
                    name: d.name.clone(),
                    dimension: Dimension {
                        path: path::reduce(&v.path, d.lod),
                        ..v.clone()
                    },
                }
            })
            .collect();
        let row = Row {
            dimensions,
            metric: s.metric.clone(),
            unit: s.unit.clone(),
            value: 0.,
            sum: 0.,
        };
        let idx = *by_key.entry(key(&row)).or_insert_with(|| {
            groups.push(Group {
                row,
                samples: vec![],
            });
            groups.len() - 1
        });
        groups[idx].samples.push(Sample {
            start: time,
            amount: s.value,
            end: match s.function {
                Function::DssVest => until,
                Function::Single => None,
            },
            cliff: match s.function {
                Function::DssVest => s
                    .params
                    .as_ref()
                    .and_then(|p| p.cliff.as_deref())
                    .map(parse)
                    .transpose()?,
                Function::Single => None,
            },
        });
    }
    let (Some(first), Some(last)) = (first, last) else {
        return Ok(vec![]);
    };
    let buckets =
        filter
            .granularity
            .periods(start.unwrap_or(first), end.unwrap_or(last), calendar)?;
    ensure!(
        count.saturating_mul(buckets.len()) <= 25_000_000
            && groups.len().saturating_mul(buckets.len()) <= 250_000,
        "reduce the analytics query range"
    );
    let mut results = Vec::with_capacity(buckets.len());
    for b in buckets {
        let mut rows = Vec::with_capacity(groups.len());
        for group in &groups {
            let mut row = group.row.clone();
            for sample in &group.samples {
                let sum = sample.cumulative(b.end);
                row.value += sum - sample.cumulative(b.start);
                row.sum += sum;
            }
            ensure!(
                row.value.is_finite() && row.sum.is_finite(),
                "non-finite analytics result"
            );
            rows.push(row);
        }
        results.push(Period {
            period: b.label,
            start: iso(b.start),
            end: iso(b.end),
            rows,
        });
    }
    Ok(results)
}

#[derive(Clone, Copy, Debug)]
pub enum Operator {
    Add,
    Subtract,
    Multiply,
    Divide,
}

/// Native compound queries align periods, metrics and dimension paths.
/// Scalar operands use the period's sole row. Division by zero is an error.
pub fn combine(
    left: &[Period],
    right: &[Period],
    op: Operator,
    use_sum: bool,
    currency: Option<&str>,
) -> Result<Vec<Period>> {
    let index: BTreeMap<_, _> = right.iter().map(|r| (&r.period, r)).collect();
    let mut result = left.to_vec();
    for p in &mut result {
        let operand = index.get(&p.period).context("missing operand period")?;
        ensure!(
            operand.start == p.start && operand.end == p.end,
            "period boundaries do not match"
        );
        match op {
            Operator::Add | Operator::Subtract => {
                let sign = if matches!(op, Operator::Add) { 1. } else { -1. };
                let mut keys: BTreeMap<_, _> = p
                    .rows
                    .iter()
                    .enumerate()
                    .map(|(i, r)| (key(r), i))
                    .collect();
                for r in &operand.rows {
                    let idx = *keys.entry(key(r)).or_insert_with(|| {
                        p.rows.push(Row {
                            value: 0.,
                            sum: 0.,
                            ..r.clone()
                        });
                        p.rows.len() - 1
                    });
                    p.rows[idx].value += sign * r.value;
                    p.rows[idx].sum += sign * r.sum;
                }
            }
            Operator::Multiply | Operator::Divide => {
                ensure!(operand.rows.len() == 1, "expected one scalar per period");
                let r = &operand.rows[0];
                let mut factor = if use_sum { r.sum } else { r.value };
                if matches!(op, Operator::Divide) {
                    ensure!(factor != 0., "analytics division by zero");
                    factor = 1. / factor;
                }
                for row in &mut p.rows {
                    row.value *= factor;
                    row.sum *= factor;
                }
            }
        }
        for r in &mut p.rows {
            if let Some(unit) = currency {
                r.unit = Some(unit.to_owned())
            }
            ensure!(
                r.value.is_finite() && r.sum.is_finite(),
                "non-finite compound result"
            );
        }
    }
    Ok(result)
}

/// Match the versioned TypeScript graph. Its vector operator currently returns
/// the last converted vector and marks the sum as -1. Use `combine` for explicit
/// native vector arithmetic. A period that the prices do not have gives NaN, which
/// JSON shows as null. With a `start`, the prices have each period of the query,
/// and the rate is 0 before the first price.
pub fn multi_currency(series: &[Series], filter: &Filter) -> Result<Vec<Period>> {
    let mut result = query(series, filter, Calendar::Powerhouse)?;
    for conversion in &filter.conversions {
        let source = Filter {
            currency: Some(conversion.source_currency.clone()),
            ..filter.clone()
        };
        let price = Filter {
            metrics: vec![conversion.metric.clone()],
            dimensions: vec![Selection::new("priceData", "atlas", 1)],
            ..filter.clone()
        };
        let prices = query(series, &price, Calendar::Powerhouse)?;
        let rates: BTreeMap<_, _> = prices
            .iter()
            .filter_map(|p| p.rows.first().map(|r| (&p.period, r.sum)))
            .collect();
        result = query(series, &source, Calendar::Powerhouse)?;
        for p in &mut result {
            // A period without a price has no value, not a wrong one.
            let rate = rates.get(&p.period).copied().unwrap_or(f64::NAN);
            for row in &mut p.rows {
                row.value *= rate;
                ensure!(
                    row.value.is_finite() || rate.is_nan(),
                    "non-finite converted value"
                );
                row.sum = -1.;
                if filter.currency.is_some() {
                    row.unit = filter.currency.clone()
                }
            }
        }
    }
    Ok(result)
}
