//! Time series over durable sources or reversible document projections.
//! The wire graph matches the Powerhouse analytics subgraph. All arithmetic
//! uses finite f64 values, mirroring GraphQL Float and JavaScript Number.
mod calendar;
#[cfg(not(target_arch = "wasm32"))]
mod graph;
mod path;
mod query;
mod rows;
mod service;
mod sources;

pub use calendar::{Calendar, Granularity, Instant, parse};
pub use query::{Operator, combine, multi_currency, query};
pub use sources::{Analytics, SourceChange};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
pub struct Dimension {
    pub path: String,
    pub label: String,
    pub description: String,
    pub icon: String,
}
impl Dimension {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            ..Default::default()
        }
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Parameters {
    pub cliff: Option<String>,
}
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub enum Function {
    #[default]
    Single,
    DssVest,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Series {
    pub source: String,
    pub start: String,
    pub end: Option<String>,
    pub metric: String,
    pub value: f64,
    pub unit: Option<String>,
    #[serde(default, rename = "fn")]
    pub function: Function,
    #[serde(default)]
    pub params: Option<Parameters>,
    pub dimensions: BTreeMap<String, Dimension>,
}

impl Series {
    pub fn single(
        source: impl Into<String>,
        start: impl Into<String>,
        metric: impl Into<String>,
        value: f64,
    ) -> Self {
        Self {
            source: source.into(),
            start: start.into(),
            metric: metric.into(),
            value,
            ..Default::default()
        }
    }
    pub fn dimension(mut self, name: impl Into<String>, path: impl Into<String>) -> Self {
        self.dimensions.insert(name.into(), Dimension::new(path));
        self
    }
    pub fn unit(mut self, unit: impl Into<String>) -> Self {
        self.unit = Some(unit.into());
        self
    }
    /// The name under which a query finds a metric. TypeScript stores the
    /// Pascal case of the name that a package writes, and queries by that.
    pub(crate) fn name_metric(&mut self) {
        let name = ph_sdk::model::pascal_case(&self.metric);
        if !name.is_empty() {
            self.metric = name;
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.source.is_empty() && self.source.len() <= 1024,
            "invalid analytics series"
        );
        self.check()
    }
    /// Everything that a query depends on, which is all except the source.
    pub(crate) fn check(&self) -> Result<()> {
        ensure!(
            !self.metric.is_empty() && self.value.is_finite(),
            "invalid analytics series"
        );
        let start = parse(&self.start)?;
        let end = self.end.as_deref().map(parse).transpose()?;
        if matches!(self.function, Function::DssVest) {
            ensure!(
                end.is_some_and(|x| x > start),
                "a vest needs a positive time span"
            );
        }
        if let Some(cliff) = self.params.as_ref().and_then(|p| p.cliff.as_deref()) {
            parse(cliff)?;
        }
        ensure!(
            self.dimensions.len() <= 64
                && self
                    .dimensions
                    .iter()
                    .all(|(k, v)| !k.is_empty() && !v.path.is_empty()),
            "invalid dimensions"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Filter {
    pub start: Option<String>,
    pub end: Option<String>,
    pub granularity: Granularity,
    pub metrics: Vec<String>,
    pub dimensions: Vec<Selection>,
    pub currency: Option<String>,
    pub conversions: Vec<Conversion>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Selection {
    pub name: String,
    pub select: String,
    pub lod: usize,
}
impl Selection {
    pub fn new(name: impl Into<String>, select: impl Into<String>, lod: usize) -> Self {
        Self {
            name: name.into(),
            select: select.into(),
            lod,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Conversion {
    pub metric: String,
    pub source_currency: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Period {
    pub period: String,
    pub start: String,
    pub end: String,
    pub rows: Vec<Row>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Row {
    pub dimensions: Vec<SelectedDimension>,
    pub metric: String,
    pub unit: Option<String>,
    /// NaN if the price for a conversion is missing. JSON has null for it.
    #[serde(deserialize_with = "or_nan")]
    pub value: f64,
    pub sum: f64,
}
fn or_nan<'de, D: serde::Deserializer<'de>>(value: D) -> Result<f64, D::Error> {
    Ok(Option::deserialize(value)?.unwrap_or(f64::NAN))
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SelectedDimension {
    pub name: String,
    #[serde(flatten)]
    pub dimension: Dimension,
}
