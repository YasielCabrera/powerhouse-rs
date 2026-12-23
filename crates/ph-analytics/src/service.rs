//! Request-scoped IAnalyticsStore adapter. Source writes go through the same
//! compare-and-swap updates as native processors. Dimensions live with series.
use crate::sources::Access;
use crate::{Analytics, Series, parse, path, rows::Need};
use anyhow::{Context, Result, bail, ensure};
#[cfg(not(target_arch = "wasm32"))]
use async_trait::async_trait;
#[cfg(not(target_arch = "wasm32"))]
use ph_api::{PackageService, RequestContext};
use ph_sdk::Fault;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
#[derive(Deserialize)]
struct Query {
    metrics: Vec<String>,
    end: Option<String>,
    currency: Option<String>,
    #[serde(default)]
    select: BTreeMap<String, Vec<String>>,
}
impl Analytics {
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn dimensions(&self, ctx: &RequestContext) -> Result<Value> {
        self.dimensions_for(Access::Request(ctx)).await
    }
    async fn dimensions_for(&self, ctx: Access<'_>) -> Result<Value> {
        let mut groups = BTreeMap::<String, Vec<Value>>::new();
        for (name, value) in self.paths(ctx).await? {
            if !matches!(value.path.as_str(), "" | "/") {
                groups.entry(name).or_default().push(json!(value));
            }
        }
        let groups = groups.into_iter();
        Ok(groups
            .map(|(name, values)| json!({"name":name,"values":values}))
            .collect())
    }
    async fn matching(&self, ctx: Access<'_>, q: Query) -> Result<Value> {
        let need = Need {
            metrics: q.metrics.iter().cloned().collect(),
            start: None,
            end: q.end.as_deref().map(parse).transpose()?,
            select: q.select.clone().into_iter().collect(),
        };
        let mut rows = vec![];
        // The lower bound is intentionally applied later by the time-series
        // engine. Earlier values can still contribute to a period's balance.
        for mut s in self.load(ctx, &need).await? {
            if let Some(currency) = q.currency.as_deref().filter(|v| !v.is_empty() && *v != "*")
                && !s
                    .unit
                    .as_deref()
                    .is_some_and(|v| path::selected(v, currency))
            {
                continue;
            }
            if !q.select.iter().all(|(name, paths)| {
                paths.is_empty()
                    || s.dimensions
                        .get(name)
                        .is_some_and(|d| paths.iter().any(|p| path::selected(&d.path, p)))
            }) {
                continue;
            }
            s.dimensions.retain(|k, _| q.select.contains_key(k));
            rows.push((parse(&s.start)?, s));
        }
        rows.sort_by_key(|(time, _)| *time);
        Ok(json!(
            rows.into_iter().map(|(_, s)| s).collect::<Vec<Series>>()
        ))
    }
}
#[cfg(not(target_arch = "wasm32"))]
#[async_trait]
impl PackageService for Analytics {
    async fn call(
        &self,
        ctx: &RequestContext,
        method: &str,
        input: Value,
        write: bool,
    ) -> Result<Value> {
        // The rows are the output of a processor, like its tables. They need
        // no right to change documents.
        let write = write || ctx.is_server();
        self.action(Access::Request(ctx), method, input, write)
            .await
    }
}
impl Analytics {
    /// Only for host code that already owns the local Reactor. Remote
    /// package calls must enter through the authorized service instead.
    pub async fn local_call(&self, method: &str, input: Value, write: bool) -> Result<Value> {
        self.action(self.owner(), method, input, write).await
    }
    async fn action(
        &self,
        ctx: Access<'_>,
        method: &str,
        input: Value,
        write: bool,
    ) -> Result<Value> {
        ctx.check()?;
        match method {
            "add" if write => {
                let series: Vec<Series> = serde_json::from_value(input)?;
                self.add_series_values(&series).await?;
                Ok(Value::Null)
            }
            "clear" if write => {
                let source = input.as_str().context("missing source path")?;
                ensure!(!source.is_empty(), "missing source");
                Ok(json!(self.clear_below(source).await?))
            }
            "clearEmpty" if write => Ok(json!(self.rows().forget_unused().await?)),
            "dimensions" => self.dimensions_for(ctx).await,
            "matching" => self.matching(ctx, serde_json::from_value(input)?).await,
            _ => bail!(Fault::FORBIDDEN.because("unavailable analytics method")),
        }
    }
}
