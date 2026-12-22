use crate::{Analytics, Calendar, Filter, multi_currency, query};
use anyhow::{Result, bail, ensure};
use ph_api::{FieldRequest, RequestContext, Subgraph, Value, async_trait, json};

#[async_trait]
impl Subgraph for Analytics {
    fn name(&self) -> &str {
        "analytics"
    }
    fn sdl(&self) -> &str {
        include_str!("analytics.graphql")
    }
    fn custom_field(&self, parent: &str, _: &str) -> bool {
        parent == "AnalyticsQuery"
    }
    async fn resolve(&self, ctx: &RequestContext, r: FieldRequest) -> Result<Value> {
        if !ctx.is_admin()? {
            ensure!(ctx.user().is_some(), "UNAUTHENTICATED");
            bail!("FORBIDDEN")
        }
        match r.field.as_str() {
            "analytics" => Ok(json!({})),
            "metrics" => Ok(json!([
                "Actuals",
                "AuditorNetOutflow",
                "Budget",
                "Contributors",
                "Count",
                "DailyDaiPriceChange",
                "DailyEthPriceChange",
                "DailyMkrPriceChange",
                "DailyUsdcPriceChange",
                "DailyUsdpPriceChange",
                "Forecast",
                "PaymentsOffChainIncluded",
                "PaymentsOnChain",
                "ProtocolNetOutflow"
            ])),
            "currencies" => Ok(json!(["DAI", "FTE", "GUSD", "MKR", "USDC", "USDP", "USDT"])),
            "dimensions" => self.dimensions(ctx).await,
            "series" | "multiCurrencySeries" => {
                let Some(mut args) = r.arguments["filter"].as_object().cloned() else {
                    return Ok(json!([]));
                };
                args.retain(|_, v| !v.is_null());
                let filter = serde_json::from_value::<Filter>(Value::Object(args))?;
                let rows = self.load(crate::sources::Access::Request(ctx)).await?;
                let multi = r.field == "multiCurrencySeries";
                let data = tokio::task::spawn_blocking(move || {
                    if multi {
                        multi_currency(&rows, &filter)
                    } else {
                        query(&rows, &filter, Calendar::Powerhouse)
                    }
                })
                .await??;
                Ok(serde_json::to_value(data)?)
            }
            _ => bail!("unexpected analytics field"),
        }
    }
}
