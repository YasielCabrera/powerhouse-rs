//! JSONL adapter for the independent TypeScript analytics comparison.
use anyhow::Result;
use ph_analytics::{Calendar, Filter, Series, multi_currency, query};
use serde::Deserialize;
use std::io::{self, BufRead};

#[derive(Deserialize)]
struct Case {
    series: Vec<Series>,
    filter: Filter,
}
fn main() -> Result<()> {
    for line in io::stdin().lock().lines() {
        let case: Case = serde_json::from_str(&line?)?;
        let periods = if case.filter.conversions.is_empty() {
            query(&case.series, &case.filter, Calendar::Powerhouse)?
        } else {
            multi_currency(&case.series, &case.filter)?
        };
        println!("{}", serde_json::to_string(&periods)?);
    }
    Ok(())
}
