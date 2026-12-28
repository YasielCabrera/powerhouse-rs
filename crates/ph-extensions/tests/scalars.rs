//! The entry of a package with its scalars.
use crate::support::{Place, on_each_host, root};
use anyhow::{Context, Result};
use ph_api::Subgraph;
use ph_extensions::*;

on_each_host! {
    a_scalar_gives_the_value_of_its_schema_or_the_reason,
}

async fn a_scalar_gives_the_value_of_its_schema_or_the_reason(place: Place) -> Result<()> {
    let path = "./crates/ph-extensions/tests/fixtures/scalars.ts";
    let entry = place.entry(path, "*", "scalars", json!({}))?;
    let options = NodeOptions {
        project_root: root(),
        output: ph_extensions::Output::Print,
        ..Default::default()
    };
    let graph = NodeGraph::open(entry, options).await?;
    let mut lines: Vec<_> = graph.sdl().lines().collect();
    lines.sort_unstable();
    let expected = [
        r#""Letters and a \"number\"""#,
        "scalar Big",
        "scalar Counted",
        "scalar Growing",
        "scalar Range",
        "scalar Sku",
    ];
    assert_eq!(lines, expected);
    let scalars = graph.scalars().context("no scalars")?;
    // The reasons are the ones of TypeScript.
    let cases = [
        ("Sku", json!(" ab-1 "), Ok(json!("AB-1"))),
        ("Sku", json!("ab"), Err("Sku: ✖ no SKU")),
        (
            "Range",
            json!({"from":1,"to-day":[2]}),
            Ok(json!({"from":1,"to-day":[2]})),
        ),
        (
            "Range",
            json!({"from":1,"to-day":[2,"3"]}),
            Err("Range: ✖ Invalid input: expected number, received string\n  → at [\"to-day\"][1]"),
        ),
        (
            "Growing",
            json!("a"),
            Err(
                "Growing: the schema must accept its own output unchanged, but \"a!\" parses to \"a!!\".",
            ),
        ),
        (
            "Big",
            json!("7"),
            Err("Big: the schema output is not JSON: 7n"),
        ),
        (
            "Counted",
            json!("7"),
            Err(
                "Counted: the schema must accept its own output unchanged, but 7 fails it: ✖ Invalid input: expected string, received number",
            ),
        ),
    ];
    let values = cases
        .iter()
        .map(|(name, value, _)| ((*name).to_owned(), value.clone()));
    let answers = scalars.parse(values.collect()).await?;
    for ((name, _, expected), answer) in cases.into_iter().zip(answers) {
        assert_eq!(answer, expected.map_err(str::to_owned), "{name}");
    }
    graph.close().await
}
