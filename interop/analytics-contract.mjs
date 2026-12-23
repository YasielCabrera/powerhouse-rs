// Write the same analytics rows into the real TypeScript store and into Rust,
// and compare the answers of both GraphQL graphs.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { PGlite } from "@electric-sql/pglite";
import { BrowserAnalyticsStore } from "@powerhousedao/analytics-engine-browser";
import {
  AnalyticsPath,
  AnalyticsQueryEngine,
} from "@powerhousedao/analytics-engine-core";
import {
  AnalyticsModel,
  AnalyticsResolvers,
  typedefs,
} from "@powerhousedao/analytics-engine-graphql";
import { buildSchema, graphql } from "graphql";
import { DateTime } from "luxon";
import { analyticsAdapter } from "../crates/ph-extensions/analytics.mjs";

const path = AnalyticsPath.fromString;
const date = (v) => (v ? DateTime.fromISO(v, { zone: "utc" }) : null);
/** A row as a package writes it. */
const row = (start, value, dimensions, extra = {}) => ({
  source: path("plan/1"),
  metric: "Budget",
  start: date(start),
  value,
  fn: "Single",
  unit: "DAI",
  dimensions: Object.fromEntries(
    Object.entries(dimensions).map(([name, text]) => [name, path(text)]),
  ),
  ...extra,
});

const PERIODS =
  "{period start end rows{dimensions{name path label description icon} metric unit value sum}}";
const ask = (field, type) => ({
  query: `query($filter:${type}){analytics{${field}(filter:$filter)${PERIODS}}}`,
});
const series = (filter) => ({
  ...ask("series", "AnalyticsFilter"),
  variables: { filter },
});
const converted = (filter) => ({
  ...ask("multiCurrencySeries", "MultiCurrencyConversions"),
  variables: { filter },
});

/** Rows of a case, its queries, and what the console says about it. */
const cases = [];
function check(title, inputs, queries) {
  cases.push({ title, inputs, queries });
}

{
  const team = (start, value, name, extra) =>
    row(start, value, { team: "dev/" + name }, extra);
  const rows = [
    team("2023-12-31", 4, "mobile"),
    team("2024-02-15", 24, "web", {
      end: date("2024-03-03"),
      fn: "DssVest",
      params: { cliff: "2024-02-29" },
    }),
    team("2024-02-29T02:00:00+02:00", 8, "mobile"),
    team("2024-03-01", 3, "web"),
    team("2024-04-01", 6, "backend"),
    team("2024-07-01", -9, "backend"),
    team("2025-01-01", 14, "backend"),
    team("2025-01-01", 4, "web", { unit: "MKR" }),
    row("2023-12-30", 5, { priceData: "atlas" }, { metric: "MkrRate" }),
  ];
  const queries = [];
  for (const [granularity, start, end] of [
    ["hourly", "2024-02-28T22:27:00Z", "2024-02-29T03:11:00Z"],
    ["daily", "2024-02-27", "2024-03-01T12:00:00Z"],
    ["weekly", "2024-12-27", "2025-01-12"],
    ["monthly", "2024-02-29", "2024-08-14"],
    ["quarterly", "2024-03-11", "2025-03-14"],
    ["semiAnnual", "2024-02-11", "2025-03-01"],
    ["annual", "2023-11-01", "2025-02-02"],
    ["total", "2024-02-29", "2025-01-01"],
    ["monthly", "2024-02-29", "2024-02-29"],
    ["daily", "2025-01-01", "2025-01-03"],
  ]) {
    for (const lod of [1, 2, 3]) {
      const filter = {
        start,
        end,
        granularity,
        metrics: ["Budget"],
        currency: "DAI",
        dimensions: [{ name: "team", select: "dev", lod }],
      };
      const conversions = [{ sourceCurrency: "MKR", metric: "MkrRate" }];
      queries.push(
        start === "2025-01-01"
          ? converted({ ...filter, conversions })
          : series(filter),
      );
    }
  }
  check(
    "8 periods, vesting, UTC, grouping and currency conversion",
    rows,
    queries,
  );
}
{
  const metric = (name, value) =>
    row("2024-02-01", value, { team: "ops" }, { metric: name });
  const count = (metrics) =>
    series({
      start: "2024-01-01",
      end: "2024-12-31",
      metrics,
      dimensions: [{ name: "team", select: "ops", lod: 1 }],
    });
  check(
    "metric names in Pascal case",
    [
      metric("open_tasks", 2),
      metric("doc-count", 5),
      metric("MKR rate v2", 7),
      metric("ETHPrice2x", 11),
      metric("Budget", 13),
    ],
    [
      count(["OpenTasks"]),
      count(["DocCount"]),
      count(["open_tasks"]),
      count(["MkrRateV2", "EthPrice2x", "EthPrice_2x", "Budget"]),
    ],
  );
}

const schema = buildSchema("scalar DateTime type Query " + typedefs);
for (const [type, fields] of Object.entries(AnalyticsResolvers))
  for (const [name, resolve] of Object.entries(fields))
    schema.getType(type).getFields()[name].resolve = resolve;

/** The calls that the adapter of a package sends to Rust. */
async function calls(inputs) {
  const sent = [];
  const store = analyticsAdapter(async (_, method, input) => {
    sent.push([method, input]);
  });
  await store.addSeriesValues(inputs);
  return sent;
}
async function typescript({ inputs, queries }) {
  const pgLite = new PGlite();
  const store = new BrowserAnalyticsStore({ pgLite });
  await store.init();
  await store.addSeriesValues(inputs);
  const Analytics = new AnalyticsModel(new AnalyticsQueryEngine(store));
  const contextValue = { dataSources: { db: { Analytics } } };
  const answers = [];
  for (const { query, variables } of queries) {
    const answer = await graphql({
      schema,
      source: query,
      variableValues: variables,
      contextValue,
    });
    const [error] = answer.errors ?? [];
    answers.push(error ? { error: error.message } : answer.data.analytics);
  }
  await store.destroy();
  return answers;
}
async function rust(cases) {
  const input = [];
  for (const { inputs, queries } of cases)
    input.push(JSON.stringify({ calls: await calls(inputs), queries }) + "\n");
  const ran = spawnSync(
    process.env.PH_ANALYTICS_DRIVER ?? "target/debug/examples/series",
    [],
    { input: input.join(""), encoding: "utf8" },
  );
  if (ran.error) throw ran.error;
  assert.equal(ran.status, 0, ran.stderr);
  return ran.stdout.trim().split("\n").map(JSON.parse);
}
/** Without the order of rows, which TypeScript takes from its row numbers. */
function canonical(answer) {
  const round = (n) => (n === null ? null : +n.toFixed(10));
  const place = ({ dimensions, metric, unit }) =>
    JSON.stringify([dimensions.map((d) => d.path), metric, unit]);
  const result = JSON.parse(JSON.stringify(answer));
  for (const periods of [result.series, result.multiCurrencySeries])
    for (const period of periods ?? []) {
      period.rows = period.rows
        .map((r) => ({ ...r, value: round(r.value), sum: round(r.sum) }))
        .sort((a, b) => (place(a) < place(b) ? -1 : 1));
    }
  return result;
}

const [ours, theirs] = await Promise.all([
  rust(cases),
  Promise.all(cases.map(typescript)),
]);
for (const [i, { title, queries }] of cases.entries()) {
  for (const [n, { variables }] of queries.entries()) {
    const label = title + ": " + JSON.stringify(variables);
    assert.deepEqual(canonical(ours[i][n]), canonical(theirs[i][n]), label);
  }
  console.log("PASS analytics:", queries.length, "queries,", title);
}
