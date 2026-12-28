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

/** A difference that docs/differences.md lists, with both results. */
const differs = (query, rust, typescript) => ({
  ...query,
  differs: { rust, typescript },
});

const PATHS = {
  query: "{analytics{dimensions{name values{path label description icon}}}}",
};

/**
 * The rows of a case or what it does with a store, its queries, and what the
 * console says about it.
 */
const cases = [];
function check(title, inputs, queries) {
  const write =
    typeof inputs === "function"
      ? inputs
      : (store) => store.addSeriesValues(inputs);
  cases.push({ title, write, queries });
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
  const large = (day) => row(day, 1234567.89, { team: "ops" });
  check(
    "values with more than seven digits",
    [large("2024-02-01"), large("2024-02-02")],
    [
      differs(
        series({
          start: "2024-02-01",
          end: "2024-02-03",
          granularity: "daily",
          metrics: ["Budget"],
          dimensions: [{ name: "team", select: "ops", lod: 1 }],
        }),
        [
          "2024/02/01: ops 1234567.89 of 1234567.89",
          "2024/02/02: ops 1234567.89 of 2469135.78",
        ],
        [
          "2024/02/01: ops 1234567.9 of 1234567.9",
          "2024/02/02: ops 1234567.9 of 2469135.8",
        ],
      ),
    ],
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

{
  const team = (start, value) => row(start, value, { team: "ops" });
  const month = (filter) =>
    series({
      end: "2024-04-01",
      granularity: "monthly",
      metrics: ["Budget"],
      dimensions: [{ name: "team", select: "ops", lod: 1 }],
      ...filter,
    });
  const starts = [
    ...["2024", "2024-02", "20240201", "2024-W05", "2024W053", "2024-032"],
    ...["2024-02-01T00:00", "2024-02-01T00", "2024-02-01T000000.000"],
    ...["2024-02-10T02:30+02", "20240210T0230-0130", "2024-02-09T24:00"],
  ];
  check(
    "short ISO dates",
    [
      team("2024-01-02", 1),
      team("2024-01-30", 2),
      team("2024-02-01", 4),
      team("2024-02-10T02:00", 8),
      team("2024-03-31", 16),
    ],
    [
      ...starts.map((start) => month({ start })),
      month({ start: "2024", end: "2024-W06" }),
      ...["yesterday", "2024-02-30"].map((start) =>
        differs(month({ start }), `"${start}" is not an ISO date or time`, [
          "2024/01: ops 3 of 3",
          "2024/02: ops 12 of 15",
          "2024/03: ops 16 of 31",
        ]),
      ),
    ],
  );
}
{
  const team = (start, value, unit) =>
    row(start, value, { team: "ops" }, { unit });
  const price = (start, value) =>
    row(start, value, { priceData: "atlas" }, { metric: "MkrRate" });
  const months = (metric, start) =>
    converted({
      start,
      end: "2024-05-01",
      granularity: "monthly",
      metrics: ["Budget"],
      currency: "DAI",
      dimensions: [{ name: "team", select: "ops", lod: 1 }],
      conversions: [{ sourceCurrency: "MKR", metric }],
    });
  check(
    "a conversion without a price for the first month, and without any",
    [
      team("2024-01-05", 3, "MKR"),
      team("2024-02-05", 5, "MKR"),
      team("2024-03-05", 7, "MKR"),
      price("2024-02-01", 2),
      price("2024-03-01", 1),
    ],
    [months("MkrRate"), months("NoRate"), months("MkrRate", "2024-01-01")],
  );
}

{
  const rows = (source, dimensions, metadata) =>
    row("2024-02-01", 1, dimensions, {
      source: path(source),
      ...(metadata && {
        dimensionMetadata: { ...metadata, path: path(metadata.path) },
      }),
    });
  const both = series({
    start: "2024-01-01",
    end: "2025-01-01",
    metrics: ["Budget"],
    dimensions: [{ name: "team", select: "dev", lod: 2 }],
  });
  const plain = (store) =>
    store.addSeriesValues([
      rows("plan/1", { team: "dev/web", area: "north" }),
      rows("plan/1", { team: "dev/mobile" }),
    ]);
  const web = { path: "dev/web", label: "Web", icon: "web.svg" };
  check("paths without a label", plain, [PATHS, both]);
  check(
    "a label for a path that other rows use",
    async (store) => {
      await plain(store);
      await store.addSeriesValues([
        rows("plan/2", { team: "dev/api" }, web),
        rows("plan/2", { team: "dev/api" }, { path: "dev/api", label: "" }),
        rows("plan/2", { team: "dev/api" }, { path: "later", label: "No" }),
      ]);
      await store.addSeriesValue(rows("plan/3", { area: "later" }));
    },
    [PATHS, both],
  );
  check(
    "a path that two dimensions share has one label",
    async (store) => {
      await plain(store);
      await store.addSeriesValue(rows("plan/2", { area: "dev/web" }, web));
    },
    [
      PATHS,
      differs(
        both,
        ["total: dev/mobile 1 of 1, dev/web=Web 1 of 1"],
        ["total: dev/mobile 1 of 1, dev/web=Web 2 of 2"],
      ),
    ],
  );
  check(
    "the last label of a path replaces all texts of the first one",
    async (store) => {
      await store.addSeriesValue(rows("plan/1", { team: "dev/web" }, web));
      const description = "Browser team";
      const last = { path: "dev/web", description };
      await store.addSeriesValue(rows("plan/2", { area: "dev" }, last));
    },
    [PATHS, both],
  );
  const cleared = (cleanUp) => async (store) => {
    await plain(store);
    await store.addSeriesValue(rows("plan/1/a", { team: "dev/api" }, web));
    await store.addSeriesValue(rows("plan/2", { team: "dev/web" }));
    await store.clearSeriesBySource(path("plan/1"), cleanUp);
  };
  check("a cleared source keeps its paths", cleared(false), [PATHS, both]);
  check("a cleared source with its paths", cleared(true), [PATHS, both]);
}

// The other differences that docs/differences.md lists.
{
  const until = (end, dimensions) =>
    series({
      end,
      granularity: "monthly",
      metrics: ["Budget"],
      dimensions: dimensions ?? [{ name: "team", select: "dev", lod: 2 }],
    });
  const web = { team: "dev/web" };
  check(
    "no start, and the first stored row is not the earliest",
    [row("2024-02-01", 2, web), row("2024-01-10", 1, web)],
    [
      differs(
        until("2024-03-01"),
        ["2024/01: dev/web 1 of 1", "2024/02: dev/web 2 of 3"],
        ["2024/02: dev/web 2 of 3"],
      ),
    ],
  );
  check(
    "no start, and a value that is spread over a year",
    [
      row("2024-01-01", 366, web, {
        end: date("2025-01-01"),
        fn: "DssVest",
        params: { cliff: "2024-01-01" },
      }),
    ],
    [
      differs(
        until("2024-03-01"),
        ["2024/01: dev/web 31 of 31", "2024/02: dev/web 29 of 60"],
        [
          "2024/01: dev/web 31 of 31",
          "2024/02: dev/web 29 of 60",
          "2024/03: dev/web 31 of 91",
          "2024/04: dev/web 30 of 121",
          "2024/05: dev/web 31 of 152",
          "2024/06: dev/web 30 of 182",
          "2024/07: dev/web 31 of 213",
          "2024/08: dev/web 31 of 244",
          "2024/09: dev/web 30 of 274",
          "2024/10: dev/web 31 of 305",
          "2024/11: dev/web 30 of 335",
          "2024/12: dev/web 31 of 366",
        ],
      ),
    ],
  );
  const teams = [
    row("2024-01-01", 1, web),
    row("2024-01-01", 2, { team: "dev/mobile" }),
    row("2024-01-01", 4, { team: "dev/api" }),
  ];
  const select = (select) =>
    until("2024-02-01", [{ name: "team", select, lod: 2 }]);
  check("patterns in a dimension filter", teams, [
    differs(
      select("dev/*"),
      ["2024/01: dev/api 4 of 4, dev/mobile 2 of 2, dev/web 1 of 1"],
      [],
    ),
    differs(
      select("dev/web,mobile"),
      ["2024/01: dev/mobile 2 of 2, dev/web 1 of 1"],
      [],
    ),
  ]);
  const labeled = (dimensions, path_, label) =>
    row("2024-01-01", 1, dimensions, {
      dimensionMetadata: { path: path(path_), label },
    });
  const both = { ...web, area: "north" };
  check(
    "two dimensions with labels",
    [labeled(both, "dev/web", "Web"), labeled(both, "north", "North")],
    [
      differs(
        until("2024-02-01", [
          { name: "team", select: "dev", lod: 2 },
          { name: "area", select: "north", lod: 1 },
        ]),
        ["2024/01: dev/web=Web+north=North 2 of 2"],
        ["2024/01: dev/web=North+north=North 2 of 2"],
      ),
    ],
  );
}

const schema = buildSchema("scalar DateTime type Query " + typedefs);
for (const [type, fields] of Object.entries(AnalyticsResolvers))
  for (const [name, resolve] of Object.entries(fields))
    schema.getType(type).getFields()[name].resolve = resolve;

/** The calls that the adapter of a package sends to Rust. */
async function calls(write) {
  const sent = [];
  const store = analyticsAdapter(async (_, method, input) => {
    sent.push([method, input]);
  });
  await write(store);
  return sent;
}
async function typescript({ write, queries }) {
  const pgLite = new PGlite();
  const store = new BrowserAnalyticsStore({ pgLite });
  await store.init();
  await write(store);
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
    // GraphQL reports each value that is not a number, and answers with null.
    const [error] = (answer.errors ?? []).filter(
      (error) => error.path?.at(-1) !== "value",
    );
    answers.push(error ? { error: error.message } : answer.data.analytics);
  }
  await store.destroy();
  return answers;
}
async function rust(cases) {
  const input = [];
  for (const { write, queries } of cases)
    input.push(JSON.stringify({ calls: await calls(write), queries }) + "\n");
  const ran = spawnSync(
    process.env.PH_ANALYTICS_DRIVER ?? "target/debug/examples/series",
    [],
    { input: input.join(""), encoding: "utf8" },
  );
  if (ran.error) throw ran.error;
  assert.equal(ran.status, 0, ran.stderr);
  return ran.stdout.trim().split("\n").map(JSON.parse);
}
/** Without the order of rows and paths, which TypeScript takes from its row numbers. */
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
  const by = (key) => (a, b) => (a[key] < b[key] ? -1 : 1);
  for (const { values } of result.dimensions?.sort(by("name")) ?? [])
    values.sort(by("path"));
  return result;
}

/** One line for each period: the labels and paths, the value and the sum. */
function short({ error, series, multiCurrencySeries }) {
  if (error) return error;
  return (series ?? multiCurrencySeries).map(({ period, rows }) => {
    const texts = rows.map(({ dimensions, value, sum }) => {
      const names = dimensions.map((d) => d.path + (d.label && `=${d.label}`));
      return `${names.join("+")} ${value} of ${sum}`;
    });
    return `${period}: ${texts.join(", ")}`;
  });
}

const [ours, theirs] = await Promise.all([
  rust(cases),
  Promise.all(cases.map(typescript)),
]);
for (const [i, { title, queries }] of cases.entries()) {
  for (const [n, { variables, differs }] of queries.entries()) {
    const label = title + ": " + JSON.stringify(variables);
    const [rust, typescript] = [ours, theirs].map((all) =>
      canonical(all[i][n]),
    );
    if (!differs) {
      assert.deepEqual(rust, typescript, label);
      continue;
    }
    assert.deepEqual(short(rust), differs.rust, "Rust, " + label);
    assert.deepEqual(
      short(typescript),
      differs.typescript,
      "TypeScript, " + label,
    );
  }
  console.log("PASS analytics:", queries.length, "queries,", title);
}
