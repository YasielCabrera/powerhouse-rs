// Compare temporal behavior to the installed TypeScript query engine. The
// adapter supplies series through its IAnalyticsStore data source.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  AnalyticsGranularity,
  AnalyticsPath,
  AnalyticsQueryEngine,
} from "@powerhousedao/analytics-engine-core";
import { DateTime } from "luxon";

const date = (v) => (v ? DateTime.fromISO(v, { zone: "utc" }) : null);
const value = (start, n, team, extra = {}) => ({
  source: "plan/1",
  metric: "Budget",
  start,
  value: n,
  fn: "Single",
  unit: "DAI",
  dimensions: {
    team: { path: "dev/" + team, icon: "", label: "", description: "" },
  },
  ...extra,
});
const series = [
  value("2023-12-31", 4, "mobile"),
  value("2024-02-15", 24, "web", {
    end: "2024-03-03",
    fn: "DssVest",
    params: { cliff: "2024-02-29" },
  }),
  value("2024-02-29T02:00:00+02:00", 8, "mobile"),
  value("2024-03-01", 3, "web"),
  value("2024-04-01", 6, "backend"),
  value("2024-07-01", -9, "backend"),
  value("2025-01-01", 14, "backend"),
  value("2025-01-01", 4, "web", { unit: "MKR" }),
  value("2023-12-30", 5, "web", {
    metric: "MkrRate",
    dimensions: {
      priceData: { path: "atlas", icon: "", label: "", description: "" },
    },
  }),
];
const engine = new AnalyticsQueryEngine({
  async getMatchingSeries(q) {
    return series
      .filter(
        (s) =>
          q.metrics.includes(s.metric) &&
          (!q.currency || q.currency.toString() === s.unit) &&
          (!q.end || date(s.start) < q.end) &&
          Object.entries(q.select).every(([name, paths]) =>
            paths.some((path) =>
              s.dimensions[name]?.path.startsWith(path.toString()),
            ),
          ),
      )
      .map((s) => ({
        ...s,
        source: AnalyticsPath.fromString(s.source),
        start: date(s.start),
        end: date(s.end),
        dimensions: Object.fromEntries(
          Object.entries(s.dimensions).map(([name, d]) => [
            name,
            { ...d, path: AnalyticsPath.fromString(d.path) },
          ]),
        ),
      }));
  },
});
const cases = [];
const expected = [];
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
  ["daily", "2025-01-01", "2025-01-03", true],
]) {
  for (const lod of [1, 2, 3]) {
    const multi = start === "2025-01-01";
    const filter = {
      start,
      end,
      granularity,
      metrics: ["Budget"],
      currency: "DAI",
      dimensions: [{ name: "team", select: "dev", lod }],
      conversions: multi ? [{ sourceCurrency: "MKR", metric: "MkrRate" }] : [],
    };
    const q = {
      start: date(start),
      end: date(end),
      granularity:
        AnalyticsGranularity[
          granularity[0].toUpperCase() + granularity.slice(1)
        ],
      metrics: filter.metrics,
      select: { team: [AnalyticsPath.fromString("dev")] },
      lod: { team: lod },
      currency: AnalyticsPath.fromString("DAI"),
    };
    const actual = multi
      ? await engine.executeMultiCurrency(q, {
          targetCurrency: q.currency,
          conversions: [
            { metric: "MkrRate", currency: AnalyticsPath.fromString("MKR") },
          ],
        })
      : await engine.execute(q);
    expected.push(
      actual.map((p) => ({
        ...p,
        start: p.start.toUTC().toISO(),
        end: p.end.toUTC().toISO(),
        rows: p.rows.map((r) => ({
          ...r,
          dimensions: Object.entries(r.dimensions).map(([name, d]) => ({
            name,
            ...d,
          })),
        })),
      })),
    );
    cases.push({ series, filter });
  }
}
const ran = spawnSync(
  process.env.PH_ANALYTICS_DRIVER ?? "target/debug/examples/series",
  [],
  {
    input: cases.map((c) => JSON.stringify(c)).join("\n") + "\n",
    encoding: "utf8",
  },
);
if (ran.error) throw ran.error;
assert.equal(ran.status, 0, ran.stderr);
const actual = ran.stdout
  .trim()
  .split("\n")
  .map((s) => JSON.parse(s));
const canonical = (values) =>
  values.map((periods) =>
    periods.map((p) => ({
      ...p,
      rows: p.rows
        .map((r) => ({
          ...r,
          sum: +r.sum.toFixed(10),
          value: +r.value.toFixed(10),
        }))
        .sort((a, b) =>
          a.dimensions[0].path.localeCompare(b.dimensions[0].path),
        ),
    })),
  );
for (const [i, c] of cases.entries()) {
  assert.deepEqual(
    canonical([actual[i]]),
    canonical([expected[i]]),
    JSON.stringify(c.filter),
  );
}
console.log(
  "PASS analytics",
  cases.length,
  "queries across 8 periods, vesting, UTC, grouping and currency conversion",
);
