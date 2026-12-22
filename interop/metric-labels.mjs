// The names, label keys and fixed label values of the metrics that the
// TypeScript package `opentelemetry-instrumentation-reactor` exports. The
// package gets one event of each kind. `--record` writes the case file that
// the Rust test `telemetry` compares with. Without it, the script checks that
// TypeScript still exports the same. npm does not have the package, so
// `PH_TS_SOURCE` must name a built checkout.
import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { metrics } from "@opentelemetry/api";
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  PeriodicExportingMetricReader,
} from "@opentelemetry/sdk-metrics";

const path = new URL(
  "../crates/ph-switchboard/tests/fixtures/metrics.json",
  import.meta.url,
);
const root = process.env.PH_TS_SOURCE;
assert(root, "set PH_TS_SOURCE to a built TypeScript checkout");
const load = (name) =>
  import(pathToFileURL(join(root, "packages", name, "dist/index.js")).href);
const { ReactorInstrumentation } = await load(
  "opentelemetry-instrumentation-reactor",
);
const { JobExecutorEventTypes, ReactorEventTypes, SyncEventTypes } =
  await load("reactor");

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter });
metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));

const listeners = new Map();
const pool = {
  name: "host",
  getStats: () => ({ size: 1, idle: 1, waiting: 0 }),
};
let acquired;
const watermark = { head: 2, settledThrough: 1 };
const consumer = { consumerId: "c", thread: "host", appliedThrough: 0 };
const instrumentation = new ReactorInstrumentation({
  eventBus: {
    subscribe(type, listener) {
      listeners.set(type, listener);
      return () => listeners.delete(type);
    },
  },
  queue: { totalSize: () => Promise.resolve(0) },
  executorManager: { getStatus: () => ({ activeJobs: 0 }) },
  readModelCoordinator: { getChainDepth: () => 0 },
  syncModule: { syncManager: { list: () => [] } },
  catchUp: { status: () => ({ watermark, consumers: [consumer] }) },
  pools: [
    {
      ...pool,
      onAcquire(listener) {
        acquired = listener;
        return () => {};
      },
    },
  ],
});
instrumentation.start();
const emit = (type, event) => listeners.get(type)(type, event);
const start = (jobId) => {
  emit(ReactorEventTypes.JOB_PENDING, { jobId });
  emit(ReactorEventTypes.JOB_RUNNING, { jobId });
};
acquired(1);
start("a");
emit(ReactorEventTypes.JOB_WRITE_READY, { jobId: "a", operations: [{}] });
emit(JobExecutorEventTypes.JOB_COMPLETED, {
  job: { id: "a" },
  workerId: "in-process-0",
});
emit(ReactorEventTypes.JOB_READ_READY, { jobId: "a" });
start("b");
emit(JobExecutorEventTypes.JOB_FAILED, {
  job: { id: "b" },
  workerId: "in-process-0",
});
emit(ReactorEventTypes.JOB_FAILED, { jobId: "b" });
emit(ReactorEventTypes.READMODEL_BATCH_COMPLETED, {
  chainWaitDurationMs: 1,
  batchSize: 1,
  preReadyDurationMs: 1,
  emitDurationMs: 1,
  postReadyDurationMs: 1,
});
for (const [readModelName, stage] of [
  ["document-view", "pre_ready"],
  ["processor-manager", "post_ready"],
])
  for (const success of [true, false])
    emit(ReactorEventTypes.READMODEL_INDEXED, {
      readModelName,
      stage,
      success,
      durationMs: 1,
    });
emit(ReactorEventTypes.CATCHUP_SWEPT, {
  consumerId: "c",
  thread: "host",
  durationMs: 1,
  replayed: 1,
  blockedAt: {},
});
emit(SyncEventTypes.DEAD_LETTER_ADDED, { remoteName: "r" });
emit(ReactorEventTypes.SIGNATURE_REFUSED, {
  scheme: "v2",
  path: "mutation",
  code: "HASH_MISMATCH",
});
await reader.forceFlush();

// Values that a host chooses, such as the name of a remote, are left out.
const open = new Set(["consumer", "remote.name", "pool"]);
const actual = { meter: "", metrics: {} };
for (const { scopeMetrics } of exporter.getMetrics())
  for (const { scope, metrics } of scopeMetrics) {
    actual.meter = scope.name;
    for (const { descriptor, dataPoints } of metrics) {
      const labels = {};
      for (const { attributes } of dataPoints)
        for (const [key, value] of Object.entries(attributes)) {
          labels[key] ??= [];
          if (!open.has(key) && !labels[key].includes(value))
            labels[key].push(value);
        }
      for (const values of Object.values(labels)) values.sort();
      actual.metrics[descriptor.name] = { unit: descriptor.unit, labels };
    }
  }
instrumentation.stop();
if (process.argv.includes("--record")) {
  await writeFile(path, `${JSON.stringify(actual, null, 2)}\n`);
} else {
  assert.deepEqual(actual, JSON.parse(await readFile(path, "utf8")));
}
console.log(`${Object.keys(actual.metrics).length} metrics match.`);
process.exit(0);
