import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  DynamicPriorityController,
  CATCH_UP_LEVELS,
} from "@powerhousedao/reactor";

const cases = [];
function burst(n, requests, p95LatencyMs, eventLoopDelayMs, idleForMs) {
  for (let i = 0; i < n; i++)
    cases.push({ requests, p95LatencyMs, eventLoopDelayMs, idleForMs });
}
for (let round = 0; round < 8; round++) {
  burst(12, 0, 0, 2, 12000);
  burst(13, 40, 12.5, 3, 0);
  burst(1, 0, 0, 100, 0);
  burst(1, 5, 250, 23, 0);
  burst(5, 5, 250.5, 10, 0);
  burst(5, 5, 70, 101.5, 0);
  burst(3, 5, 125, 50, 0);
  burst(15, 3, 124, 49, 0);
}
const controller = new DynamicPriorityController();
const result = spawnSync(
  process.env.PH_PRIORITY_DRIVER ?? "target/debug/examples/priority",
  [],
  {
    encoding: "utf8",
    input: cases.map((row) => JSON.stringify(row)).join("\n") + "\n",
  },
);
assert.equal(result.status, 0, result.stderr);
const outcomes = result.stdout
  .trim()
  .split("\n")
  .map((row) => JSON.parse(row));
assert.equal(outcomes.length, cases.length);
for (const [i, sample] of cases.entries()) {
  const { level, reason } = controller.tick(sample);
  assert.deepEqual(outcomes[i], {
    level,
    reason,
    mode: "dynamic",
    settings: CATCH_UP_LEVELS[level],
    sample,
  });
}
console.log(
  "PASS  " +
    cases.length +
    " TypeScript vs Rust catch-up decisions, reasons, settings and samples",
);
