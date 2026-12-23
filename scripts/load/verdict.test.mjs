import assert from "node:assert/strict";
import test from "node:test";
import { failures, growth, thin } from "./verdict.mjs";

const hour = 3600;
/** Memory in MB, once a minute for `hours`. */
const series = (hours, memory) =>
  Array.from({ length: hours * 60 }, (_, i) => [i * 60, memory(i / 60)]);

test("a leak grows, and a cache that fills does not", () => {
  const leak = growth(series(24, (at) => 100 + 10 * at));
  assert.equal(leak.grows, true);
  assert.equal(leak.mbPerHour, 10);
  const cache = growth(series(24, (at) => Math.min(400, 100 + 100 * at)));
  assert.equal(cache.grows, false);
  assert.equal(cache.mbPerHour, 0);
  const slow = growth(series(24, (at) => 200 + 8 * at));
  assert.equal(slow.grows, true);
  const waves = growth(series(24, (at) => 300 + 60 * Math.sin(at * 7)));
  assert.equal(waves.grows, false);
  assert.equal(growth([[0, 1]]), undefined);
  assert.equal(growth([[hour, undefined]]), undefined);
});

test("each kind of damage fails the run", () => {
  const good = () => ({
    run: {
      messages: {},
      requests: { edit: { count: 9 }, event: { count: 9 } },
    },
    check: { replicas: 1, different: [], missingEdits: [], checkedEdits: 9 },
    restarted: { missingEdits: [] },
    server: { errors: 0, errorLines: [] },
    memory: { server: { grows: false } },
  });
  assert.deepEqual(failures(good()), []);
  const broken = [
    (result) => (result.run.messages["edit: refused"] = 2),
    (result) => result.check.different.push("a"),
    (result) => result.check.missingEdits.push("b"),
    (result) => (result.check.replicas = 0),
    (result) => delete result.run.requests.event,
    (result) => result.restarted.missingEdits.push("b"),
    (result) => delete result.restarted,
    (result) => (result.server.errors = 1),
    (result) => result.server.errorLines.push("ERROR"),
    (result) => (result.memory.server.grows = true),
    (result) => (result.memory.postgres = { grows: true }),
    (result) => delete result.run,
    (result) => delete result.check,
  ];
  for (const damage of broken) {
    const result = good();
    damage(result);
    assert.equal(failures(result).length, 1, String(damage));
  }
});

test("a long series keeps its last sample", () => {
  const all = Array.from({ length: 1440 }, (_, i) => i);
  const kept = thin(all, 120);
  assert.equal(kept.length, 120);
  assert.equal(kept.at(-1), 1439);
  assert.deepEqual(thin([1, 2], 120), [1, 2]);
});
