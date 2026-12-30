import assert from "node:assert/strict";
import test from "node:test";
import { failures, growth, hoards, thin } from "./verdict.mjs";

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

test("a small leak in a short run grows, and stalls do not", () => {
  // Every 15 seconds for 15 minutes, as in the soak, with noise.
  const used = (memory) =>
    growth(
      Array.from({ length: 61 }, (_, i) => [
        i * 15,
        33 + (i % 3) + memory(i / 4),
      ]),
      2,
    );
  assert.equal(used(() => 0).grows, false);
  // 1 MB per minute is 440 bytes for each edit of the soak.
  assert.equal(used((minute) => minute).grows, true);
  // The disk was slow twice, and many requests waited.
  const stalls = used((minute) => (minute > 11 && minute % 2 < 1 ? 25 : 0));
  assert.equal(stalls.grows, false);
  assert.ok(stalls.peakMb > 55);
});

test("the process may keep free blocks, but not grow for ever", () => {
  const process = (memory) =>
    growth(
      Array.from({ length: 61 }, (_, i) => [i * 15, memory(i / 4)]),
      32,
    );
  // Two busy moments.
  const steps = (minute) => 60 + (minute > 9 ? 20 : 0) + (minute > 13 ? 9 : 0);
  assert.equal(process(steps).grows, false);
  // A library in C that loses 15 MB per minute.
  assert.equal(process((minute) => 60 + 8 * minute).grows, true);
});

test("an idle program gives its free memory back", () => {
  const server = { usedMb: 9, memoryMb: 50, pagesMb: 12, peakMb: 66 };
  assert.equal(hoards(server), false);
  assert.equal(hoards({ ...server, memoryMb: 147 }), true);
  assert.equal(hoards({ ...server, usedMb: undefined }), true);
  // Ten replicas. All of their connections closed, or 60 are still open.
  const clients = { usedMb: 9, memoryMb: 47, pagesMb: 0, peakMb: 126 };
  assert.equal(hoards(clients), false);
  assert.equal(hoards({ ...clients, memoryMb: 94 }), true);
  assert.equal(hoards({ ...clients, memoryMb: 94, pagesMb: 120 }), false);
});

test("each kind of damage fails the run", () => {
  const good = () => ({
    run: {
      messages: {},
      requests: {
        edit: { count: 9 },
        event: { count: 9 },
        renew: { count: 2 },
      },
      ends: { "credential-revoked": 1, SUBSCRIPTION_LAGGED: 1 },
    },
    check: {
      replicas: 1,
      different: [],
      unheard: [],
      missingEdits: [],
      checkedEdits: 9,
    },
    expected: { renewal: true, slow: true, restart: true, idle: true },
    restartInRunSeconds: 0.2,
    restarted: { missingEdits: [] },
    server: { errors: 0, errorLines: [] },
    memory: {
      used: { grows: false },
      server: { grows: false },
      clients: { grows: false },
    },
    idle: {
      server: { usedMb: 9, memoryMb: 50, pagesMb: 12, peakMb: 66 },
      clients: { usedMb: 9, memoryMb: 47, pagesMb: 0, peakMb: 126 },
    },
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
    (result) => (result.memory.used.grows = true),
    (result) => (result.memory.server.grows = true),
    (result) => (result.memory.postgres = { grows: true }),
    (result) => (result.memory.clients.grows = true),
    (result) => (result.idle.server.memoryMb = 147),
    (result) => (result.idle.clients.memoryMb = 201),
    (result) => result.check.unheard.push("subscriber 1: 2 documents"),
    (result) => delete result.run.requests.renew,
    (result) => delete result.run.ends["credential-revoked"],
    (result) => delete result.run.ends.SUBSCRIPTION_LAGGED,
    (result) => delete result.restartInRunSeconds,
    (result) => delete result.check,
  ];
  for (const damage of broken) {
    const result = good();
    damage(result);
    assert.equal(failures(result).length, 1, String(damage));
  }
});

test("a run without a load fails, and one that expects less does not", () => {
  assert.ok(failures({}).includes("the load did not run"));
  const found = failures({
    run: { messages: {}, requests: {}, ends: {} },
    check: { replicas: 1, different: [], unheard: [], missingEdits: [] },
    restarted: { missingEdits: [] },
    expected: { renewal: false, slow: false, restart: false },
  });
  assert.deepEqual(found, []);
});

test("a long series keeps its last sample", () => {
  const all = Array.from({ length: 1440 }, (_, i) => i);
  const kept = thin(all, 120);
  assert.equal(kept.length, 120);
  assert.equal(kept.at(-1), 1439);
  assert.deepEqual(thin([1, 2], 120), [1, 2]);
});
