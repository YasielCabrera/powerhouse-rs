// Creates, edits and reads a document in workerd, and prints what this needs.
//   node crates/ph-worker/js/build.mjs
//   node crates/ph-worker/tests/edit.mjs [edits]
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { check, finish, LATER, OPEN, part, rename } from "./harness.mjs";

const EDITS = Number(process.argv[2] ?? 60);
const timed = async (run) => {
  const started = performance.now();
  const value = await run();
  return [performance.now() - started, value];
};
const ms = (times) =>
  `${part(times, 0.5).toFixed(1)} ms, and ${part(times, 0.95).toFixed(1)} ms for 95 %`;
const mb = (bytes) => (bytes / 2 ** 20).toFixed(1) + " MB";

await check("Create, edit and read a document", OPEN, async (host) => {
  const [first] = await timed(() =>
    host.query("{ documentModels { items { id } } }"),
  );
  const start = await host.usage();
  const id = await host.create();
  const [edits, queries, rows] = [[], [], []];
  for (let n = 0; n < EDITS; n++) {
    const before = await host.usage();
    const [time] = await timed(() => host.edit(id, `Edit ${n}`));
    const after = await host.usage();
    edits.push(time);
    rows.push({
      read: after.read - before.read,
      written: after.written - before.written,
      alarms: after.alarms - before.alarms,
    });
    assert.equal(after.number, start.number);
  }
  for (let n = 0; n < EDITS; n++) {
    const [time, document] = await timed(() => host.read(id));
    queries.push(time);
    assert.equal(document.name, `Edit ${EDITS - 1}`);
  }
  assert.deepEqual(
    await host.names(id),
    Array.from({ length: EDITS }, (_, n) => `Edit ${n}`),
  );
  const end = await host.usage();
  // The platform ends an isolate with 128 MB, and JavaScript needs a part.
  assert(end.memory < 64 * 2 ** 20, mb(end.memory));

  await host.restart();
  const [again, document] = await timed(() => host.read(id));
  assert.equal(document.name, `Edit ${EDITS - 1}`);
  const later = await host.usage();
  const usual = (kind) =>
    part(
      rows.map((row) => row[kind]),
      0.5,
    );
  for (const line of [
    `first request: ${first.toFixed(0)} ms with an empty store, ${again.toFixed(0)} ms with this one`,
    `edit: ${ms(edits)}`,
    `query: ${ms(queries)}`,
    `rows of an edit with its background work: ${usual("written")} written, ${usual("read")} read, and ${usual("alarms")} changes of the alarm`,
    `memory of the module: ${mb(start.memory)} after the start, ${mb(end.memory)} after ${EDITS} edits, ${mb(later.memory)} after the next start`,
    `database: ${Math.round((end.database - start.database) / EDITS)} bytes for each edit`,
  ])
    console.log("     " + line);
});

await check("Jobs that nobody waits for", OPEN, async (host) => {
  const id = await host.create();
  const names = Array.from({ length: 20 }, (_, n) => `Later ${n}`);
  for (const name of names)
    await host.query(LATER, { id, actions: rename(name) });
  // No other request comes, so nothing but the object itself can end them.
  await delay(2000);
  assert.deepEqual(await host.names(id), names);
});

await check("Edits at the same time", OPEN, async (host) => {
  const [writers, each] = [10, 10];
  const ids = await Promise.all(
    Array.from({ length: writers }, () => host.create()),
  );
  const [time] = await timed(() =>
    Promise.all(
      ids.map(async (id) => {
        for (let n = 0; n < each; n++) await host.edit(id, `Edit ${n}`);
      }),
    ),
  );
  for (const id of ids) assert.equal((await host.names(id)).length, each);
  return `${Math.round((writers * each * 1000) / time)} edits in a second`;
});

finish();
