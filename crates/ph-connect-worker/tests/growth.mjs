// An edit writes about the same in a small table and in a large one, and a long
// session in one document does not fill its files. The worker has every
// database file in its memory, so they must not grow with each replaced copy of
// a record. This takes several minutes.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
import { largest } from "./storage.mjs";

const EDITS = Number(process.env.PH_GROWTH_EDITS ?? 5000);
const STEP = 250;
const MIB = 1024 * 1024;
// The most that one edit writes, in MiB. The write-ahead log takes two or three
// of its parts. A file below 2 MiB has no parts, so an edit that makes it longer
// writes all of it. Here that is the table of the records and an index of the
// events, sometimes both in one edit.
const MOST = 3 + 2 * 2;
// Most edits write only the log. A large table without parts would add its own
// size to every second one.
const MEAN = 3;
const server = createServer(serveFixtures);
server.listen(0, "127.0.0.1");
await once(server, "listening");
const browser = await launch();
const context = await browser.newContext();
// Closes every tab, and with them the worker, before it opens the profile.
async function open(namespace = "growth") {
  for (const page of context.pages()) await page.close();
  const page = await context.newPage();
  await page.goto("http://127.0.0.1:" + server.address().port);
  await page.waitForFunction(() => typeof boot === "function");
  await page.evaluate((name) => boot(name), namespace);
  return page;
}
const edit = (page, id, from, to) =>
  page.evaluate(
    async ([id, from, to]) => {
      for (let i = from; i < to; i++) {
        const handle = await client.write.execute(id, "main", [
          Sprint.actions.addTask({ id: "task-" + i, title: "Sample " + i }),
        ]);
        await handle.readable;
      }
    },
    [id, from, to],
  );
const tasks = (page, id) =>
  page.evaluate(
    async (id) => (await client.read.get(id)).state.global.tasks.length,
    id,
  );
const create = (page) =>
  page.evaluate(
    async () =>
      (await client.createEmpty("lab/sprint", { name: "Plan" })).header.id,
  );
// What each of some small edits writes, in MiB, and its time.
const cost = (page, id) =>
  page.evaluate(async (id) => {
    const edits = [];
    for (let i = 0; i < 40; i++) {
      await ask("test-measure", "test-measured");
      const started = performance.now();
      const goal = "Goal " + i;
      const handle = await client.write.execute(id, "main", [
        Sprint.actions.setGoal({ goal }),
      ]);
      await handle.readable;
      const time = performance.now() - started;
      const { written } = await ask("test-measure", "test-measured");
      edits.push({ time, size: written / 1024 / 1024 });
    }
    const times = edits.map(({ time }) => time).sort((a, b) => a - b);
    const sizes = edits.map(({ size }) => size);
    return {
      time: Math.round(times[times.length / 2]),
      mean: sizes.reduce((sum, size) => sum + size) / sizes.length,
      most: Math.max(...sizes),
    };
  }, id);
try {
  let page = await open("tables");
  const plan = await create(page);
  await cost(page, plan);
  for (const mib of [1, 4, 8, 15, 32]) {
    await page.evaluate((mib) => ask("test-grow", "test-grown", { mib }), mib);
    const { time, mean, most } = await cost(page, plan);
    const text = `an edit with a table of ${mib} MiB writes ${mean.toFixed(1)} MiB, at most ${most.toFixed(1)}`;
    assert.ok(mean < MEAN && most < MOST, text);
    console.log(`PASS ${text}, in ${time} ms`);
  }
  await page.evaluate(() => ask("test-grow", "test-grown", { mib: 0 }));
  page = await open("tables");
  await cost(page, plan);

  page = await open();
  const id = await create(page);
  const started = Date.now();
  let size = 0;
  for (let done = 0; done < EDITS; done += STEP) {
    await edit(page, id, done, Math.min(done + STEP, EDITS));
    size = Math.max(size, (await largest(page, "growth")).file);
    if (process.env.PH_DEBUG_BROWSER)
      console.log(done + STEP, Date.now() - started, "ms", size);
  }
  page = await open();
  assert.equal(await tasks(page, id), EDITS);
  await edit(page, id, EDITS, EDITS + 1);
  page = await open();
  assert.equal(await tasks(page, id), EDITS + 1);
  size = Math.max(size, (await largest(page, "growth")).file);
  assert.ok(size < 64 * MIB, `A database file has ${size} bytes`);
  console.log(
    `PASS ${EDITS} edits, a restart and another edit, largest database file ${(size / MIB).toFixed(1)} MiB`,
  );
} finally {
  await browser.close();
  server.closeAllConnections();
  server.close();
}
