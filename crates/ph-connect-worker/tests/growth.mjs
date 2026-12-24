// A long session in one document. The worker has every database file in its
// memory, so the files must not grow with each replaced copy of a record. This
// takes several minutes.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
import { largest } from "./storage.mjs";

const EDITS = Number(process.env.PH_GROWTH_EDITS ?? 5000);
const STEP = 250;
const MIB = 1024 * 1024;
const server = createServer(serveFixtures);
server.listen(0, "127.0.0.1");
await once(server, "listening");
const browser = await launch();
const context = await browser.newContext();
// Closes every tab, and with them the worker, before it opens the profile.
async function open() {
  for (const page of context.pages()) await page.close();
  const page = await context.newPage();
  await page.goto("http://127.0.0.1:" + server.address().port);
  await page.waitForFunction(() => typeof boot === "function");
  await page.evaluate(() => boot("growth"));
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
try {
  let page = await open();
  const id = await page.evaluate(
    async () =>
      (await client.createEmpty("lab/sprint", { name: "Plan" })).header.id,
  );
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
