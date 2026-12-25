// Several tabs of one site. What a tab costs does not depend on the number of
// documents, and a tab that is gone costs nothing.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";

const DOCUMENTS = Number(process.env.PH_TABS_DOCUMENTS ?? 600);
const server = createServer(serveFixtures);
server.listen(0, "127.0.0.1");
await once(server, "listening");
let browser;
const limit = setTimeout(
  () => {
    console.error("The test of several tabs did not finish in time");
    process.exit(1);
  },
  180000 + 100 * DOCUMENTS,
);
try {
  browser = await launch();
  const context = await browser.newContext();
  // As Connect does at its start, and then the first list on the screen.
  const start = async (page) => {
    await page.goto("http://127.0.0.1:" + server.address().port);
    await page.waitForFunction(() => typeof boot === "function");
    return page.evaluate(async () => {
      await boot("tabs", true, 4, "sprint", undefined, "&tally");
      globalThis.events = [];
      const started = performance.now();
      const drives = ["powerhouse/document-drive", "powerhouse/reactor-drive"];
      for (const search of [{}, {}, ...drives.map((type) => ({ type }))])
        client.read.subscribe(search, (event) => events.push(event));
      await client.read.find({ type: drives[1] }, undefined, {
        cursor: "",
        limit: 1,
      });
      return performance.now() - started;
    });
  };
  const tab = async () => {
    const page = await context.newPage();
    page.setDefaultTimeout(60000);
    page.on("pageerror", (e) => console.error("page", e.message));
    return { page, time: await start(page) };
  };
  const tally = (page) =>
    page.evaluate(
      () =>
        new Promise((resolve) => {
          const heard = ({ data }) => {
            if (data?.k !== "test-tallied") return;
            port.removeEventListener("message", heard);
            resolve({ calls: data.calls, bytes: data.bytes });
          };
          port.addEventListener("message", heard);
          port.postMessage({ k: "test-tally" });
        }),
    );
  const create = (page, count) =>
    page.evaluate(async (count) => {
      const one = () => client.createEmpty("lab/sprint", { name: "Plan" });
      for (let left = count; left > 0; left -= 50)
        await Promise.all(Array.from({ length: Math.min(50, left) }, one));
      // The worker looks for the drives of new documents within two seconds.
      await new Promise((resolve) => setTimeout(resolve, 2500));
    }, count);
  const report = (name, { calls, bytes }, time) =>
    console.log(
      `${name}: ${JSON.stringify(calls)}, ${bytes} bytes` +
        (time === undefined ? "" : `, first list after ${time.toFixed(0)} ms`),
    );

  const { page: first } = await tab();
  await create(first, 20);
  await tally(first);
  const costs = [];
  for (const more of [0, DOCUMENTS - 20]) {
    if (more) await create(first, more);
    await tally(first);
    const { page, time } = await tab();
    const cost = await tally(page);
    report(`Second tab with ${20 + more} documents`, cost, time);
    costs.push(cost);
    await page.close();
  }
  assert.deepEqual(costs[1], costs[0]);
  console.log("PASS the start of a second tab does not grow with the store");

  const { page: second } = await tab();
  for (let n = 0; n < 10; n++) await start(second);
  const clients = () =>
    first.evaluate(async () => (await session.admin("info")).connectedClients);
  for (const end = Date.now() + 15000; (await clients()) !== 2;) {
    if (Date.now() > end) break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const connected = await clients();
  await tally(first);
  await create(first, 1);
  const edit = await tally(first);
  report(`One new document with ${connected} connections`, edit);
  assert.equal(connected, 2);
  // Each tab has two subscriptions to all documents, and no other one that
  // this document concerns.
  assert.equal(edit.calls["internal.change"], 4);
  // The two tabs ask for a document of this type twice each.
  await second.waitForFunction(() =>
    events.some((event) => event.type === "created"),
  );
  console.log("PASS ten reloads of a tab leave nothing in the worker");
} finally {
  clearTimeout(limit);
  await browser?.close();
  server.closeAllConnections();
  server.close();
}
