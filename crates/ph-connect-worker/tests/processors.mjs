import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { createServer } from "node:http";
import { launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
import { projectionQuery } from "../../../interop/connect-processor.ts";

const server = createServer(serveFixtures);
server.listen(0, "127.0.0.1");
await once(server, "listening");
let browser;
const limit = setTimeout(() => {
  console.error("Timed out waiting for the processor worker");
  browser?.close().finally(() => process.exit(1));
}, 90000);
try {
  browser = await launch();
  const page = await browser.newPage();
  page.on("console", (m) => {
    if (process.env.PH_DEBUG_BROWSER || m.type() === "error")
      console.error(m.text().slice(0, 750));
  });
  page.on("pageerror", (error) => console.error("page", error.message));
  await page.goto("http://127.0.0.1:" + server.address().port);
  const namespace = "processor-" + randomUUID();
  // A restart ends the worker, so the page opens the next one as after a reload.
  const open = async () => {
    await page.evaluate((ns) => boot(ns, false), namespace);
    await page.evaluate((query) => {
      globalThis.getRows = () => session.query(query);
      globalThis.inspect = (method, ...args) =>
        session.request({ k: "inspector-op", method, args });
      globalThis.live = [];
      session.router.on("event-live", (msg) =>
        live.push(msg.results.rows.map((row) => row.goal)),
      );
      globalThis.refused = {};
      session.router.on("live-err", (msg) => {
        refused[msg.id] = msg.error.message;
      });
      session.router.post({
        k: "sub-live",
        id: "read-model",
        sql: query,
        params: [],
      });
    }, projectionQuery);
  };
  const leave = async (method) => {
    await page.evaluate((method) => {
      session.router.post({ k: "unsub-live", id: "read-model" });
      return session.admin(method);
    }, method);
    await page.waitForFunction(() => reloads.length);
  };
  await open();
  const inspect = (method, ...args) =>
    page.evaluate(([name, args]) => inspect(name, ...args), [method, args]);
  const rows = () => page.evaluate(() => getRows());
  const pause = async () => {
    const deadline = Date.now() + 15000;
    while (true) {
      const status = await inspect("catchUp.status");
      if (
        status.consumers.length === 2 &&
        status.consumers.every(
          (c) => c.appliedThrough === status.watermark.head,
        )
      )
        return;
      if (Date.now() > deadline)
        throw Error("Processors did not reach head " + JSON.stringify(status));
      await delay(20);
    }
  };
  const table = projectionQuery.match(/FROM (\S+)/)[1];
  for (const [sql, reason] of [
    ["DELETE FROM ph_records", /QueryNotApproved.* worker\.mjs/],
    ["SELECT * FROM ph_records", /"ph_records" does not exist/],
    [`INSERT INTO ${table} (key) VALUES ('page')`, /QueryNotApproved/],
    [`DROP TABLE ${table}`, /QueryNotApproved/],
  ]) {
    await assert.rejects(
      page.evaluate((sql) => session.query(sql), sql),
      reason,
    );
    const live = await page.evaluate(async (sql) => {
      session.router.post({ k: "sub-live", id: sql, sql, params: [] });
      while (!refused[sql]) await new Promise((r) => setTimeout(r, 10));
      return refused[sql];
    }, sql);
    assert.match(live, reason);
  }
  await assert.rejects(inspect("db.query", "SELECT 1"), /AdminDeniedError/);
  await assert.rejects(
    page.evaluate(() =>
      session.request({
        k: "req",
        method: "internal.processorState",
        args: [{}],
      }),
    ),
    /ReservedMethod/,
  );
  // The database of the processors is a second PGlite from the same file.
  const settings = await page.evaluate(() =>
    session.query("SELECT current_setting('shared_buffers') AS buffers"),
  );
  assert.deepEqual(settings, [{ buffers: "16MB" }]);
  const { id, drive } = await page.evaluate(async () => {
    const drive = (
      await (
        await client.write.drives.create({ global: { name: "Goals" } })
      ).document()
    ).header.id;
    const id = (await client.createEmpty("lab/sprint", { name: "Work" })).header
      .id;
    globalThis.change = async (goal) => {
      const h = await client.write.execute(id, "main", [
        Sprint.actions.setGoal({ goal }),
      ]);
      await h.readable;
    };
    await change("one");
    await change("two");
    return { id, drive };
  });
  await pause();
  const expected = ["one", "two", "mirror"].flatMap((goal) =>
    ["reader", "writer"].map((source) => ({ source, drive, item: id, goal })),
  );
  // A processor gets every document of the server, also one in no drive.
  assert.deepEqual(await rows(), expected.slice(0, 4));
  await page.evaluate(
    async ({ id, drive }) => {
      const folder = await client.write.drives.addFolder(drive, "Folder");
      await folder.readable;
      await client.write.addRelationship(drive, id, "drive/child", {
        kind: "file",
        parentFolderId: folder.nodeId,
        documentType: "lab/sprint",
      });
      await change("mirror");
    },
    { id, drive },
  );
  await pause();
  await page.waitForFunction(
    () => live.some((items) => items.length === 6),
    null,
    { timeout: 8000 },
  );
  assert.deepEqual(await rows(), expected);
  assert.deepEqual(
    await page.evaluate(
      async (id) =>
        (await client.read.get(id)).state.global.tasks.map((t) => t.id),
      id,
    ),
    ["writer-followup"],
  );
  // Dispatch adds a new event while the original delivery is in flight.
  // Wait against the new head before comparing the durable ordinals.
  await pause();
  const before = await inspect("processors.getAll");
  assert.deepEqual(
    before.map((r) => r.status),
    ["active", "active"],
  );
  assert.equal((await inspect("processors.timing")).processors.length, 2);
  console.log(
    "PASS typed processor factories · documents outside a drive · historical state · read-only and dispatch scopes · live Kysely projection",
  );
  await leave("restart");
  await open();
  await pause();
  const after = await inspect("processors.getAll");
  assert.deepEqual(
    after.map((r) => r.lastOrdinal),
    before.map((r) => r.lastOrdinal),
  );
  const reopened = await rows();
  assert.deepEqual(reopened.slice(2), expected);
  assert.deepEqual(
    reopened.slice(0, 2).map((r) => r.goal),
    ["close", "close"],
  );
  await inspect("catchUp.setPriority", { mode: "fixed", level: 0 });
  await inspect("processors.rerun", "reader", { clear: true, fromOrdinal: 0 });
  assert.equal((await inspect("catchUp.priority")).level, 0);
  assert.deepEqual(
    (await rows()).filter((r) => r.source === "reader"),
    [],
  );
  await inspect("catchUp.setPriority", { mode: "dynamic" });
  await pause();
  assert.deepEqual(
    (await rows()).filter((row) => row.item === id),
    expected,
  );
  await page.evaluate(() => change("after restart"));
  await pause();
  assert.equal(
    (await rows()).filter((row) => row.goal === "after restart").length,
    2,
  );
  assert.equal((await inspect("catchUp.sweepNow")).length, 2);
  console.log(
    "PASS disconnect hooks · durable cursors · analytics series · pause, clear and replay · catch-up inspection",
  );
  // The marker can arrive without the deletion, so only it may do this.
  await page.evaluate(
    (id) =>
      new Promise((resolve) => {
        port.addEventListener("message", ({ data }) => {
          if (data?.k === "test-purged") resolve();
        });
        port.postMessage({ k: "test-purge", id, type: "lab/sprint" });
      }),
    id,
  );
  await leave("restart");
  await open();
  await pause();
  assert.deepEqual(
    (await rows()).filter((row) => row.item === id),
    [],
  );
  assert.ok((await rows()).length > 0);
  console.log("PASS a purged document leaves no projected rows");
  // Chromium refuses a value of this size, so the file must be in parts.
  const project = (more) =>
    page.evaluate(
      (more) => ask("test-projection", "test-projected", { mib: 135, ...more }),
      more,
    );
  await project();
  const { error } = await project({ refuse: true });
  assert.match(error, /StorageWriteFailed: QuotaExceededError/);
  const large = await project();
  assert.equal(large.changed, 5001);
  assert.ok(large.size > 130 * 1024 * 1024, `Only ${large.size} bytes`);
  await leave("restart");
  await open();
  await pause();
  assert.deepEqual(await project(), large);
  assert.ok((await rows()).length > 0);
  console.log(
    "PASS a processor table of 135 MiB is kept, also after a write that the browser refused",
  );
  await leave("clearStorage");
  await open();
  await pause();
  assert.deepEqual(await rows(), []);
  assert.equal((await inspect("catchUp.status")).watermark.head, 0);
  console.log("PASS explicit clear removes projections and Reactor state");
} finally {
  clearTimeout(limit);
  await browser?.close();
  server.closeAllConnections();
  server.close();
}
