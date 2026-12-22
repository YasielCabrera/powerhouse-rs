// Many edits at the same time, and a tab that stands still while they arrive.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { browserName, launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";

// A tab that asks for /pause does nothing else until the answer.
let resume;
const paused = Promise.withResolvers();
const server = createServer((req, res) => {
  if (req.url !== "/pause") return serveFixtures(req, res);
  resume = () => res.writeHead(200).end();
  paused.resolve();
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
const origin = "http://127.0.0.1:" + server.address().port;
let browser;
const limit = setTimeout(() => {
  console.error("The burst test did not finish in time");
  process.exit(1);
}, 180000);
try {
  browser = await launch();
  const context = await browser.newContext();
  const tab = async (namespace) => {
    const page = await context.newPage();
    page.setDefaultTimeout(60000);
    page.on("pageerror", (e) => console.error("page", e.message));
    await page.goto(origin);
    await page.waitForFunction(() => typeof boot === "function");
    await page.evaluate((namespace) => boot(namespace), namespace);
    return page;
  };
  const create = (page, type) =>
    page.evaluate(
      async (type) =>
        (await client.createEmpty(type, { name: "Plan" })).header.id,
      type,
    );

  const EDITS = 300;
  const editor = await tab("edits");
  const sprint = await create(editor, "lab/sprint");
  const burst = await editor.evaluate(
    async ([id, edits]) => {
      const events = [];
      client.read.subscribe({ ids: [id] }, (event) =>
        events.push([
          event.type,
          event.documents[0].state.global.tasks.map((task) => task.id),
        ]),
      );
      // The answer shows that the worker has the subscription.
      await client.read.get(id);
      let done = 0;
      let half;
      await Promise.all(
        Array.from({ length: edits }, async (_, n) => {
          const handle = await client.write.execute(id, "main", [
            Sprint.actions.addTask({ id: "t" + n, title: "Task " + n }),
          ]);
          await handle.readable;
          if (++done === edits / 2) half = events.length;
        }),
      );
      while (events.length < edits) await new Promise((r) => setTimeout(r, 20));
      return { events, half, reloads };
    },
    [sprint, EDITS],
  );
  assert(burst.half >= EDITS / 2, burst.half + " events after half the edits");
  assert.equal(burst.events.length, EDITS);
  const last = burst.events.at(-1)[1];
  assert.equal(new Set(last).size, EDITS);
  burst.events.forEach(([type, tasks], n) => {
    assert.equal(type, "updated");
    // An event shows its own edit, and never an older state than before.
    assert(tasks.length > n);
    assert(tasks.length >= (burst.events[n - 1]?.[1].length ?? 0));
    assert.deepEqual(tasks, last.slice(0, tasks.length));
  });
  assert.deepEqual(burst.reloads, []);
  console.log("PASS subscribers follow " + EDITS + " edits while they run");

  // The end of the only tab ends the worker in the middle of the burst.
  await editor.evaluate((id) => {
    for (let n = 0; n < 300; n++)
      client.write
        .execute(id, "main", [
          Sprint.actions.addTask({ id: "late" + n, title: "Late " + n }),
        ])
        .then((handle) => handle.readable)
        .then(() => localStorage.setItem("late" + n, "written"));
  }, sprint);
  await editor.waitForFunction(() =>
    Object.keys(localStorage).some((key) => key.startsWith("late")),
  );
  await editor.close();
  const next = await tab("edits");
  const { written, stored } = await next.evaluate(
    async (id) => ({
      written: Object.keys(localStorage).filter((key) =>
        key.startsWith("late"),
      ),
      stored: (await client.read.get(id)).state.global.tasks.map((t) => t.id),
    }),
    sprint,
  );
  assert(written.length > 0);
  assert.deepEqual(
    written.filter((task) => !stored.includes(task)),
    [],
  );
  await next.close();
  console.log("PASS an edit that was reported survives the end of the worker");

  // As in a first sync, the drive arrives before the document of its file.
  const synced = await tab("arrival");
  const parent = await create(synced, "powerhouse/reactor-drive");
  const listed = await synced.evaluate(async (id) => {
    const changes = [];
    client.read.subscribe({ type: "powerhouse/reactor-drive" }, (event) =>
      changes.push(event.type),
    );
    const draft = await client.read.newDocument("lab/sprint", { name: "Plan" });
    const input = {
      sourceId: id,
      targetId: draft.header.id,
      relationshipType: "drive/child",
      metadata: {
        kind: "file",
        parentFolderId: null,
        documentType: draft.header.documentType,
      },
    };
    const timestampUtcMs = new Date().toISOString();
    const link = { type: "ADD_RELATIONSHIP", scope: "document", input };
    await (
      await client.write.execute(id, "main", [
        { id: crypto.randomUUID(), timestampUtcMs, ...link },
      ])
    ).readable;
    const list = async () =>
      (await client.read.drives.listNodes(id)).results.map((node) => node.id);
    const before = await list();
    changes.length = 0;
    await (
      await client.write.create(draft)
    ).readable;
    while (!changes.includes("updated"))
      await new Promise((resolve) => setTimeout(resolve, 20));
    return { before, after: await list(), id: draft.header.id };
  }, parent);
  assert.deepEqual(listed.before, []);
  assert.deepEqual(listed.after, [listed.id]);
  await synced.close();
  console.log("PASS a tab learns that the document of a listed file arrived");

  const writer = await tab("pause");
  const reader = await tab("pause");
  const drive = await create(writer, "powerhouse/reactor-drive");
  await reader.evaluate(async (id) => {
    globalThis.names = [];
    client.read.subscribe({ ids: [id] }, (event) =>
      names.push(event.documents[0].header.name),
    );
    await client.read.get(id);
    const draft = document.createElement("input");
    draft.value = "Not saved yet";
    document.body.append(draft);
    setTimeout(() => {
      const request = new XMLHttpRequest();
      request.open("GET", "/pause", false);
      request.send();
      globalThis.resumed = true;
    });
  }, drive);
  await paused.promise;
  // One job, so the worker cannot answer between its 2,000 events.
  await writer.evaluate(async (id) => {
    const actions = Array.from({ length: 1000 }, () => ({
      id: crypto.randomUUID(),
      type: "ADD_RELATIONSHIP",
      scope: "document",
      timestampUtcMs: new Date().toISOString(),
      input: {
        sourceId: id,
        targetId: crypto.randomUUID(),
        relationshipType: "child",
        metadata: null,
      },
    }));
    await (
      await client.write.execute(id, "main", actions)
    ).readable;
    await (
      await client.write.rename(id, "After the pause")
    ).readable;
  }, drive);
  resume();
  await reader.waitForFunction(() => names.at(-1) === "After the pause");
  const shown = await reader.evaluate(() => ({
    resumed,
    reloads,
    events: names.length,
    draft: document.querySelector("input").value,
  }));
  assert.deepEqual(shown.reloads, []);
  assert.equal(shown.draft, "Not saved yet");
  assert(shown.resumed);
  assert(shown.events < 1024, shown.events + " events after the pause");
  assert.deepEqual(await writer.evaluate(() => reloads), []);
  console.log("PASS a paused tab gets the current state without a reload");
  console.log("PASS " + browserName + " bursts of changes");
} finally {
  clearTimeout(limit);
  await browser?.close();
  server.closeAllConnections();
  server.close();
}
