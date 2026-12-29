import assert from "node:assert/strict";
import { browserName, launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";

const cases = JSON.parse(readFileSync("interop/reducer-cases.json", "utf8"));
const peer = spawn("target/debug/examples/interop_server", [], {
  stdio: ["pipe", "pipe", "inherit"],
});
const peerExit = once(peer, "exit");
const debug = !!process.env.PH_DEBUG_BROWSER;
const lines = createInterface({ input: peer.stdout });
let browser, server;
function deadline(task, label, ms = 20000) {
  const deadline = AbortSignal.timeout(ms);
  return Promise.race([
    task,
    new Promise((_, reject) =>
      deadline.addEventListener("abort", () =>
        reject(new Error(label + " timed out")),
      ),
    ),
  ]);
}
try {
  const [line] = await deadline(
    Promise.race([
      once(lines, "line"),
      peerExit.then(() => {
        throw new Error("Rust peer failed to start");
      }),
    ]),
    "Rust peer",
  );
  const remote = JSON.parse(line);
  // Isolated fixture origin. Only the compiled browser fixtures are served.
  server = createServer(async (req, res) => {
    if (req.url === "/graphql/r" && req.method === "POST") {
      try {
        const result = await fetch(remote.url, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: req,
          duplex: "half",
        });
        res.writeHead(result.status, { "Content-Type": "application/json" });
        return res.end(await result.text());
      } catch {
        res.writeHead(503);
        return res.end();
      }
    }
    if (req.url === "/upload") {
      let size = 0;
      for await (const block of req) {
        size += block.length;
        // Firefox needs more than a second to report enough steps.
        await delay(4);
      }
      return res.end(JSON.stringify(size));
    }
    if (req.url === "/redirected-upload") {
      req.resume();
      res.writeHead(307, { location: "/upload" });
      return res.end();
    }
    serveFixtures(req, res);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const origin = "http://127.0.0.1:" + server.address().port;
  browser = await launch();
  const context = await browser.newContext();
  context.on("console", (msg) => {
    if (debug || msg.type() === "error")
      console.error(msg.type(), msg.text().slice(0, 850));
  });
  const namespace = "test-" + randomUUID();
  async function tab() {
    const page = await context.newPage();
    page.on("pageerror", (error) =>
      console.error("page", error.message, error.stack?.slice(0, 600)),
    );
    await page.goto(origin);
    await page.waitForFunction(() => typeof boot === "function", null, {
      timeout: 5000,
    });
    return page;
  }
  const one = await tab();
  const size = 24 * 1024 * 1024;
  const sent = await one.evaluate((size) => upload("/upload", size), size);
  assert.equal(sent.status, 200);
  assert.equal(sent.received, size);
  assert(sent.blocks > 3, "an upload reports its progress");
  await assert.rejects(
    one.evaluate(() => upload("/redirected-upload", 10)),
    /Failed to fetch/,
  );
  console.log("PASS upload progress, and no upload to a redirected address");
  const info = await deadline(
    one.evaluate((ns) => boot(ns), namespace),
    "first worker",
  );
  assert.equal(info.protocol, 4);
  console.log("worker ready", info.models);
  // PostgreSQL has no second copy of the files, which are in memory already.
  const { buffers, pglite } = await one.evaluate(() =>
    ask("test-measure", "test-measured"),
  );
  assert.equal(buffers, "16MB");
  assert(pglite < 80 * 1024 * 1024, `PGlite has ${pglite} bytes of memory`);
  assert.deepEqual(
    await one.evaluate(() =>
      client.read.getCreateProtocolVersions({ documentType: "lab/sprint" }),
    ),
    { "base-reducer": 3 },
  );
  assert.equal(
    await one.evaluate(() => client.read.getCreateSignaturePolicy()),
    "v2-required",
  );
  const id = await deadline(
    one.evaluate(async () => {
      const draft = await client.read.newDocument("lab/sprint", {
        name: "Browser draft",
      });
      const handle = await client.write.create(draft);
      const written = await handle.written;
      const current = await handle.document();
      if (!written.token || current.header.id !== draft.header.id)
        throw new Error("draft / receipt mismatch");
      return current.header.id;
    }),
    "first write",
  );
  console.log("PASS first signed browser write", id);

  const two = await tab();
  const other = await deadline(
    two.evaluate((ns) => boot(ns), namespace),
    "second tab",
  );
  assert.equal(other.key, info.key);
  const status = await two.evaluate(() => session.admin("info"));
  assert.equal(status.connectedClients, 2);
  await two.evaluate((id) => {
    globalThis.changes = [];
    globalThis.stopWatching = client.read.subscribe({ ids: [id] }, (change) =>
      changes.push(change),
    );
    globalThis.events = [];
    session.router.on("event-live", (msg) =>
      events.push(msg.results.rows[0].n),
    );
    session.router.on("live-err", (msg) => events.push(msg.error.message));
    session.router.post({ k: "sub-live", id: "live", sql, params: [] });
  }, id);
  await two.waitForFunction(() => events.length > 0, null, { timeout: 7000 });
  const before = await two.evaluate(() => events[0]);
  assert.equal(typeof before, "number", JSON.stringify(before));
  const write = await one.evaluate(async (id) => {
    const h = await client.write.execute(id, "main", [
      Sprint.actions.setGoal({ goal: "Offline first" }),
    ]);
    const { job } = await h.readable;
    const doc = await h.document();
    return { job, doc };
  }, id);
  assert.equal(write.job.result.allApplied, true);
  assert.equal(write.doc.state.global.goal, "Offline first");
  await two.waitForFunction(
    () =>
      changes.some(
        (c) => c.documents[0]?.state.global.goal === "Offline first",
      ) && events.length > 1,
    null,
    { timeout: 8000 },
  );
  const jobs = await two.evaluate(async (id) => {
    stopWatching();
    session.router.post({ k: "unsub-live", id: "live" });
    const h = await client.write.execute(id, "main", [
      Sprint.actions.completeTask({ id: "nonexistent" }),
    ]);
    const bad = (await h.readable).job.result;
    const batch = await client.write.executeBatch({
      jobs: [
        {
          documentId: id,
          key: "add",
          scope: "global",
          branch: "main",
          actions: [Sprint.actions.addTask({ id: "a", title: "Learn" })],
          dependsOn: [],
        },
        {
          documentId: id,
          key: "finish",
          scope: "global",
          branch: "main",
          actions: [Sprint.actions.completeTask({ id: "a" })],
          dependsOn: ["add"],
        },
      ],
    });
    await batch.readable;
    const current = await batch.handles.finish.document();
    const targets = await client.write.undoRedoAvailability(id);
    await (
      await client.write.undo(id)
    ).readable;
    const undone = (await client.read.get(id)).state.global.tasks[0].done;
    await (
      await client.write.redo(id)
    ).readable;
    await client.createEmpty("lab/sprint", { name: "Another note" });
    const a = await client.read.find({ type: "lab/sprint" }, undefined, {
      cursor: "",
      limit: 1,
    });
    const b = await a.next();
    const ops = await client.read.getOperations(id, { scopes: ["global"] });
    const events = (await session.query(sql))[0].n;
    return {
      bad,
      done: current.state.global.tasks[0].done,
      targets,
      undone,
      ids: [a.results[0].header.id, b.results[0].header.id],
      ops: ops.results.map((r) => r.action.type),
      events,
    };
  }, id);
  assert.equal(jobs.done, true);
  assert.equal(jobs.targets.canUndo, true);
  assert.equal(jobs.undone, false);
  assert.equal(jobs.bad.actions[0].kind, "reducer-error");
  assert.equal(new Set(jobs.ids).size, 2);
  assert(jobs.ops.includes("RETRACT") && jobs.events > before);
  console.log(
    "PASS two tabs · live PGlite query · subscription · rejected action · batch · undo/redo · next page",
  );
  const rows = await deadline(
    one.evaluate(async ({ model, rows }) => {
      const created = await client.createEmpty(model, { name: "Cases" });
      const { id } = created.header;
      const observed = [];
      for (const { type, input } of rows) {
        const action = {
          id: crypto.randomUUID(),
          timestampUtcMs: new Date().toISOString(),
          scope: "global",
          type,
          input,
        };
        await (
          await client.write.execute(id, "main", [action])
        ).readable;
        observed.push({ state: (await client.read.get(id)).state.global });
      }
      const page = await client.read.getOperations(id, { scopes: ["global"] });
      page.results.forEach(({ error, hash }, i) =>
        Object.assign(observed[i], { error: error ?? null, hash }),
      );
      return observed;
    }, cases),
    "reducer cases",
  );
  cases.rows.forEach((row, i) => {
    // Every engine words its own errors.
    if (row.engineText && browserName !== "chromium") {
      assert(rows[i].error, row.name);
      rows[i].error = row.expect.error;
    }
    assert.deepEqual(rows[i], row.expect, row.name);
  });
  console.log("PASS reducer errors and results match TypeScript", rows.length);
  const folder = await one.evaluate(async (id) => {
    const drive = await (
      await client.write.drives.create({
        global: { name: "Browser workspace" },
      })
    ).document();
    const folder = await client.write.drives.addFolder(
      drive.header.id,
      "Research",
    );
    await folder.readable;
    // `addFile` only takes a new document.
    const refused = await client.write.drives
      .addFile(drive.header.id, await client.read.get(id), folder.nodeId)
      .catch((error) => error.name);
    await (
      await client.write.addRelationship(drive.header.id, id, "drive/child", {
        kind: "file",
        parentFolderId: folder.nodeId,
        documentType: "lab/sprint",
      })
    ).readable;
    const draft = await client.read.newDocument("lab/sprint", {
      name: "Top",
    });
    await (
      await client.write.drives.addFile(drive.header.id, draft)
    ).readable;
    const names = async (...folder) => {
      const list = await client.read.drives.listNodes(
        drive.header.id,
        ...folder,
      );
      return list.results.map((node) => node.id);
    };
    const places = {
      all: (await names()).toSorted(),
      root: (await names(null)).toSorted(),
      expected: [folder.nodeId, draft.header.id].toSorted(),
    };
    const list = await client.read.drives.listNodes(
      drive.header.id,
      folder.nodeId,
    );
    const parents = await client.read.getIncomingRelationshipEdges(
      id,
      "drive/child",
    );
    return {
      refused,
      places,
      list: list.results,
      parents: parents.results,
      id: drive.header.id,
      node: folder.nodeId,
      jobId: folder.jobId,
    };
  }, id);
  assert.equal(folder.refused, "DocumentAlreadyExistsError");
  assert.deepEqual(
    folder.list.map((node) => node.id),
    [id],
  );
  assert.deepEqual(folder.places.root, folder.places.expected);
  assert.deepEqual(
    folder.places.all,
    [id, ...folder.places.expected].toSorted(),
  );
  assert.equal(folder.parents.length, 1);
  assert.ok(folder.jobId);
  assert.equal(
    await two.evaluate(
      async (key) => (await client.read.waitForJob(key)).documentId,
      folder.jobId,
    ),
    folder.id,
  );
  console.log(
    "PASS native system drive · folder insertion · relationship query",
  );
  const receipts = await one.evaluate(
    async ({ drive, parent, source }) => {
      const observed = [];
      async function record(handle, documentId) {
        const {
          job: { id: jobId },
          token,
        } = await handle.readable;
        const job = await client.read.getJobStatus(jobId);
        if (
          !jobId ||
          jobId !== handle.jobId ||
          job.id !== jobId ||
          job.documentId !== documentId ||
          !job.result?.allApplied
        )
          throw Error(
            "Invalid write receipt " +
              JSON.stringify({ jobId, documentId, job }),
          );
        observed.push(jobId);
        return [...new Set(token.coordinates.map((c) => c.documentId))].sort();
      }
      const draft = await client.read.newDocument("lab/sprint", {
        name: "Read back",
      });
      const id = draft.header.id;
      const added = await client.write.drives.addFile(drive, draft, parent);
      const create = await record(added, id);
      const renamed = await client.write.drives.renameNode(
        drive,
        id,
        "Revised",
      );
      await record(renamed, id);
      const name = (await renamed.document()).header.name;
      const moved = await client.write.drives.moveNode(drive, id, undefined);
      await record(moved, drive);
      const copied = await client.write.drives.copyNode(drive, id, parent);
      const copy = await record(copied, drive);
      await record(
        await client.write.addRelationship(source, id, "references", {
          reason: "doc",
        }),
        source,
      );
      const { removed, added: linked } = await client.write.moveRelationship(
        source,
        drive,
        id,
        "references",
      );
      await record(removed, source);
      await record(linked, drive);
      const metadata = (
        await client.read.getIncomingRelationshipEdges(id, "references")
      ).results[0].metadata;
      const unplaced = await client.write.drives.removeNode(drive, id);
      const gone = await record(unplaced, drive);
      const tombstone = (await client.read.get(id)).state.document.isDeleted;
      return { id, name, metadata, create, copy, gone, tombstone, observed };
    },
    { drive: folder.id, parent: folder.node, source: id },
  );
  assert.equal(receipts.name, "Revised");
  assert.deepEqual(receipts.metadata, { reason: "doc" });
  assert.deepEqual(receipts.create, [receipts.id, folder.id].sort());
  assert.deepEqual(receipts.gone, receipts.create);
  assert.ok(receipts.copy.includes(folder.id));
  assert.equal(receipts.copy.length, 2);
  assert.equal(receipts.tombstone, true);
  assert.equal(new Set(receipts.observed).size, 8);
  console.log(
    "PASS composite receipts · primary job and token coordinates · file copy, move and delete · relationship metadata",
  );
  const watched = await one.evaluate(async () => {
    const child = await client.createEmpty("lab/sprint", {
      name: "Event coverage",
    });
    return child.header.id;
  });
  await two.evaluate(async (id) => {
    globalThis.edgeEvents = [];
    globalThis.stopEdges = client.read.subscribe({ ids: [id] }, (e) =>
      edgeEvents.push(e),
    );
    await client.read.get(id);
  }, watched);
  for (const [method, expected] of [
    ["addRelationship", "child_added"],
    ["removeRelationship", "child_removed"],
    ["deleteDocument", "deleted"],
  ]) {
    await one.evaluate(
      async ({ id, watched, method }) => {
        const handle =
          method === "deleteDocument"
            ? await client.write.deleteDocument(watched)
            : await client.write[method](id, watched, "references");
        await handle.readable;
      },
      { id, watched, method },
    );
    await two.waitForFunction(
      (type) => edgeEvents.some((e) => e.type === type),
      expected,
      { timeout: 10000 },
    );
  }
  assert.deepEqual(
    await two.evaluate(() => {
      stopEdges();
      return edgeEvents;
    }),
    [
      {
        type: "child_added",
        documents: [],
        context: { parentId: id, childId: watched },
      },
      {
        type: "child_removed",
        documents: [],
        context: { parentId: id, childId: watched },
      },
      { type: "deleted", documents: [], context: { childId: watched } },
    ],
  );
  console.log(
    "PASS two-tab filtered relationship and deletion events with the TypeScript context",
  );
  const denied = await one.evaluate(async () => {
    const reason = async (f) => {
      try {
        await f();
        return null;
      } catch (error) {
        return [error.name, error.message];
      }
    };
    const ac = new AbortController();
    const pending = reason(() =>
      client.write.createEmpty("delayed", {}, ac.signal),
    );
    ac.abort();
    return await Promise.all([
      pending,
      reason(() => client.write.createEmpty("forbidden")),
      reason(() => session.query("SELECT body FROM ph_records")),
      reason(() => session.packages(["unknown"])),
      reason(() =>
        session.packages(
          [],
          [{ name: "@acme/todo", url: "https://packages.example/todo.js" }],
        ),
      ),
    ]);
  });
  assert.equal(denied[0][0], "AbortError");
  assert.match(denied[1][1], /SignatureDeclined/);
  assert.match(denied[2][1], /QueryNotApproved/);
  assert.match(denied[3][1], /Unapproved package/);
  assert.match(denied[4][1], /fixed when it is built.*@acme\/todo/);
  const contender = await tab();
  await contender.evaluate((ns) => {
    globalThis.opened = false;
    boot(ns, false).then(() => (globalThis.opened = true));
  }, namespace);
  await contender.waitForFunction(
    async (name) =>
      (await navigator.locks.query()).pending.some(
        (lock) => lock.name === name,
      ),
    "ph-rust-v1-" + namespace,
  );
  assert.equal(await contender.evaluate(() => opened), false);
  await contender.close();
  console.log(
    "PASS abort · signing prompt refusal · package and SQL controls · second writer waits",
  );
  await two.evaluate(() => retireProfile());
  await one.evaluate(() => session.packages(["guest"]));
  const guest = await one.evaluate(() => session.admin("info"));
  assert.equal(guest.key, info.key);
  assert(guest.models.some((m) => m.id === "lab/board" && m.version === 2));
  await one.evaluate(() => session.remove(["guest"]));
  await assert.rejects(
    one.evaluate(() => session.remove(["sprint"])),
    /ModelUnavailable/,
  );
  assert.equal(
    await two.evaluate(
      async (id) => (await client.read.get(id)).state.global.goal,
      id,
    ),
    "Offline first",
  );
  console.log(
    "PASS retired tab key provider · package install and removal · protected version history · same signing key",
  );

  const config = {
    name: "hub",
    url: origin + "/graphql/r",
    collection: "drive.main." + remote.drive,
    id: remote.id,
  };
  const received = await deadline(
    two.evaluate(async ({ name, url, collection, id }) => {
      await session.sync(
        "add",
        name,
        collection,
        { type: "graphql", parameters: { url } },
        { branch: "main", documentId: [], scope: [] },
      );
      const report = await session.sync("exchange", name);
      return { report, doc: await client.read.get(id) };
    }, config),
    "browser sync pull",
  );
  assert.equal(received.doc.state.global.tasks[0].title, "From Rust");
  console.log("PASS browser to Switchboard pull", received.report.received);
  await context.setOffline(true);
  await two.evaluate(async (id) => {
    const handle = await client.write.execute(id, "main", [
      Sprint.actions.completeTask({ id: "x" }),
    ]);
    await handle.readable;
  }, remote.id);
  const beforeRestart = await two.evaluate(() => session.admin("info"));
  await context.setOffline(false);
  // Close all tabs without asking the owner for a shutdown. Chrome will
  // terminate the SharedWorker with no opportunity to flush a memory cache.
  await one.close();
  await two.close();
  const next = await tab();
  const afterRestart = await deadline(
    next.evaluate((ns) => boot(ns), namespace),
    "reopen",
  );
  assert.equal(afterRestart.key, info.key);
  const restored = await next.evaluate(
    async (id) => ({
      status: await session.admin("info"),
      doc: await client.read.get(id),
      remotes: await session.sync("list"),
    }),
    remote.id,
  );
  assert.notEqual(restored.status.ownerId, beforeRestart.ownerId);
  assert.equal(restored.doc.state.global.tasks[0].done, true);
  assert.equal(restored.remotes.length, 1);
  const pushed = await deadline(
    next.evaluate(() => session.sync("exchange", "hub")),
    "push after restart",
  );
  assert(pushed.pushed >= 1);
  const check = await fetch(remote.url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: "query($id:String!){document(idOrSlug:$id){document{state}}}",
      variables: { id: remote.id },
    }),
  });
  const serverDoc = await check.json();
  assert.equal(
    serverDoc.data.document.document.state.global.tasks[0].done,
    true,
  );
  const again = await next.evaluate(() => session.sync("exchange", "hub"));
  assert.equal(again.applied, 0);
  assert.equal(again.pushed, 0);
  console.log(
    "PASS offline edit · both tabs killed · key and channels recovered · signed outbox reached Switchboard · quiescent retry",
  );
  const login = { address: "0x123", networkId: "eip155", chainId: 1 };
  await next.evaluate(() =>
    session.identity({ address: "0xwrong", chainId: 1, networkId: "eip155" }),
  );
  await next.waitForFunction(
    () => reloads.includes("identity rejected"),
    null,
    { timeout: 6000 },
  );
  assert.notEqual(
    (await next.evaluate(() => session.admin("info"))).user.address,
    login.address,
  );
  await next.evaluate((user) => session.identity(user), login);
  await next.waitForFunction(() => reloads.includes("identity changed"), null, {
    timeout: 6000,
  });
  assert.deepEqual(
    (await next.evaluate(() => session.admin("info"))).user,
    login,
  );
  await next.evaluate(
    async ({ id, user }) => {
      await session.sync("bindRemote", "hub", user.address);
      await (
        await client.write.execute(id, "main", [
          Sprint.actions.setGoal({ goal: "Unsent under login" }),
        ])
      ).readable;
    },
    { id: remote.id, user: login },
  );
  await next.evaluate(() => session.identity(null));
  await next.waitForFunction(
    () => reloads.filter((r) => r === "identity changed").length === 2,
    null,
    { timeout: 6000 },
  );
  await assert.rejects(
    next.evaluate(() => session.sync("exchange", "hub")),
    /IdentityMismatch/,
  );
  await assert.rejects(
    next.evaluate(() =>
      session.request({ k: "req", method: "sync.reset", args: ["x"] }),
    ),
    /ReservedMethod/,
  );
  await next.evaluate((user) => session.identity(user), login);
  await next.waitForFunction(
    () => reloads.filter((r) => r === "identity changed").length === 3,
    null,
    { timeout: 6000 },
  );
  const recovered = await next.evaluate(() => session.sync("exchange", "hub"));
  assert(recovered.pushed >= 1);
  console.log(
    "PASS unauthorized identity rejected · login, unsent signed edit, logout, channel restriction and authorized resumption",
  );
  await next.evaluate(() => retireProfile());
  await assert.rejects(
    next.evaluate(() => session.packages(["guest"])),
    /No active profile worker/,
  );
  assert.equal(
    await next.evaluate(
      async (id) => (await client.read.get(id)).header.id,
      remote.id,
    ),
    remote.id,
  );
  console.log(
    "PASS missing profile refuses reconfiguration and leaves the live reactor readable",
  );
  await next.evaluate(() => session.close());
  await next.close();
  // Restart a profile whose application no longer has the same models.
  const restarted = "models-" + randomUUID();
  const start = async (packages) => {
    const page = await tab();
    const status = await deadline(
      page.evaluate(
        ([ns, list]) => boot(ns, true, 4, list),
        [restarted, packages],
      ),
      "restart with " + (packages || "no models"),
    );
    return { page, status };
  };
  const stop = async (page) => {
    await page.evaluate(() => session.close());
    await page.close();
  };
  const setGoal = (page, target, input) =>
    page.evaluate(
      async ([target, input]) => {
        const handle = await client.write.execute(target, "main", [
          Sprint.actions.setGoal(input),
        ]);
        return (await handle.document()).state.global.goal;
      },
      [target, input],
    );
  const original = await start("sprint");
  const sprintId = await original.page.evaluate(async () => {
    const draft = await client.read.newDocument("lab/sprint", { name: "Plan" });
    return (await (await client.write.create(draft)).document()).header.id;
  });
  await setGoal(original.page, sprintId, { goal: "First" });
  await stop(original.page);

  const removed = await start("");
  assert.deepEqual(removed.status.readOnlyModels, [
    { documentType: "lab/sprint", version: 1, documents: 1 },
  ]);
  const goal = (page) =>
    page.evaluate(
      async (id) => (await client.read.get(id)).state.global.goal,
      sprintId,
    );
  assert.equal(await goal(removed.page), "First");
  await assert.rejects(
    setGoal(removed.page, sprintId, { goal: "Refused" }),
    /ModelUnavailable/,
  );
  assert.equal(await goal(removed.page), "First");
  await stop(removed.page);

  const edited = await start("edited");
  assert.deepEqual(edited.status.readOnlyModels, []);
  assert.deepEqual(edited.status.changedModels, []);
  assert.equal(await goal(edited.page), "First");
  assert.equal(
    await setGoal(edited.page, sprintId, { goal: "Second" }),
    "Second",
  );
  await stop(edited.page);
  console.log(
    "PASS removed model leaves its documents read only · edited description and optional field keep the profile",
  );
  // Documents of a server arrive before their model. They go on by themselves
  // when it comes with a start, or while the page is open.
  const team = [remote.id];
  for (let n = 0; n < 5; n++) {
    const created = await fetch(remote.url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: `mutation($drive:String!){createEmptyDocument(
          documentType:"lab/sprint",parentIdOrSlug:$drive){id}}`,
        variables: { drive: remote.drive },
      }),
    });
    const { data, errors } = await created.json();
    assert(!errors, JSON.stringify(errors));
    team.push(data.createEmptyDocument.id);
  }
  const has = (page) =>
    page.evaluate(async (ids) => {
      const { results } = await client.read.find({ type: "lab/sprint" });
      const found = new Set(results.map(({ header }) => header.id));
      return ids.filter((id) => found.has(id)).length;
    }, team);
  const arrive = async (page) => {
    while ((await has(page)) < team.length) await delay(50);
  };
  for (const install of ["closed", "open"]) {
    const profile = "waiting-" + randomUUID();
    const visit = async (packages) => {
      const page = await tab();
      const load = page.evaluate(
        ([profile, packages]) => boot(profile, true, 4, packages),
        [profile, packages],
      );
      await deadline(load, "a start with waiting documents");
      return page;
    };
    let page = await visit("");
    await deadline(
      page.evaluate(async ({ name, url, collection }) => {
        const filter = { branch: "main", documentId: [], scope: [] };
        const channel = { type: "graphql", parameters: { url } };
        await session.sync("add", name, collection, channel, filter);
        await session.sync("exchange", name);
      }, config),
      "documents without a model",
    );
    assert.equal(await has(page), 0);
    // The server does not send them again, because they were confirmed.
    if (install === "closed") {
      await stop(page);
      page = await visit("sprint");
    } else await page.evaluate(() => session.packages(["sprint"]));
    await deadline(arrive(page), "the waiting documents");
    await stop(page);
  }
  console.log(
    "PASS documents that wait for a model appear with it, after a start and in an open page",
  );
  const neighbours = await tab();
  const files = await deadline(
    neighbours.evaluate((ns) => shareFiles(ns), "broker-" + randomUUID()),
    "files over a local port",
    60000,
  );
  assert.equal(files.received.header.sizeBytes, files.size);
  assert.equal(files.received.header.fileName, "shared.mp4");
  assert.equal(files.received.hash, files.shared.hash);
  assert.deepEqual(files.refused, ["not-found", "not-found", "not-found"]);
  await neighbours.close();
  console.log(
    "PASS two workers without a server open the same file · other files refused",
  );
  if (browserName === "chromium") {
    const full = await tab();
    await deadline(
      full.evaluate((ns) => boot(ns), namespace),
      "open before quota",
    );
    const cdp = await context.newCDPSession(full);
    const baseline = await full.evaluate(
      async (id) => (await client.read.get(id)).state.global,
      id,
    );
    const { usage } = await cdp.send("Storage.getUsageAndQuota", { origin });
    await cdp.send("Storage.overrideQuotaForOrigin", { origin, quotaSize: 1 });
    if (debug)
      console.log(
        "quota override",
        await cdp.send("Storage.getUsageAndQuota", { origin }),
        await full.evaluate(() => navigator.storage.estimate()),
      );
    // Chromium can retain an origin's old allowance while IndexedDB
    // is open. Prove that a real transaction fails before exercising the worker.
    const quotaProbe = () =>
      full.evaluate(async () => {
        const request = indexedDB.open("quota-proof", 1);
        request.onupgradeneeded = () =>
          request.result.createObjectStore("data");
        return new Promise((resolve) => {
          request.onerror = () => resolve(request.error?.name);
          request.onsuccess = () => {
            const tx = request.result.transaction("data", "readwrite");
            tx.objectStore("data").put(
              crypto.getRandomValues(new Uint8Array(65536)),
              "quota",
            );
            request.result.close();
            tx.oncomplete = () => resolve("large insert succeeded");
            tx.onabort = () => resolve(tx.error?.name);
          };
        });
      });
    const expires = Date.now() + 50000;
    while ((await quotaProbe()) !== "QuotaExceededError") {
      assert(
        Date.now() < expires,
        "Real IndexedDB quota override did not take effect",
      );
      await delay(800);
    }
    console.log(
      "PASS Independent IndexedDB transaction hit QuotaExceededError",
    );
    const attempt = await deadline(
      full.evaluate(async (id) => {
        try {
          const goal = "No space";
          const handle = await client.write.execute(id, "main", [
            Sprint.actions.setGoal({ goal }),
          ]);
          await handle.written;
          return { written: true };
        } catch (error) {
          return { written: false, error: String(error).slice(0, 410) };
        }
      }, id),
      "write while full",
    );
    if (debug) console.log("quota", usage, attempt);
    assert.equal(attempt.written, false);
    await assert.rejects(
      full.evaluate((id) => client.read.get(id), id),
      /storage outcome unknown|reopen|quota/i,
    );
    await cdp.send("Storage.overrideQuotaForOrigin", { origin });
    await cdp.detach();
    await full.close();
    const healthy = await tab();
    const reopened = await deadline(
      healthy.evaluate((ns) => boot(ns), namespace),
      "quota recovery",
    );
    assert.equal(reopened.key, info.key);
    assert.deepEqual(
      await healthy.evaluate(
        async (id) => (await client.read.get(id)).state.global,
        id,
      ),
      baseline,
    );
    await healthy.evaluate(async (id) => {
      const handle = await client.write.execute(id, "main", [
        Sprint.actions.setGoal({ goal: "Resumed" }),
      ]);
      await handle.readable;
    }, id);
    assert.equal(
      await healthy.evaluate(
        async (id) => (await client.read.get(id)).state.global.goal,
        id,
      ),
      "Resumed",
    );
    await healthy.close();
    console.log(
      "PASS quota exhaustion refuses receipt, blocks stale reads, recovers the prior state and permits new writes",
    );
  }
} finally {
  await browser?.close();
  server?.closeAllConnections?.();
  server?.close();
  if (peer.exitCode === null) {
    peer.stdin.end("\n");
    await peerExit;
  }
}
