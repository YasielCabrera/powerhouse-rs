import { launch } from "../launch.mjs";
import { sample } from "./measure.mjs";
import { randomUUID } from "node:crypto";
import { readFileSync, statSync } from "node:fs";
import { createServer } from "node:http";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { performance } from "node:perf_hooks";
import { gzipSync } from "node:zlib";
import assert from "node:assert/strict";
import { rust, until } from "../../../../interop/mesh-peer.mjs";

const debug = !!process.env.PH_DEBUG_BROWSER;
const files = new Set([
  "reference.mjs",
  "connect-tab.mjs",
  "owner.mjs",
  "key-worker.mjs",
  "reactor_drive_model.wasm",
  "reactor_group_model.wasm",
  "ph_connect_worker_bg.wasm",
  "pglite.wasm",
  "pglite.data",
]);
const asset = (name) => "target/browser/" + name;
let offline = false;
let refuse = false;
const hub = await rust();
const server = createServer(async (req, res) => {
  const name = req.url.split("?")[0].slice(1);
  if (name === "console" && debug) {
    for await (const chunk of req)
      console.error("worker", chunk.toString().slice(0, 420));
    return res.end();
  }
  if (!name) {
    res.writeHead(200, { "content-type": "text/html" });
    return res.end(
      '<!doctype html><meta charset="utf-8"><link rel="icon" href="data:,"><script type="module" src="/connect-tab.mjs"></script>',
    );
  }
  if (name === "graphql/r" && req.method === "POST") {
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = Buffer.concat(chunks);
      const parsed = JSON.parse(body);
      const kind =
        parsed.query.match(
          /touchChannel|pushSyncEnvelopes|pollSyncEnvelopes/,
        )?.[0] ?? "other";
      if (debug && kind !== "pollSyncEnvelopes")
        console.log(
          "traffic",
          kind,
          offline,
          parsed.variables?.envelopes?.flatMap((e) =>
            e.operations?.map((r) => r.operation.action.type),
          ),
        );
      if (offline) {
        res.writeHead(503);
        return res.end();
      }
      if (refuse && kind === "pushSyncEnvelopes") {
        res.writeHead(200, { "content-type": "application/json" });
        return res.end('{"errors":[{"message":"Forbidden"}]}');
      }
      const result = await fetch(hub.url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...(req.headers["drive-id"]
            ? { "drive-id": req.headers["drive-id"] }
            : {}),
        },
        body,
      });
      const text = await result.text();
      if (debug && (JSON.parse(text).errors || kind === "pushSyncEnvelopes"))
        console.log("reply", result.status, text.slice(0, 180));
      res.writeHead(result.status, { "content-type": "application/json" });
      return res.end(text);
    } catch {
      res.writeHead(503);
      return res.end();
    }
  }
  if (!files.has(name)) {
    if (debug) console.error("No browser asset", name);
    res.writeHead(name === "graphql/r" ? 503 : 404);
    return res.end();
  }
  const body = readFileSync(asset(name));
  res.writeHead(200, {
    "content-type": name.endsWith(".wasm")
      ? "application/wasm"
      : name.endsWith(".mjs")
        ? "text/javascript"
        : "application/octet-stream",
    "content-length": body.length,
  });
  res.end(body);
});
let browser;
const deadline = (promise, label, ms = 24000) =>
  Promise.race([
    promise,
    new Promise((_, reject) =>
      AbortSignal.timeout(ms).addEventListener("abort", () =>
        reject(Error(label + " timed out")),
      ),
    ),
  ]);
try {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const origin = "http://127.0.0.1:" + server.address().port;
  browser = await launch();
  for (const mode of process.argv.slice(2).length
    ? process.argv.slice(2)
    : ["reference", "owner", "handoff", "ports", "queries"]) {
    const namespace = "ph-" + mode + "-" + randomUUID();
    if (mode === "ports") {
      const context = await browser.newContext();
      try {
        const p = await context.newPage();
        p.on("pageerror", (e) => console.error(e.message));
        if (debug)
          p.on("console", (m) => console.error(m.text().slice(0, 280)));
        await p.goto(origin);
        await p.waitForFunction(() => typeof portsJourney === "function");
        await deadline(
          p.evaluate((ns) => portsJourney(ns), "broker-" + randomUUID()),
          "local message ports",
          42000,
        );
        console.log(
          "PASS TypeScript and Rust workers synchronized a drive in both directions over a MessageChannel and retired it",
        );
      } finally {
        await context.close();
      }
      continue;
    }
    if (mode === "queries") {
      const context = await browser.newContext();
      try {
        const p = await context.newPage();
        p.on("pageerror", (e) => console.error(e.message));
        await p.goto(origin);
        await p.waitForFunction(() => typeof start === "function");
        await deadline(
          p.evaluate((ns) => start("owner", ns), namespace),
          "worker with a processor",
        );
        const shows = (drive, text) =>
          p.waitForFunction(
            ([drive, text]) =>
              document.getElementById("goals-" + drive)?.textContent === text,
            [drive, text],
            { timeout: 15000 },
          );
        const one = await p.evaluate(() => addDrive("One"));
        const first = await p.evaluate((d) => addSprint(d, "Launch"), one);
        await p.evaluate((drive) => showGoals([drive]), one);
        await shows(one, "Launch");
        // The tables of this drive do not exist when the worker starts.
        const two = await p.evaluate(() => addDrive("Two"));
        await p.evaluate((d) => addSprint(d, "Rest"), two);
        await p.evaluate((drive) => showGoals([drive]), two);
        await shows(two, "Rest");
        await p.evaluate((id) => setGoal(id, "Launch again"), first);
        await shows(one, "Launch again");
        await p.evaluate((d) => addSprint(d, "Sleep"), two);
        await shows(two, "Rest, Sleep");
        await shows(one, "Launch again");
        console.log(
          "PASS an editor with useRelationalQuery follows the tables of two drives without a list of statements",
        );
      } finally {
        await context.close();
      }
      continue;
    }
    if (mode === "handoff") {
      offline = true;
      const context = await browser.newContext();
      context.on("console", (msg) => {
        if (debug || msg.type() === "error")
          console.error(msg.type(), msg.text().slice(0, 270));
      });
      const open = async (known) => {
        const p = await context.newPage();
        await p.goto(origin);
        await p.waitForFunction(() => typeof handoff === "function");
        const info = await deadline(
          p.evaluate(([ns, known]) => handoff(ns, known), [namespace, known]),
          "setup for offline switch",
        );
        return { p, info };
      };
      const { p, info } = await open();
      assert.equal(info.active, "ts");
      const second = await open(info);
      await context.setOffline(true);
      const imported = await p.evaluate(() => migrate("rust"));
      assert.equal(imported.documents, 2);
      assert.equal(imported.operations, 6);
      assert.equal(await second.p.evaluate(() => offlineChange()), "rust");
      const exported = await p.evaluate(() => migrate("ts"));
      assert.equal(exported.operations, 1);
      assert.equal(
        (await second.p.evaluate(() => activeRead())).tasks[0].done,
        true,
      );
      await Promise.all([p.close(), second.p.close()]);
      await context.setOffline(false);
      const restored = await open(info);
      assert.equal(restored.info.active, "ts");
      assert.equal(
        (await restored.p.evaluate(() => activeRead())).tasks[0].done,
        true,
      );
      await assert.rejects(
        restored.p.evaluate(() => refuseDivergent()),
        /destination has independent changes/,
      );
      assert.equal(await restored.p.evaluate(() => gate.active()), "ts");
      await context.close();
      offline = false;
      console.log(
        "PASS  Offline TS → Rust → TS worker handoff, signed writes from a second tab, two durable stores, divergent destination refused",
      );
      continue;
    }
    const drive = await hub.create("powerhouse/reactor-drive", "Browser");
    const id = await hub.create("lab/sprint", "Travel", drive);
    await hub.apply(id, "ADD_TASK", { id: "coffee", title: "Get coffee" });
    const context = await browser.newContext();
    context.on("console", (msg) => {
      if (debug || msg.type() === "error")
        console.error(msg.type(), msg.text().slice(0, 410));
    });
    const tab = async () => {
      const page = await context.newPage();
      page.on("pageerror", (e) => console.error(e.stack?.slice(0, 750)));
      await page.goto(origin);
      await page.waitForFunction(() => typeof start === "function", null, {
        timeout: 8000,
      });
      const info = await deadline(
        page.evaluate(([mode, ns]) => start(mode, ns), [mode, namespace]),
        mode + " boot",
      );
      if (debug) console.log(mode, info);
      return { page, info };
    };
    const pull = (page) => page.evaluate(() => sync.triggerPull("hub"));
    const read = (page) => page.evaluate((id) => snapshot(id), id);
    const status = (page) => page.evaluate((id) => sync.getSyncStatus(id), id);
    const becomes = (page, expected) =>
      until(
        async () => assert.equal(await status(page), expected),
        mode + " shows " + expected,
      );
    const begin = performance.now();
    const first = await tab();
    const boot = Math.round(performance.now() - begin);
    await first.page.evaluate((drive) => addRemote(drive), drive);
    await pull(first.page);
    await until(
      async () =>
        assert.equal(
          (await read(first.page)).state.tasks[0].title,
          "Get coffee",
        ),
      mode + " reads a Rust drive",
    );
    await becomes(first.page, "SYNCED");
    const second = await tab();
    // The Rust worker also tells a new tab what happened before.
    if (mode === "owner") await becomes(second.page, "SYNCED");
    assert.equal(first.info.info.ownerId, second.info.info.ownerId);
    assert.deepEqual(second.info.remotes, ["hub"]);
    assert.equal(second.info.info.connectedClients, 2);
    const before = await read(second.page);
    await second.page.evaluate((id) => {
      globalThis.edits = [];
      globalThis.stop = client.read.subscribe({ ids: [id] }, (event) =>
        edits.push(event.documents?.[0]?.state?.global),
      );
    }, id);
    offline = true;
    await context.setOffline(true);
    await first.page.evaluate(async (id) => {
      const handle = await client.write.execute(id, "main", [
        Sprint.actions.completeTask({ id: "coffee" }),
      ]);
      await handle.readable;
    }, id);
    await until(
      async () =>
        assert.equal((await read(second.page)).state.tasks[0].done, true),
      mode + " shared offline read",
    );
    await second.page.waitForFunction(
      () => edits.some((s) => s?.tasks?.[0]?.done),
      null,
      { timeout: 7000 },
    );
    await becomes(first.page, "OUTGOING");
    await becomes(second.page, "OUTGOING");
    const changed = await read(second.page);
    assert.equal(changed.ops.length, before.ops.length + 1);
    assert.equal((await hub.get(id)).state.tasks[0].done, false);
    const memory = await sample(browser, first.page, namespace);
    await Promise.all([first.page.close(), second.page.close()]);
    await delay(150);
    await context.setOffline(false);
    const restart = performance.now();
    let third = await tab();
    assert.notEqual(first.info.info.ownerId, third.info.info.ownerId);
    assert.deepEqual(await read(third.page), changed);
    if (mode === "owner") assert.deepEqual(third.info.remotes, ["hub"]);
    if (mode === "owner") await becomes(third.page, "OUTGOING");
    assert.notEqual(await status(third.page), "SYNCED");
    assert.equal((await hub.get(id)).state.tasks[0].done, false);
    const recovery = Math.round(performance.now() - restart);
    offline = false;
    if (mode === "reference" && !third.info.remotes.length) {
      // A zero-ack TS outbox is not automatically backfilled on
      // startup. Rebuild the original channel via Connect's sync API.
      await third.page.evaluate(() => sync.resetChannel("hub"));
      await until(
        async () => assert.equal((await hub.get(id)).state.tasks[0].done, true),
        "TypeScript zero-ack backfill",
      );
      await third.page.close();
      await delay(150);
      third = await tab();
      console.log(
        "OBSERVED  TypeScript worker restored an unavailable remote with its public resetChannel operation",
      );
    }
    assert.deepEqual(third.info.remotes, ["hub"]);
    if (debug)
      console.log(
        "reopen channels",
        await third.page.evaluate(async () => ({
          holds: await sync.listHolds({}),
          states: sync.list().map((r) => r.channel.getConnectionState()),
        })),
      );
    await pull(third.page);
    await until(async () => {
      const saved = await hub.get(id);
      assert.deepEqual(saved.state, changed.state);
      assert.deepEqual(saved.operations.toSorted(), changed.ops);
    }, mode + " resumes its signed outbox");
    await hub.apply(id, "SET_GOAL", { goal: "Rust update" });
    await pull(third.page);
    await until(
      async () =>
        assert.equal((await read(third.page)).state.goal, "Rust update"),
      mode + " sees a new peer edit",
    );
    await becomes(third.page, "SYNCED");
    if (mode === "owner") {
      const report = await third.page.evaluate(
        async ([drive, id]) => {
          const inspect = m.inspector;
          const report = await Promise.all([
            inspect.info(),
            inspect.listDocumentModels(),
            inspect.listDrives(undefined, 1),
            inspect.checkDriveIntegrity(drive, "main"),
            inspect.getQueueState(),
            inspect.validateDocument(id),
          ]);
          for (const call of [
            () => inspect.pauseQueue(),
            () => inspect.queryDb("select 1"),
          ]) {
            try {
              await call();
              throw Error("Unexpected operator access");
            } catch (e) {
              if (!/Denied|Approved/.test(String(e))) throw e;
            }
          }
          return report;
        },
        [drive, id],
      );
      assert.equal(report[0].storage.persistence, "idb");
      assert(report[1].some((m) => m.documentType === "lab/sprint"));
      assert.equal(report[2].results[0].driveId, drive);
      assert.equal(report[2].results[0].fileCount, 1);
      assert.deepEqual(report[3].missingDocuments, []);
      assert.equal(report[4].totalPending, 0);
      assert.equal(report[5].isConsistent, true);
      console.log(
        "PASS  Connect inspector sees drive, supported models and signed replay. Queue and SQL controls denied.",
      );
      const inspection = await third.page.evaluate(async () => {
        const before = await sync.inspectRemote("hub");
        const all = await sync.inspectRemotes();
        const letters = await sync.listDeadLetters("hub");
        const supports = sync.agreement().peer("hub");
        const status = sync.getByName("hub").channel.getConnectionState().state;
        await sync.resetChannel("hub");
        return { before, count: all.length, letters, supports, status };
      });
      assert.equal(inspection.count, 1);
      assert.equal(inspection.status, "connected");
      assert.equal(inspection.before.remoteName, "hub");
      assert(
        inspection.before.inboxCursor.liveAckOrdinal > 0 &&
          inspection.before.outboxCursor.liveAckOrdinal > 0,
      );
      assert.deepEqual(inspection.before.mailboxDepths, {
        inbox: 0,
        outbox: 0,
        deadLetter: 0,
      });
      assert.deepEqual(inspection.letters.results, []);
      assert(inspection.supports.protocols["base-reducer"].includes(3));
      await assert.rejects(
        third.page.evaluate(() => sync.clearDeadLetter("hub", "absent")),
        /AdminDeniedError/,
      );
      assert.deepEqual(
        (await hub.get(id)).operations.toSorted(),
        (await read(third.page)).ops,
      );
      console.log(
        "PASS  Connect inspector cursors, agreement and live channel rebuild with no duplicate edit",
      );
    }
    refuse = true;
    await third.page.evaluate(async (id) => {
      const goal = Sprint.actions.setGoal({ goal: "Refused" });
      await (
        await client.write.execute(id, "main", [goal])
      ).readable;
    }, id);
    pull(third.page).catch(() => {});
    await becomes(third.page, "ERROR");
    refuse = false;
    const assets = [
      mode + ".mjs",
      ...(mode === "owner"
        ? ["key-worker.mjs", "ph_connect_worker_bg.wasm"]
        : []),
    ];
    console.log(
      "PASS  Connect tab client · " +
        mode +
        " · offline tabs, restart, matching signed history and native edit",
      JSON.stringify({
        bootMs: boot,
        reopenMs: recovery,
        ...memory,
        workerBytes: assets.reduce((n, f) => n + statSync(asset(f)).size, 0),
        workerGzip: assets.reduce(
          (n, f) => n + gzipSync(readFileSync(asset(f))).length,
          0,
        ),
      }),
    );
    await context.close();
  }
} finally {
  await browser?.close();
  server.closeAllConnections?.();
  server.close();
  await hub.close();
}
