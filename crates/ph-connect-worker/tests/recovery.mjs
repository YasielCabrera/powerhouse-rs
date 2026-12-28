// How tabs leave a worker that cannot continue: another release, another
// owner of the profile, a damaged or full store, and the two controls that the
// user of the page always has.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
import { largest } from "./storage.mjs";

const MIB = 1024 * 1024;
const server = createServer(serveFixtures);
server.listen(0, "127.0.0.1");
await once(server, "listening");
const origin = "http://127.0.0.1:" + server.address().port;
let browser;
const limit = setTimeout(() => {
  console.error("The recovery test did not finish in time");
  process.exit(1);
}, 180000);
try {
  browser = await launch();
  const context = await browser.newContext();
  const tab = async () => {
    const page = await context.newPage();
    page.setDefaultTimeout(30000);
    page.on("pageerror", (e) => console.error("page", e.message));
    if (process.env.PH_DEBUG_BROWSER)
      page.on("console", (m) => console.log(m.text().slice(0, 400)));
    await page.goto(origin);
    await page.waitForFunction(() => typeof boot === "function");
    return page;
  };
  const boot = (page, namespace, build) =>
    page.evaluate(
      ([ns, build]) => globalThis.boot(ns, true, 4, "sprint", build),
      [namespace, build],
    );
  const reload = async (page) => {
    await page.reload();
    await page.waitForFunction(() => typeof boot === "function");
  };
  const reloaded = (page, reason) =>
    page.waitForFunction((r) => globalThis.reloads?.includes(r), reason);
  const owner = async (page) =>
    (await page.evaluate(() => session.admin("info"))).ownerId;
  const create = (page) =>
    page.evaluate(
      async () =>
        (await client.createEmpty("lab/sprint", { name: "Plan" })).header.id,
    );
  const setGoal = (page, id, goal) =>
    page.evaluate(
      async ([id, goal]) => {
        const handle = await client.write.execute(id, "main", [
          Sprint.actions.setGoal({ goal }),
        ]);
        await handle.readable;
      },
      [id, goal],
    );
  const goal = (page, id) =>
    page.evaluate(
      async (id) => (await client.read.get(id)).state.global.goal,
      id,
    );

  const old = await tab();
  await boot(old, "releases", "one");
  const info = await old.evaluate(() => session.admin("info"));
  assert.equal(typeof info.featureFlags, "string");
  const id = await create(old);
  // The worker accepted this write and still waits for its approval.
  await old.evaluate((id) => {
    globalThis.pending = client.write
      .execute(id, "main", [Sprint.actions.setGoal({ goal: "Slow approval" })])
      .then(
        () => "accepted",
        (error) => String(error),
      );
  }, id);
  const next = await tab();
  const refused = assert.rejects(
    boot(next, "releases", "two"),
    /version mismatch/,
  );
  // The old worker refuses new calls from the moment of the switch. Only then
  // the approval comes, so the switch has to wait for this write.
  while (
    await goal(old, id).then(
      () => true,
      () => false,
    )
  )
    await new Promise((r) => setTimeout(r, 50));
  await old.evaluate(() => port.postMessage({ k: "test-approve" }));
  await refused;
  await reloaded(old, "reactor version mismatch");
  assert.equal(await old.evaluate(() => pending), "accepted");
  assert.equal(await next.evaluate(() => reloads.length), 1);
  await assert.rejects(setGoal(old, id, "Too late"), /WorkerRetiredError/);
  const generation = await old.evaluate(() =>
    localStorage.getItem("ph-reactor-gen:releases"),
  );
  assert.equal(generation, "v4-two-" + info.ownerId.slice(0, 8));
  await Promise.all([reload(old), reload(next)]);
  await Promise.all([
    boot(old, "releases", "two"),
    boot(next, "releases", "two"),
  ]);
  assert.equal(await owner(old), await owner(next));
  assert.notEqual(await owner(old), info.ownerId);
  assert.equal(await goal(old, id), "Slow approval");
  await setGoal(next, id, "Second release");
  assert.equal(await goal(old, id), "Second release");
  console.log(
    "PASS a new release moves both tabs to one new worker and keeps the pending write",
  );

  const older = await tab();
  await assert.rejects(
    older.evaluate(() => globalThis.boot("protocol", true, 3)),
    /version mismatch/,
  );
  assert.match(
    await older.evaluate(() => localStorage.getItem("ph-reactor-gen:protocol")),
    /^v3-/,
  );
  await older.close();
  console.log("PASS another protocol version gets another worker");

  const holder = await tab();
  await holder.evaluate(
    () =>
      new Promise((granted) =>
        navigator.locks.request("ph-rust-v1-waiting", () => {
          granted();
          return new Promise((release) => (globalThis.release = release));
        }),
      ),
  );
  const waiter = await tab();
  // Connect shows its waiting status while this request is pending.
  const waiting = () =>
    waiter.evaluate(async () =>
      (await navigator.locks.query()).pending.some(
        ({ name }) => name === "ph-connect:pglite:waiting",
      ),
    );
  await waiter.evaluate(() => {
    globalThis.opened = false;
    globalThis.opening = boot("waiting").then(() => (globalThis.opened = true));
  });
  while (!(await waiting())) await new Promise((r) => setTimeout(r, 50));
  assert.equal(await waiter.evaluate(() => opened), false);
  await holder.evaluate(() => release());
  await waiter.evaluate(() => opening);
  await create(waiter);
  assert.equal(await waiting(), false);
  assert.deepEqual(await waiter.evaluate(() => reloads), []);
  await holder.close();
  await waiter.close();
  console.log("PASS a second owner reports that it waits and then opens");

  await assert.rejects(
    old.evaluate(() =>
      session.request({ k: "inspector-op", method: "queue.pause", args: [] }),
    ),
    /AdminDeniedError.*queue\.pause.*allowAdmin/,
  );
  await old.evaluate(() => session.admin("restart"));
  await Promise.all([old, next].map((page) => reloaded(page, "admin restart")));
  await reload(old);
  await boot(old, "releases", "two");
  assert.equal(await goal(old, id), "Second release");
  await next.close();
  await old.evaluate(() => session.admin("clearStorage"));
  await reloaded(old, "storage cleared");
  await reload(old);
  const cleared = await boot(old, "releases", "two");
  assert.equal(cleared.key, info.key);
  assert.equal((await old.evaluate(() => session.query(sql)))[0].n, 0);
  await old.close();
  console.log("PASS restart and clear storage need no permission");

  const full = await tab();
  await boot(full, "limit");
  const kept = await create(full);
  const fill = (page, input) =>
    page.evaluate(
      (input) =>
        new Promise((resolve) => {
          const done = ({ data }) => {
            if (data?.k !== "test-filled") return;
            port.removeEventListener("message", done);
            resolve(data.error);
          };
          port.addEventListener("message", done);
          port.postMessage({ k: "test-fill", ...input });
        }),
      input,
    );
  // Chromium refuses a stored value of 127 MiB, and this file is larger.
  for (const copies of [113, 16])
    assert.equal(await fill(full, { copies, size: MIB }), undefined);
  await setGoal(full, kept, "Past the limit of a value");
  assert((await largest(full, "limit")).value <= 16 * MIB);
  await full.close();
  const repaired = await tab();
  await boot(repaired, "limit");
  assert.equal(await goal(repaired, kept), "Past the limit of a value");
  await setGoal(repaired, kept, "After the cleanup");
  assert.equal(await goal(repaired, kept), "After the cleanup");
  assert((await largest(repaired, "limit")).file < 8 * MIB);
  console.log("PASS a file above the limit of a value works and is cleaned");

  const compared = await repaired.evaluate(() =>
    ask("test-files", "test-compared"),
  );
  assert.deepEqual(compared.different, []);
  assert.equal(compared.lists, 1);
  console.log(
    "PASS the browser has the files of the memory, and listed them once",
  );

  // The worker ends without closing its database.
  const cut = await tab();
  await boot(cut, "cut");
  const inTable = (page, input) =>
    page.evaluate((input) => ask("test-rows", "test-counted", input), input);
  assert.equal((await inTable(cut, { cut: true })).rows, 200);
  await cut.close();
  const opened = await tab();
  await boot(opened, "cut");
  assert.equal((await inTable(opened)).rows, 200);
  await opened.close();
  console.log("PASS a table that became shorter stays so after a crash");

  const pair = [await tab(), await tab()];
  for (const page of pair) await boot(page, "stuck");
  const safe = await create(pair[0]);
  await setGoal(pair[0], safe, "Before the failure");
  const failure = await fill(pair[0], { copies: 40, size: MIB, space: 20 });
  assert.match(failure, /StorageWriteFailed: QuotaExceededError/);
  for (const page of pair) await reloaded(page, "storage session poisoned");
  await assert.rejects(goal(pair[0], safe), /WorkerRetiredError/);
  // The last complete copy opens again.
  for (const page of pair) await reload(page);
  for (const page of pair) await boot(page, "stuck");
  assert.equal(await goal(pair[0], safe), "Before the failure");
  void fill(pair[0], { copies: 40, size: MIB, space: 20 }).catch(() => {});
  for (const page of pair) await reloaded(page, "storage session poisoned");
  // Both tabs stay, as Connect does after the last reload that it allows.
  await pair[0].evaluate(() => session.admin("clearStorage"));
  for (const page of pair) await reloaded(page, "storage cleared");
  // The other tab still holds the old worker.
  await reload(pair[0]);
  await boot(pair[0], "stuck");
  await create(pair[0]);
  for (const page of pair) await page.close();
  console.log(
    "PASS a full store keeps its last copy, and clear storage releases it",
  );

  assert.equal(
    await fill(repaired, { copies: 1, size: 1, broken: true }),
    undefined,
  );
  await repaired.evaluate(() => session.admin("restart"));
  await reloaded(repaired, "admin restart");
  await reload(repaired);
  await assert.rejects(boot(repaired, "limit"), /EOF while parsing/);
  const state = await repaired.evaluate(() => ({ bootErrors, reloads }));
  assert.match(state.bootErrors[0], /EOF while parsing/);
  assert.deepEqual(state.reloads, []);
  await repaired.evaluate(() => clear());
  await reload(repaired);
  await boot(repaired, "limit");
  await create(repaired);
  console.log(
    "PASS a damaged profile names the reason without a reload and can be cleared",
  );
} finally {
  clearTimeout(limit);
  await browser?.close();
  server.closeAllConnections();
  server.close();
}
