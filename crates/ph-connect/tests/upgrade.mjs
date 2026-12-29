// A site moves from the TypeScript worker to the Rust worker. The browser keeps
// its profile, and the packaged Rust site answers on the same origin. Then a
// Rust site moves to its next release.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { unzipSync, zipSync } from "fflate";
import { browserName, launch } from "../../ph-connect-worker/tests/launch.mjs";
import { stopServer } from "./stop.mjs";

const temp = mkdtempSync(join(tmpdir(), "ph-upgrade-"));
const env = Object.fromEntries(
  Object.entries(process.env).filter(
    ([key]) =>
      !/^PH_(SWITCHBOARD|REACTOR|RENOWN|CONNECT_(?!SHELL)|ATTACHMENT|USER_DATA|DATA_DIR|OTEL)/.test(
        key,
      ),
  ),
);
const ph = (...args) =>
  JSON.parse(
    execFileSync("target/debug/ph-rs", args, {
      env,
      encoding: "utf8",
      timeout: 180000,
    }),
  );
const store = join(temp, "store");
const node = (...args) => ph("--data-dir", store, ...args);

const config = JSON.parse(
  readFileSync("examples/field-notes/powerhouse.config.json"),
);
const { namespace } = config.connect.instance;
// The TypeScript site has a drive with this address already.
config.connect.drives.defaultDrives = [
  { local: true, id: "handbook", name: "Handbook" },
];
const settings = join(temp, "settings.json");
const archive = join(temp, "site.zip");
writeFileSync(settings, JSON.stringify(config));
const site = ph(
  ...["connect", "build", "examples/field-notes", "--no-build"],
  ...["--settings", settings, "-o", archive],
);

let server, origin, context;
async function start(port, ...args) {
  server = spawn(
    "target/debug/ph-switchboard",
    [
      ...["--host", "127.0.0.1", "--port", String(port)],
      ...["--data-dir", store, "--examples", ...args],
    ],
    {
      env: { ...env, RUST_LOG: "error" },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  const closed = once(server, "close");
  const [line] = await Promise.race([
    once(createInterface({ input: server.stdout }), "line", {
      signal: AbortSignal.timeout(30000),
    }),
    closed.then(() => {
      throw Error("Switchboard exited at startup");
    }),
  ]);
  return JSON.parse(line).url;
}
async function stop() {
  if (!server) return;
  await stopServer(server);
  server = undefined;
}

const types = { wasm: "application/wasm", mjs: "text/javascript" };
let offline = false;
let hub;
// The parts of the TypeScript service worker that matter here. It keeps the
// files of its release, asks the server for the page, and a next one waits.
const earlierServiceWorker = `
  const kept = "/__reactor_worker__/reactor.worker.js";
  const opened = caches.open("earlier-precache");
  addEventListener("install", (event) =>
    event.waitUntil(opened.then((cache) => cache.add(kept))));
  addEventListener("activate", (event) => event.waitUntil(clients.claim()));
  addEventListener("fetch", (event) => {
    if (new URL(event.request.url).pathname === kept)
      event.respondWith(opened.then((cache) => cache.match(kept)));
  });`;
// The earlier deployment: a page with the TypeScript worker, and a Switchboard.
const earlier = createServer(async (request, response) => {
  // The TypeScript site has its worker at the same address as the Rust site.
  const name = basename(
    new URL(request.url, "http://localhost").pathname,
  ).replace("reactor.worker.js", "reference.mjs");
  if (request.method === "POST") {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    if (offline) return response.writeHead(503).end();
    const reply = await fetch(hub + "/graphql/r", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: Buffer.concat(chunks),
    }).catch(() => undefined);
    if (!reply) return response.writeHead(503).end();
    response.writeHead(reply.status, { "content-type": "application/json" });
    return response.end(await reply.text());
  }
  if (name === "service-worker.js") {
    response.writeHead(200, { "content-type": "text/javascript" });
    return response.end(earlierServiceWorker);
  }
  if (!name) {
    response.writeHead(200, { "content-type": "text/html" });
    return response.end(
      '<!doctype html><meta charset="utf-8"><link rel="icon" href="data:,"><script type="module" src="/connect-tab.mjs"></script>',
    );
  }
  try {
    const body = readFileSync(join("target/browser", name));
    const type = types[name.split(".").at(-1)] ?? "application/octet-stream";
    response.writeHead(200, { "content-type": type }).end(body);
  } catch {
    response.writeHead(404).end();
  }
});
async function openEarlier() {
  earlier.listen(origin ? new URL(origin).port : 0, "127.0.0.1");
  await once(earlier, "listening");
  origin = "http://127.0.0.1:" + earlier.address().port;
}
async function closeEarlier() {
  const closed = once(earlier, "close");
  earlier.close();
  earlier.closeAllConnections();
  await closed;
}

const requested = [];
async function browse(profile, options) {
  await context?.close();
  context = await launch(browserName, join(temp, profile), {
    loopbackOnly: true,
    ...options,
  });
  context.on("request", (request) => requested.push(request.url()));
}
async function tab(path = "/") {
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on("pageerror", (e) =>
    console.warn("exception", e.message.slice(0, 300)),
  );
  if (process.env.PH_DEBUG_BROWSER)
    page.on("console", (m) => console.log(m.type(), m.text().slice(0, 400)));
  await page.goto(origin + path);
  return page;
}
const startEarlier = (page) =>
  page.evaluate((name) => {
    globalThis.workerUrl =
      location.origin + "/__reactor_worker__/reactor.worker.js";
    return start("reference", name);
  }, namespace);
async function typescript() {
  const page = await tab();
  await page.waitForFunction(() => typeof start === "function", null, {
    timeout: 8000,
  });
  await startEarlier(page);
  return page;
}
const button = (page, name) => page.getByRole("button", { name, exact: true });
const screen = (page) => page.locator("#ph-copy-documents");
const said = (page, text) =>
  screen(page)
    .getByText(text)
    .first()
    // A busy machine needs time to open the earlier database.
    .waitFor({ timeout: 45000 })
    .catch(async (cause) => {
      const shown = await screen(page).allInnerTexts();
      throw Error(`Expected "${text}" on the screen: ${shown}`, { cause });
    });
const ready = (page) =>
  page.waitForFunction(() => !!globalThis.ph?.reactorClient?.read);
// Every document of the Rust worker, with its operations in a fixed order.
const contents = (page) =>
  page.evaluate(async () => {
    const { read } = ph.reactorClient;
    const documents = [];
    for (const type of [
      "powerhouse/document-drive",
      "powerhouse/reactor-drive",
      "lab/sprint",
      "lab/board",
    ])
      documents.push(...(await read.find({ type })).results);
    const result = {};
    for (const { header, state } of documents) {
      const rows = (await read.getOperations(header.id)).results;
      result[header.id] = {
        name: header.name || state.global.name,
        operations: rows
          .map((op) => ({
            id: op.id,
            hash: op.hash,
            timestampUtcMs: op.timestampUtcMs,
            signatures: op.action.context.signer.signatures,
            key: op.action.context.signer.app.key,
          }))
          .sort((a, b) => (a.id < b.id ? -1 : 1)),
      };
    }
    return result;
  });
const sorted = (rows) => rows.toSorted((a, b) => (a.id < b.id ? -1 : 1));
// The bytes of the TypeScript store as the browser keeps them.
const fingerprint = (page) =>
  page.evaluate(async (name) => {
    const open = indexedDB.open("/pglite/" + name);
    const done = (request) =>
      new Promise((resolve, reject) => {
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    const db = await done(open);
    const files = db.transaction("FILE_DATA").objectStore("FILE_DATA");
    const [keys, values] = await Promise.all([
      done(files.getAllKeys()),
      done(files.getAll()),
    ]);
    db.close();
    const result = {};
    for (const [i, key] of keys.entries()) {
      const { contents, timestamp } = values[i];
      const hash = contents
        ? await crypto.subtle.digest("SHA-256", new Uint8Array(contents))
        : new ArrayBuffer();
      result[key] = [Number(timestamp), ...new Uint8Array(hash)].join();
    }
    return result;
  }, namespace);
const rewriteVersion = (page, version) =>
  page.evaluate(
    async ([name, version]) => {
      const done = (request) =>
        new Promise((resolve, reject) => {
          request.onsuccess = () => resolve(request.result);
          request.onerror = () => reject(request.error);
        });
      const db = await done(indexedDB.open(name));
      const files = db
        .transaction("FILE_DATA", "readwrite")
        .objectStore("FILE_DATA");
      const file = await done(files.get(name + "/PG_VERSION"));
      const before = new TextDecoder().decode(new Uint8Array(file.contents));
      const contents = new TextEncoder().encode(version);
      await done(files.put({ ...file, contents }, name + "/PG_VERSION"));
      db.close();
      return before;
    },
    ["/pglite/" + namespace, version],
  );
async function until(check, label) {
  const deadline = Date.now() + 25000;
  while (!(await check())) {
    if (Date.now() > deadline) throw Error(label);
    await wait(200);
  }
}
// Takes the lock that the worker of the copy holds, as if the worker ended.
const endWorker = (page) =>
  page.evaluate(async () => {
    const { held } = await navigator.locks.query();
    const { name } = held.find(({ name }) => name.startsWith("ph-copy:"));
    await navigator.locks.request(name, { steal: true }, () => {});
  });
const rustSite = () =>
  start(
    new URL(origin).port,
    ...["--connect", archive, "--connect-sha256", site.sha256],
  );

async function moves() {
  const shared = node("drive", "create", "Team").header.id;
  const plan = node(
    "document",
    "create",
    "lab/sprint",
    "Plan",
    "--drive",
    shared,
  ).header.id;
  hub = await start(0);
  await openEarlier();
  await browse("moved");
  let old = await typescript();
  const ids = await old.evaluate(async (shared) => {
    await addRemote(shared);
    const drive = await addDrive("Research");
    await addDefaultDrive("handbook", "Handbook");
    await addReactorDrive("studio");
    await addOldFile(drive, "Old budget");
    return {
      drive,
      sprint: await addFile(drive, "lab/sprint", "Rainfall log"),
      welcome: await addFolderFile(
        "handbook",
        "Chapters",
        "lab/sprint",
        "Welcome",
      ),
      board: await addFile(drive, "lab/board", "Wall plan"),
    };
  }, shared);
  await old.evaluate((id) => addTask(id, "First sample"), ids.sprint);
  await until(
    () => old.evaluate((id) => client.read.isServed(id), plan),
    "The TypeScript worker did not receive the shared document",
  );
  offline = true;
  await old.evaluate((id) => addTask(id, "Unsent task"), plan);
  const expected = await old.evaluate(
    async ({ drive, sprint, plan }) => ({
      [drive]: await operationsOf(drive),
      [sprint]: await operationsOf(sprint),
      [plan]: await operationsOf(plan),
    }),
    { ...ids, plan },
  );
  const stored = async (url = origin) => {
    const response = await fetch(url + "/graphql/r", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: "query($id:String!){document(identifier:$id){document{state}}}",
        variables: { id: plan },
      }),
    });
    const { data, errors } = await response.json();
    assert(!errors, JSON.stringify(errors));
    return JSON.stringify(data.document).includes("Unsent task");
  };
  assert(!(await stored(hub)), "The task was sent too early");
  await old.evaluate(async () => {
    const { serviceWorker } = navigator;
    const controlled = new Promise((resolve) => {
      serviceWorker.oncontrollerchange = resolve;
    });
    await serviceWorker.register("/service-worker.js");
    await controlled;
  });
  await closeEarlier();
  await stop();
  await rustSite();

  // The TypeScript tab is still open and holds its store.
  let page = await tab();
  await page
    .getByText("An earlier version of this site is still open in another tab")
    .waitFor({ timeout: 8000 });
  await old.close();
  await button(page, "Retry").click();
  await said(page, "This browser has 11 documents");
  for (const name of ["Research", "Rainfall log", "Team", "Plan", "Welcome"])
    await screen(page).getByText(name, { exact: true }).waitFor();
  await said(page, "Wall plan (lab/board). This site has no document model");
  await said(
    page,
    "Old budget (lab/sprint). It has an earlier document format",
  );
  assert(!(await page.evaluate(() => !!globalThis.ph?.reactorClient?.read)));
  const before = await fingerprint(page);
  await button(page, "Copy documents").click();
  await said(page, "This version now has 9 documents");
  await said(page, "Wall plan (lab/board)");
  await button(page, "Continue").click();
  await page.getByRole("link", { name: "Research" }).first().click();
  await page.getByText("Rainfall log", { exact: true }).first().click();
  await page.getByText("First sample", { exact: true }).first().waitFor();
  // The configured drive is the one with the earlier documents.
  await page.goto(origin + "/d/handbook");
  await page.getByText("Chapters", { exact: true }).first().click();
  await page.getByText("Welcome", { exact: true }).first().click();
  await page.getByRole("textbox", { name: "New task" }).waitFor();
  await page.goto(origin + "/d/studio");
  await page.getByText("Brief", { exact: true }).first().waitFor();
  for (const name of ["Plans", "Ideas", "Final sketch"])
    await page.getByText(name, { exact: true }).first().click();
  await page.getByRole("textbox", { name: "New task" }).waitFor();
  console.log(
    "PASS the Rust site waited for the TypeScript tab, named the document without a model and opened the copied local drive",
  );

  const copied = await contents(page);
  for (const [id, rows] of Object.entries(expected))
    assert.deepEqual(copied[id].operations, sorted(rows));
  assert(!(ids.board in copied));
  const { key } = await page.evaluate(() =>
    ph.reactorClientModule.adminClient.info(),
  );
  assert(!expected[ids.sprint].some((row) => row.key === key));
  await until(stored, "The unsent task did not reach the Switchboard");
  console.log("PASS the copy kept IDs, timestamps, hashes and signatures");

  await page.goto(origin);
  await ready(page);
  assert.equal(await screen(page).count(), 0);
  const once = await contents(page);
  assert.deepEqual(
    Object.values(once)
      .map(({ name }) => name)
      .sort(),
    [
      ...["Brief", "Final sketch", "Handbook", "Plan", "Rainfall log"],
      ...["Research", "Studio", "Team", "Welcome"],
    ],
  );
  await page.goto(origin + "/?copy-documents");
  await said(page, "You copied them before");
  await button(page, "Copy documents").click();
  await said(page, "This version now has 9 documents");
  await button(page, "Continue").click();
  await ready(page);
  assert.equal(new URL(page.url()).search, "");
  assert.deepEqual(await contents(page), once);
  assert.deepEqual(await fingerprint(page), before);
  assert.equal(
    (
      await page.evaluate(() =>
        ph.reactorClientModule.reactorModule.syncModule.syncManager
          .list()
          .map((remote) => remote.meta.collectionId.key),
      )
    ).length,
    1,
  );
  console.log(
    "PASS a second copy added nothing, and the TypeScript store has the same bytes",
  );
  await context.close();
  await stop();
  const sent = node("document", "history", plan);
  const task = sent
    .map((row) => row.operation ?? row)
    .find((op) => JSON.stringify(op.action.input).includes("Unsent task"));
  const original = expected[plan].find((row) => row.id === task.id);
  assert.deepEqual(
    [task.action.context.signer.app.key, task.timestampUtcMs],
    [original.key, original.timestampUtcMs],
  );
  // The command prints a signature as text, and the browser as a list.
  const text = (signatures) => [signatures].flat(3).join(", ");
  assert.equal(
    text(task.action.context.signer.signatures),
    text(original.signatures),
  );
  console.log(
    "PASS the unsent edit reached the Switchboard with its original signature",
  );
}

async function interrupted() {
  offline = false;
  await openEarlier();
  await browse("interrupted");
  let page = await tab();
  await page.waitForFunction(() => typeof start === "function", null, {
    timeout: 8000,
  });
  // An earlier release of Connect wrote its store with PostgreSQL 16.
  await page.evaluate((name) => seedPostgres16(name), namespace);
  await startEarlier(page);
  await page.evaluate(async () => {
    const drive = await addDrive("Archive");
    for (let i = 0; i < 24; i++) {
      const id = await addFile(drive, "lab/sprint", "Sheet " + i);
      await addTask(id, "Task " + i);
    }
  });
  await closeEarlier();
  await rustSite();
  // The user leaves in the middle of the copy.
  await page.close();
  page = await tab();
  await said(page, "This browser has 25 documents");
  await button(page, "Copy documents").click();
  await said(page, /Copying document \d+ of 25/);
  await browse("interrupted");
  page = await tab();
  await said(page, "This browser has 25 documents");
  await button(page, "Copy documents").click();
  await said(page, "This version now has 25 documents");
  await button(page, "Continue").click();
  await ready(page);
  const all = Object.values(await contents(page));
  const names = all.map(({ name }) => name).sort();
  assert.equal(names.filter((name) => name.startsWith("Sheet ")).length, 24);
  assert.equal(new Set(names).size, names.length);
  console.log(
    "PASS a copy from PostgreSQL 16 stopped in the middle and continued without duplicates",
  );
  await stop();
}

async function declined() {
  await openEarlier();
  await browse("declined");
  const old = await typescript();
  await old.evaluate(() => addDrive("Archive"));
  await closeEarlier();
  await rustSite();
  await old.close();
  // The screen also waits when only the store is in use.
  const holder = await tab("/powerhouse.config.json");
  await holder.evaluate(
    (name) =>
      new Promise((locked) => {
        navigator.locks.request("ph-connect:pglite:" + name, () => {
          locked();
          return new Promise(() => {});
        });
      }),
    namespace,
  );
  let page = await tab();
  await said(page, "still open in another tab");
  // A store that this site cannot read must not block it for ever.
  const written = await rewriteVersion(holder, "15");
  await holder.close();
  await button(page, "Try again").click();
  await said(page, "uses PostgreSQL 15");
  await button(page, "Start empty").waitFor();
  await rewriteVersion(page, written);
  await button(page, "Try again").click();
  await button(page, "Start empty").click();
  await ready(page);
  await page.reload();
  await ready(page);
  assert.equal(await screen(page).count(), 0);
  const names = async () =>
    Object.values(await contents(page)).map(({ name }) => name);
  assert.deepEqual(await names(), ["Handbook"]);
  await page.goto(origin + "/?copy-documents");
  await button(page, "Copy documents").click();
  await said(page, "This version now has 1 document");
  // The user reads the report before the page connects to the next worker.
  await page.evaluate(() => (globalThis.stays = true));
  await endWorker(page);
  await wait(1000);
  await said(page, "This version now has 1 document");
  assert(await page.evaluate(() => globalThis.stays));
  await button(page, "Continue").click();
  await page.waitForFunction(() => !globalThis.stays);
  await ready(page);
  assert.equal(new URL(page.url()).search, "");
  assert.deepEqual((await names()).sort(), ["Archive", "Handbook"]);
  console.log("PASS started empty, then copied the documents from the address");

  // Another tab keeps this worker, which lost its lock for good. So each
  // reload finds it ended again.
  const keeper = await tab();
  await ready(keeper);
  let visits = 0;
  page.on("request", (request) => {
    if (request.isNavigationRequest() && request.frame() === page.mainFrame())
      visits++;
  });
  await page.goto(origin + "/?copy-documents");
  await said(page, "You copied them before");
  // The page can reload before the answer.
  await endWorker(page).catch(() => {});
  await page.getByText("reloads again and again").waitFor();
  assert(visits <= 6, visits + " navigations");
  console.log("PASS the copy screen stopped after a few reloads");

  // A visitor without an earlier store loads nothing of this.
  await browse("fresh");
  requested.length = 0;
  page = await tab();
  await page.getByRole("link", { name: "Handbook" }).first().waitFor();
  const extra = /typescript-copy|pglite-16|postgres\.(wasm|data)/;
  assert(!requested.some((url) => extra.test(url)));
  const files = readFileSync(archive).toString("latin1");
  assert(extra.test(files), "The site has no copy files");
  assert.equal(await screen(page).count(), 0);
  console.log("PASS a new visitor saw no question and loaded no copy files");
  await stop();
}

const folder = "__reactor_worker__/";
const hashList = "powerhouse.hashed.json";
const text = (bytes) => Buffer.from(bytes).toString();
const sha = (bytes) => createHash("sha256").update(bytes).digest("hex");
/** Another release of this site, with the lists that the build makes from its
 * files. Its worker and the WebAssembly of it are other files for each mark, and
 * a page can ask for the mark. A `fixed` release has the addresses without a
 * digest, as the build made them before. One with `drop` lacks the large files
 * of the worker. */
function release(file, { mark = file, fixed = false, page = "", drop } = {}) {
  const files = unzipSync(readFileSync(archive));
  let lasting = JSON.parse(text(files[hashList]));
  const change = (kind, end, plain, edit = (bytes) => bytes) => {
    const start = `${folder}asset-${kind}-`;
    const named = (path) => path.startsWith(start) && path.endsWith(end);
    const from = lasting.find(named).slice(folder.length);
    const bytes = edit(files[folder + from]);
    const digest = sha(bytes).slice(0, 16);
    const to = fixed ? plain : `asset-${kind}-${digest}${end}`;
    delete files[folder + from];
    files[folder + to] = bytes;
    for (const path of Object.keys(files))
      if (path === "service-worker.js" || /^__reactor_worker__.*js$/.test(path))
        files[path] = Buffer.from(text(files[path]).replaceAll(from, to));
    lasting = lasting.filter((path) => path !== folder + from);
    if (!fixed) lasting.push(folder + to);
    return digest;
  };
  change("pglite", ".wasm", "pglite.wasm");
  change("pglite", ".data", "pglite.data");
  const digests = [
    change("runtime", ".wasm", "ph_connect_worker_bg.wasm", (bytes) => {
      // A section that WebAssembly ignores.
      const section = Buffer.from("\x07release" + mark);
      return Buffer.concat([bytes, Buffer.from([0, section.length]), section]);
    }),
    change("worker", ".js", "reactor.worker.js", (bytes) =>
      Buffer.from(
        // The page here is not an earlier one, and it looks for this name.
        `/* asset-worker- */` +
          `navigator.locks.request("release-${mark}:"+self.name,{mode:"shared"},()=>new Promise(()=>{}));` +
          text(bytes),
      ),
    ),
  ];
  // A page sees another release of the worker in this digest.
  const meta = JSON.parse(text(files[folder + "worker-meta.json"]));
  meta.sourceDigest = sha(digests.join());
  files[folder + "worker-meta.json"] = Buffer.from(JSON.stringify(meta));
  files["main.js"] = Buffer.concat([files["main.js"], Buffer.from(page)]);
  files[hashList] = Buffer.from(JSON.stringify(lasting));
  if (drop)
    for (const path of lasting) if (path.startsWith(folder)) delete files[path];
  let entries = 0;
  const list = text(files["service-worker.js"]).replace(
    /\{url:"\/([^"]*)",revision:(?:null|"[0-9a-f]{64}")\}/g,
    (_, path) => {
      entries++;
      const revision = lasting.includes(path) ? null : sha(files[path]);
      return JSON.stringify({ url: "/" + path, revision });
    },
  );
  assert(entries > 100, "The service worker has another list");
  files["service-worker.js"] = Buffer.from(list);
  const path = join(temp, file + ".zip");
  writeFileSync(path, zipSync(files, { level: 1 }));
  return path;
}
const serve = async (path) => {
  origin = await start(origin ? new URL(origin).port : 0, "--connect", path);
};
/** The workers that run, each with the mark of its release. */
const workers = (page) =>
  page.evaluate(async () => {
    const { held } = await navigator.locks.query();
    const names = held.map(({ name }) => name.split("release-")[1]);
    return names.filter(Boolean);
  });
/** The marks of the workers that run. */
const running = async (page) => {
  const marks = (await workers(page)).map((name) => name.split(":")[0]);
  return [...new Set(marks)].sort().join();
};
async function replaced(label, old, next, serviceWorkers) {
  await stop();
  await serve(old);
  await browse("replaced " + label, { serviceWorkers });
  const open = await tab();
  await ready(open);
  if (serviceWorkers === "allow")
    await open.waitForFunction(
      () => !!navigator.serviceWorker.controller,
      null,
      { timeout: 90000 },
    );
  assert.equal(await running(open), "old");
  const create = (page, name) =>
    page.evaluate(async (name) => {
      const { write } = ph.reactorClient;
      const result = await write.createEmpty("lab/sprint", { name });
      await result.document();
    }, name);
  await create(open, "Before");

  // The server has no file of the old release any more.
  await stop();
  await serve(next);
  await create(open, "From the open page");
  // The open page starts a worker at the address that it knows.
  await open.evaluate(() => {
    const url = "/__reactor_worker__/reactor.worker.js";
    globalThis.again = new SharedWorker(url, { name: "again", type: "module" });
  });
  const from = serviceWorkers === "allow" ? "old" : "new";
  await until(
    async () => (await workers(open)).includes(from + ":again"),
    "The open page did not start its worker again",
  );
  const check = async (page) => {
    await ready(page);
    const names = Object.values(await contents(page)).map(({ name }) => name);
    assert(names.includes("Before") && names.includes("From the open page"));
  };
  let second = await tab();
  if (serviceWorkers === "allow") {
    // Both tabs have the files of the old release. The next one starts when no
    // tab of it is left.
    await check(open);
    await check(second);
    await context.newPage();
    await open.close();
    await until(async () => {
      await second.close();
      await wait(1000);
      second = await tab();
      await ready(second);
      return (await running(second)) === "new";
    }, "The next release did not start");
  } else {
    // The first tab of the next release ends the old worker, and the open page
    // loads again.
    for (const page of [open, second])
      await until(
        async () => (await running(page).catch(() => "")) === "new",
        "The next release did not end the old worker",
      );
    await check(open);
  }
  await check(second);
  console.log("PASS a release replaced the one " + label);
}
async function releases() {
  const fixed = release("fixed", { mark: "old", fixed: true });
  const old = release("old");
  const next = release("new");
  await replaced("with the earlier addresses", fixed, next, "allow");
  await replaced("without an offline copy", old, next, "block");

  await replaced("with an offline copy", old, next, "allow");

  // The server of this release lacks the large files, so a browser that asks
  // for one of them cannot take it.
  const page = release("page", {
    mark: "new",
    page: "\nglobalThis.nextPage=true;",
    drop: true,
  });
  await stop();
  await serve(page);
  await context.pages().at(-1).close();
  let last;
  await until(async () => {
    last = await tab();
    await ready(last);
    if (await last.evaluate(() => !!globalThis.nextPage)) return true;
    await last.close();
    await wait(1000);
  }, "The release of the page did not start");
  assert.equal(await running(last), "new");
  console.log("PASS a release of the page alone kept the files of the worker");
  await stop();
}

try {
  const cases = { moves, interrupted, declined, releases };
  const names = process.argv.slice(2);
  for (const name of names.length ? names : Object.keys(cases))
    await cases[name]();
} finally {
  await context?.close();
  earlier.close();
  earlier.closeAllConnections();
  await stop();
  rmSync(temp, { recursive: true, force: true, maxRetries: 5 });
}
