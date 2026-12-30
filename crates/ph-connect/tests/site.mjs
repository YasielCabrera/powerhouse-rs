// A complete deployment with no JS proxy. Stop the serving process, reload
// from Connect's Workbox cache, then verify an edit against the durable peer.
// With --worker, the server is a Worker, whose platform serves the files.
import assert from "node:assert/strict";
import {
  featureFlagFingerprint,
  resolveFeatureFlags,
} from "@powerhousedao/reactor";
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { once } from "node:events";
import { createServer, request as ask } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { launch, browserName } from "../../ph-connect-worker/tests/launch.mjs";
import { stopServer } from "./stop.mjs";
import { author } from "./local.mjs";
import { compose } from "./compose.mjs";
import { attachments } from "./files.mjs";
import { OPEN, Worker } from "../../../interop/target.mjs";
import { graphql } from "../../../interop/worker-peer.mjs";
import { randomBytes } from "node:crypto";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";

const temp = mkdtempSync(join(tmpdir(), "ph-site-"));
const store = join(temp, "store"),
  archive = join(temp, "connect.zip"),
  settings = join(temp, "settings.json");
const debug = !!process.env.PH_DEBUG_BROWSER;
const env = { ...process.env };
for (const key of Object.keys(env)) {
  if (
    /^PH_(SWITCHBOARD|REACTOR|RENOWN|CONNECT|ATTACHMENT|USER_DATA|DATA_DIR|OTEL)/.test(
      key,
    )
  )
    delete env[key];
}
const cli = (root, ...args) =>
  JSON.parse(
    execFileSync("target/debug/ph-rs", [...profile(root, args), ...args], {
      env: shellEnv(args),
      stdio: ["pipe", "pipe", "pipe"],
      input: args.includes("--password-stdin")
        ? randomBytes(25).toString("hex") + "\n"
        : undefined,
      encoding: "utf8",
      timeout: 180000,
    }),
  );
function shellEnv(args) {
  if (!process.argv.includes("--shell") || !args.includes("build")) return env;
  const shell = process.argv[process.argv.indexOf("--shell") + 1];
  const { PH_TS_SOURCE: _, ...isolated } = env;
  const info = JSON.parse(
    execFileSync(
      "target/debug/ph-rs",
      ["connect", "inspect", "--shell", shell],
      {
        env: isolated,
        encoding: "utf8",
      },
    ),
  );
  return {
    ...isolated,
    PH_CONNECT_SHELL: shell,
    PH_CONNECT_SHELL_SHA256: info.inventory.sha256,
  };
}
// These commands do not open a data directory.
const profile = (root, args) =>
  ["connect", "host", "package"].some((command) => args.includes(command))
    ? []
    : ["--data-dir", root];
const ph = (...args) => cli(store, ...args);
let server, context, page, origin, inventory, authority;
const hosted = process.argv.includes("--worker")
  ? new Worker(OPEN, {
      // The client downloads with signed links.
      PH_ATTACHMENT_URL_SIGNING_SECRET: randomBytes(32).toString("hex"),
    })
  : null;
/** Starts the Worker on its store, with the settings of a native server. */
async function deploy() {
  const { node } = JSON.parse(readFileSync(authority));
  hosted.settings.node = { ...OPEN.node, ...node };
  if (inventory)
    hosted.settings.server.connect = {
      bundle: archive,
      sha256: inventory.sha256,
      settings: JSON.parse(env.PH_CONNECT_CONFIG_JSON),
    };
  await hosted.start();
  if (!origin) await hosted.publish();
  origin = hosted.url;
  server = hosted;
}
async function start(path = authority) {
  if (hosted) return deploy();
  const args = [
    "--host",
    "127.0.0.1",
    "--port",
    origin ? new URL(origin).port : "0",
    "--data-dir",
    store,
    "--examples",
  ];
  if (path) args.push("--config", path);
  if (inventory)
    args.push("--connect", archive, "--connect-sha256", inventory.sha256);
  server = spawn("target/debug/ph-switchboard", args, {
    env: { ...env, RUST_LOG: "error" },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const done = once(server, "close");
  const lines = createInterface({ input: server.stdout });
  const [line] = await Promise.race([
    once(lines, "line", { signal: AbortSignal.timeout(30000) }),
    done.then(() => {
      throw Error("Switchboard exited at startup");
    }),
  ]);
  const ready = JSON.parse(line);
  origin ??= ready.url;
  assert.equal(ready.url, origin);
  if (inventory) assert.deepEqual(ready.status.connect, inventory);
}
async function stop() {
  if (!server) return;
  try {
    if (hosted) await hosted.stop();
    else await stopServer(server);
  } finally {
    server = null;
  }
}
// What the security policy of the site stopped. No journey needs any of it.
const refused = [];
async function open(profile = "profile") {
  context = await launch(browserName, join(temp, profile), {
    loopbackOnly: true,
  });
  // Tests never need external account metadata or analytics.
  await context.route("https://**", (route) => route.abort());
  context.on("console", (message) => {
    if (/content.security.policy/i.test(message.text()))
      refused.push(message.text());
  });
  page = await context.newPage();
  page.setDefaultTimeout(22000);
  page.on("pageerror", (e) =>
    console.warn("exception", e.message.slice(0, 500)),
  );
  if (debug) {
    context.on("requestfailed", (r) =>
      console.log("Failed", r.url().slice(0, 132), r.failure()),
    );
    context.on("response", (r) => {
      if (
        r.url().includes("__reactor_worker__") ||
        r.url().includes("bootstrap.") ||
        r.request().isNavigationRequest()
      )
        console.log(
          "GET",
          r.status(),
          r.url().slice(0, 130),
          r.fromServiceWorker(),
        );
    });
    page.on("console", (m) => console.warn(m.type(), m.text().slice(0, 350)));
    page.on("response", (r) => {
      if (r.status() >= 400) console.warn("HTTP", r.status(), r.url());
    });
  }
  return page;
}
/** Counts what reaches the server when somebody opens the site for the first
 * time, and one file of the offline copy does not arrive at once. The routes of
 * `open` turn off the cache of the browser, so this visit has a browser of its
 * own. */
async function firstVisit() {
  // One of the last files. Only the service worker loads it.
  const late = "/pwa-512x512-maskable.png";
  const asked = Promise.withResolvers();
  const reloaded = Promise.withResolvers();
  // What the browser loads after that file did not arrive.
  let again;
  const counts = new Map();
  let bytes = 0;
  const front = createServer(async (request, response) => {
    const target = new URL(request.url, origin);
    const { pathname } = target;
    counts.set(pathname, (counts.get(pathname) ?? 0) + 1);
    again?.add(pathname);
    if (pathname === late && counts.get(late) === 1) {
      asked.resolve();
      await reloaded.promise;
      again = new Set();
      // Every browser then gives up the installation and forgets the worker.
      return response.writeHead(503).end();
    }
    const { method, headers } = request;
    const forward = ask(target, { method, headers }, (answer) => {
      response.writeHead(answer.statusCode, answer.headers);
      answer.on("data", (part) => (bytes += part.length));
      answer.pipe(response);
    });
    forward.on("error", () => response.destroy());
    request.pipe(forward);
  });
  front.listen(0, "127.0.0.1");
  await once(front, "listening");
  const visitor = await launch(browserName, join(temp, "visitor"), {
    loopbackOnly: true,
  });
  try {
    const page = await visitor.newPage();
    await page.addInitScript(() => {
      const { serviceWorker } = navigator;
      const look = serviceWorker.getRegistration.bind(serviceWorker);
      serviceWorker.getRegistration = async () => {
        const found = await look();
        window.looked = !!found?.installing;
        return found;
      };
    });
    await page.goto("http://127.0.0.1:" + front.address().port);
    await Promise.race([
      asked.promise,
      wait(60000, undefined, { ref: false }).then(() => {
        throw Error("The service worker did not ask for " + late);
      }),
    ]);
    // The next page finds the installation of this one, and then loses it.
    await page.reload();
    await page.waitForFunction(() => window.looked, undefined, {
      timeout: 60000,
    });
    reloaded.resolve();
    // The service worker then has all files.
    await page.waitForFunction(
      () => !!navigator.serviceWorker.controller,
      undefined,
      { timeout: 90000 },
    );
    const list = await fetch(origin + "/powerhouse.hashed.json");
    const lasting = new Set((await list.json()).map((name) => "/" + name));
    const hashed = [...counts].filter(([path]) => lasting.has(path));
    const worker = hashed.filter(([path]) =>
      path.startsWith("/__reactor_worker__/"),
    );
    // The program, its WebAssembly, and the program and data of the database.
    assert.equal(worker.length, 4, "the large files of the worker");
    assert(hashed.length > 4, "the page has no file with a hash");
    const repeated = hashed.filter(([, count]) => count > 1);
    assert.deepEqual(repeated, [], "the browser asked again for these files");
    // The second attempt loads the file that did not arrive, and none that the
    // first one stored.
    assert(again.has(late));
    assert(!again.has("/main.js"), "the browser loaded a stored file again");
    const all = [...counts.values()].reduce((sum, count) => sum + count, 0);
    console.log(
      `PASS a first visit makes ${all} requests with ${(bytes / 1e6).toFixed(1)} MB, and one for each of the ${hashed.length} files with a hash, although the offline copy needed two attempts`,
    );
  } finally {
    await visitor.close();
    front.close();
    front.closeAllConnections();
  }
}
async function until(check, label) {
  for (let i = 0; i < 160; i++) {
    if (await check()) return;
    await wait(225);
  }
  throw Error(label);
}
const commands = {
  create: (type, name, drive) =>
    drive
      ? ph("document", "create", type, name, "--drive", drive).header.id
      : ph("drive", "create", name).header.id,
  apply: (id, type, input) =>
    ph("document", "apply", id, type, JSON.stringify(input)),
};
async function syncJourney() {
  const wallet = privateKeyToAccount(generatePrivateKey());
  authority = join(temp, "directory.json");
  writeFileSync(
    authority,
    JSON.stringify({
      node: { renownDirectory: { chainId: 1, accounts: [wallet.address] } },
    }),
  );
  // The command writes into the store of a native server while it does not run.
  if (hosted) await start();
  const { create, apply: edit } = hosted ? graphql(hosted) : commands;
  const drive = await create("powerhouse/reactor-drive", "Trip planning");
  const files = await create("lab/files", "Sample files", drive);
  const id = await create("lab/sprint", "Field notes", drive);
  const apply = (type, input) => edit(id, type, input);
  await apply("SET_GOAL", { goal: "Make the most of an afternoon in Kyoto." });
  for (const [i, title] of [
    "Pick up rail passes",
    "Walk the Philosopher’s Path",
    "Book a table for dinner",
    "Meet at Kyoto Station",
  ].entries()) {
    await apply("ADD_TASK", { id: "item-" + i, title });
  }
  await apply("COMPLETE_TASK", { id: "item-0" });
  if (!hosted) await start();
  await stop();
  const config = JSON.parse(
    readFileSync("examples/field-notes/powerhouse.config.json"),
  );
  const link = origin + "/d/" + drive;
  // The archive has the addresses of another deployment. This server replaces
  // them, and the page and the worker use the new ones.
  config.connect.drives.defaultDrives = [];
  config.connect.renown = {
    url: "https://build.invalid",
    switchboardUrl: "https://build.invalid/graphql",
  };
  env.PH_CONNECT_CONFIG_JSON = JSON.stringify({
    connect: {
      drives: { defaultDrives: [{ url: "${origin}/d/" + drive }] },
      renown: { url: "${origin}", switchboardUrl: "${origin}/graphql/renown" },
    },
  });
  config.rustRenown = { offlineSeconds: 3600 };
  config.switchboard = { dataDir: "server-private" };
  writeFileSync(settings, JSON.stringify(config));
  inventory = ph(
    "connect",
    "build",
    "examples/field-notes",
    "-o",
    archive,
    "--no-build",
    "--settings",
    settings,
  );
  console.log("Bundle", inventory);
  assert.deepEqual(
    ph("connect", "inspect", archive, "--sha256", inventory.sha256),
    inventory,
  );
  await start();
  assert.equal((await (await fetch(link)).json()).id, drive);
  assert.match(
    (await fetch(link, { headers: { accept: "text/html" } })).headers.get(
      "content-type",
    ),
    /text\/html/,
  );
  assert.equal((await fetch(origin + "/ready")).status, 200);
  assert.match(
    await (await fetch(origin + "/LICENSE.txt")).text(),
    /GNU AFFERO GENERAL PUBLIC LICENSE/,
  );
  const licenses = await (
    await fetch(origin + "/THIRD-PARTY-LICENSES.txt")
  ).text();
  for (const name of [
    "@powerhousedao/reactor-browser",
    "react",
    "ph-connect-worker",
    "ph-model",
  ])
    assert(licenses.includes("\n" + name + " "), "Missing license of " + name);
  assert(!licenses.includes("NO LICENSE INFORMATION"));
  const visible = await (
    await fetch(origin + "/powerhouse.config.json")
  ).json();
  assert.equal(visible.switchboard, undefined);
  const flags = visible.connect.reactor.featureFlags;
  assert.deepEqual(
    flags,
    resolveFeatureFlags({
      documentDecisions: true,
      authEnforcement: true,
      authGroups: true,
      authConditions: true,
    }),
  );
  const inventoryDocument = await (
    await fetch(origin + "/powerhouse.models.json")
  ).json();
  assert.equal(
    inventoryDocument.replayFingerprint,
    featureFlagFingerprint(flags),
  );
  assert.equal(
    visible.connect.drives.defaultDrives[0].url,
    "${origin}/d/" + drive,
  );
  assert.match(await (await fetch(origin + "/explorer")).text(), /GraphiQL/);
  const state = async (key = id) => {
    const query = "query($id:String!){document(idOrSlug:$id){document{state}}}";
    const response = await fetch(origin + "/graphql/r", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables: { id: key } }),
    });
    const { data, errors } = await response.json();
    assert(!errors, JSON.stringify(errors));
    return data.document.document.state.global;
  };
  assert.equal((await state()).tasks.length, 4);
  console.log(
    "PASS public application, drive JSON, GraphiQL and the Reactor share one Rust listener",
  );
  await firstVisit();
  await open();
  const checkFiles = () =>
    attachments({
      page,
      origin,
      drive,
      id: files,
      other: id,
      until,
      wallet,
      reopen: process.argv.includes("--files")
        ? null
        : async (route) => {
            await context.close();
            context = null;
            await stop();
            const offline = await open();
            await offline.goto(route, { waitUntil: "domcontentloaded" });
            return { offline, start };
          },
      read: state,
    });
  if (process.argv.includes("--files")) return checkFiles();
  const find = (title) => page.getByText(title, { exact: true }).first();
  await page.goto(origin);
  await find("Trip planning").click();
  await find("Field notes").click();
  await find("Pick up rail passes").waitFor();
  await page.screenshot({ path: "target/site-" + browserName + ".png" });
  const route = page.url();
  await page.waitForFunction(
    () => !!navigator.serviceWorker.controller,
    undefined,
    { timeout: 90000 },
  );
  // Visit the document by URL online so the shell is cached for that route.
  await page.reload();
  await find("Book a table for dinner").waitFor();
  const cached = await page.evaluate(async () =>
    Promise.all(
      (await caches.keys()).map(async (key) => ({
        key,
        urls: (await (await caches.open(key)).keys()).map(
          (req) => new URL(req.url).pathname,
        ),
      })),
    ),
  );
  console.log(
    "Service worker",
    cached.map((c) => [c.key, c.urls.length]),
  );
  const urls = cached.flatMap((c) => c.urls);
  if (debug)
    console.log(
      "Stored bootstrap",
      await page.evaluate(async () => {
        const cache = await caches.open(
          (await caches.keys()).find((k) => k.startsWith("workbox-precache")),
        );
        const key = (await cache.keys()).find((x) =>
          x.url.includes("/bootstrap.js"),
        );
        return {
          request: [...key.headers],
          response: [...(await cache.match(key, { ignoreVary: true })).headers],
          matches: !!(await cache.match(key.url)),
        };
      }),
    );
  for (const kind of ["reactor.worker.js", "asset-worker-", "asset-runtime-"])
    assert.ok(
      urls.some((url) => url.startsWith("/__reactor_worker__/" + kind)),
    );
  assert(
    !urls.some((u) =>
      /^\/(graphql|attachments|admin|operations|metrics|api)(\/|$)/.test(u),
    ),
  );
  await stop();
  await page.reload({ waitUntil: "domcontentloaded" });
  await find("Pick up rail passes").waitFor();
  await page.getByLabel("New task").fill("Return the rental bikes");
  await page.getByRole("button", { name: "Add task", exact: true }).click();
  await find("Return the rental bikes").waitFor();
  await context.close();
  context = null;
  console.log(
    "PASS stopped server, reloaded the app from its service worker, edited a file and quit",
  );
  const news = { goal: "The group leaves at 5 pm" };
  if (!hosted) await apply("SET_GOAL", news);
  await open();
  await page.goto(route, { waitUntil: "domcontentloaded" });
  await find("Return the rental bikes").waitFor();
  assert.equal(await find("The group leaves at 5 pm").count(), 0);
  await start();
  if (hosted) await apply("SET_GOAL", news);
  await find("The group leaves at 5 pm").waitFor();
  await until(
    async () => (await state()).tasks.length === 5,
    "Switchboard did not receive pending edit",
  );
  await page
    .getByRole("button", {
      name: "Complete Return the rental bikes",
      exact: true,
    })
    .click();
  await until(
    async () =>
      (await state()).tasks.find((t) => t.title === "Return the rental bikes")
        ?.done,
    "completed task not delivered",
  );
  assert.equal(
    (await state()).tasks.filter((t) => t.title === "Return the rental bikes")
      .length,
    1,
  );
  console.log(
    "PASS cold offline launch, signed edit restored exactly once, native change received and completion returned",
    browserName,
  );
  await checkFiles();
}
async function hostJourney(mode) {
  const fixture = join(
    process.env.PH_TS_SOURCE,
    "apps/reactor-monitor/src/lib/__fixtures__/host-export",
    mode + ".json",
  );
  const config = ph("host", "inspect", fixture, "--project-root", temp).connect;
  config.connect.renown = {
    url: "${origin}",
    switchboardUrl: "${origin}/graphql",
  };
  config.connect.app.cookieBanner = false;
  for (const name of [
    "AUTH_ENFORCEMENT",
    "AUTH_GROUPS",
    "AUTH_CONDITIONS",
    "DOCUMENT_DECISIONS",
  ])
    env["REACTOR_" + name] = "false";
  writeFileSync(settings, JSON.stringify(config));
  inventory = ph(
    "connect",
    "build",
    "examples/field-notes",
    "--no-build",
    "--settings",
    settings,
    "-o",
    archive,
  );
  const serverConfig = join(temp, "server.json");
  const native = ph(
    "host",
    "inspect",
    join(
      process.env.PH_TS_SOURCE,
      "apps/reactor-monitor/src/lib/__fixtures__/host-export/switchboard.json",
    ),
    "--project-root",
    temp,
  );
  writeFileSync(
    serverConfig,
    JSON.stringify({ node: { ...native.switchboard.node, examples: true } }),
  );
  await start(serverConfig);
  const visible = await (
    await fetch(origin + "/powerhouse.config.json")
  ).json();
  const index = await (await fetch(origin + "/powerhouse.models.json")).json();
  assert.equal(index.replayFingerprint, "");
  assert(!("rustLocalDrives" in visible));
  let requests = 0;
  await open();
  context.on("request", (req) => {
    if (req.url().includes("__reactor_worker__/")) requests++;
  });
  await page.goto(origin);
  const drive = () =>
    page.getByRole("link", { name: "my-project Drive Explorer App" });
  const enter = async () => {
    await drive().click();
    await page.getByRole("button", { name: "Add new", exact: true }).waitFor();
  };
  await enter();
  if (mode === "cli") {
    await page
      .getByRole("button", { name: "Create New Document", exact: true })
      .click();
    await page
      .getByRole("textbox", { name: "Document name" })
      .fill("Cloud sprint");
    await page
      .getByText("Select document type…", { exact: true })
      .first()
      .click();
    await page.getByText("Sprint", { exact: true }).first().click();
    await page.getByRole("button", { name: "Create", exact: true }).click();
    await page.getByLabel("New task").fill("Start a local server");
    await page.getByRole("button", { name: "Add task", exact: true }).click();
    await page
      .getByText("Start a local server", { exact: true })
      .first()
      .waitFor();
    const response = await fetch(origin + "/graphql/r", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query:
          '{findDocuments(search:{type:"lab/sprint"}){items{id name state}}}',
      }),
    });
    const saved = await response.json();
    assert(!saved.errors, JSON.stringify(saved.errors));
    const [doc] = saved.data.findDocuments.items;
    assert.equal(doc.name, "Cloud sprint");
    assert.equal(doc.state.global.tasks[0].title, "Start a local server");
    assert.equal(requests, 0);
    await context.close();
    await open("second");
    await page.goto(origin);
    await drive().click();
    await page.getByText("Cloud sprint", { exact: true }).first().click();
    await page
      .getByText("Start a local server", { exact: true })
      .first()
      .waitFor();
    console.log(
      "PASS storeless Connect with no worker created a signed child and relationship, verified on Switchboard and in a second profile",
    );
  } else if (mode === "connect") {
    assert(requests > 0);
    const inspect = () =>
      page.evaluate(
        async () =>
          (await window.ph.reactorClient.read.get("powerhouse")).header,
      );
    const first = await inspect();
    assert.equal(first.slug, "powerhouse");
    assert.notEqual(first.id, first.slug);
    assert.equal(first.protocolVersions.signature, 2);
    await context.close();
    await open();
    await page.goto(origin);
    await enter();
    assert.equal((await inspect()).id, first.id);
    await page.evaluate(async (id) => {
      const handle = await window.ph.reactorClient.write.deleteDocument(
        id,
        "cascade",
      );
      await handle.readable;
    }, first.id);
    await context.close();
    await open();
    await page.goto(origin);
    await page.getByRole("heading", { name: "Create New Drive" }).waitFor();
    assert.equal(await drive().count(), 0);
    console.log(
      "PASS one signed local default per profile, survived restart and remained deleted after the next restart",
    );
  } else {
    assert(requests > 0);
    const declared = await (await fetch(origin + "/d/powerhouse")).json();
    const doc = await page.evaluate(
      async () => (await window.ph.reactorClient.read.get("powerhouse")).header,
    );
    assert.equal(declared.id, doc.id);
    console.log(
      "PASS compound desktop host resolved its Switchboard drives and the browser worker received the same signed drive",
    );
  }
}
try {
  if (process.argv.includes("--host")) {
    await hostJourney(process.argv[process.argv.indexOf("--host") + 1]);
  } else if (
    process.argv.includes("--local") ||
    process.argv.includes("--composed")
  ) {
    const combined = process.argv.includes("--composed")
      ? compose(ph, archive, process.argv.includes("--discover"))
      : undefined;
    inventory =
      combined?.inventory ??
      ph(
        "connect",
        "build",
        "examples/field-notes",
        "-o",
        archive,
        "--no-build",
      );
    await start();
    const index = await (
      await fetch(origin + "/powerhouse.models.json")
    ).json();
    assert(index.models.some((m) => m.id === "lab/files"));
    if (combined) {
      assert(
        index.packages.some(
          (p) =>
            p.name === combined.receipt.name &&
            p.sha256 === combined.receipt.digest,
        ),
      );
      assert.deepEqual(
        index.models.find((m) => m.id === "lab/sprint"),
        combined.receipt.models[0],
      );
    }
    await author({
      open,
      origin,
      temp,
      stop,
      checkTools: process.argv.includes("--discover"),
      checkProcessor: !!combined,
      importFile: (path) =>
        cli(join(temp, "import"), "document", "import", path),
    });
  } else {
    await syncJourney();
  }
  assert.deepEqual(refused, []);
} catch (error) {
  if (page && !page.isClosed()) {
    // Diagnose a disconnected channel only after the acceptance check
    // failed. Never retry a failed assertion or display the session token.
    const fault = page
      .waitForEvent("console", {
        timeout: 3500,
        predicate: (message) => message.text().includes("triggerPull failed"),
      })
      .then(async (message) => {
        const arg = message.args().at(-1);
        const detail = await arg.evaluate((value) =>
          String(value?.message ?? value),
        );
        console.error(
          "Manual poll after failure",
          detail
            .replace(/Bearer\s+\S+/gi, "[redacted]")
            .replace(/[A-Za-z0-9_.-]{35,}/g, "[id]")
            .slice(0, 200),
        );
      })
      .catch(() => {});
    console.error(
      "Worker channels",
      await page
        .evaluate(() => {
          const manager =
            window.ph?.reactorClientModule?.reactorModule?.syncModule
              ?.syncManager;
          return (
            manager?.list()?.map(({ channel, meta }) => {
              const {
                state,
                receivingPages,
                failureCount,
                lastSuccessUtcMs,
                requiresAuth,
              } = channel.getConnectionState();
              if (failureCount) manager.triggerPull(meta.name);
              return {
                state,
                receivingPages,
                failureCount,
                lastSuccessUtcMs,
                requiresAuth,
              };
            }) ?? []
          );
        })
        .catch(() => "unavailable"),
    );
    console.error(
      "Guest cursor positions",
      await page
        .evaluate(async () => {
          const sync =
            window.ph?.reactorClientModule?.reactorModule?.syncModule
              ?.syncManager;
          const channels = await sync?.inspectRemotes?.();
          return channels?.map(
            ({ inboxCursor, outboxCursor, mailboxDepths }) => ({
              inboxCursor,
              outboxCursor,
              mailboxDepths,
            }),
          );
        })
        .catch(() => "unavailable"),
    );
    await fault;
    console.error(
      "On",
      page.url(),
      (
        await page
          .locator("body")
          .innerText({ timeout: 2500 })
          .catch(() => "?")
      ).slice(0, 570),
    );
    await page
      .screenshot({ path: "target/site-failure-" + browserName + ".png" })
      .catch(() => {});
  }
  throw error;
} finally {
  await context?.close();
  await stop();
  await hosted?.close();
  rmSync(temp, { recursive: true, force: true });
}
