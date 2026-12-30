// A site and a drive of another server, which is a real second Switchboard. Then
// the links and imports of a large drive, and the same site in a browser that
// cannot run its worker.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { basename, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { until } from "../../../interop/mesh-peer.mjs";
import { launch, browserName } from "../../ph-connect-worker/tests/launch.mjs";
import { stopServer } from "./stop.mjs";

const temp = mkdtempSync(join(tmpdir(), "ph-remotes-"));
// The bundler finds the packages of a project above its folder.
mkdirSync("target", { recursive: true });
const project = mkdtempSync(resolve("target/connect-remotes-"));
const archive = join(temp, "site.zip");
const env = { ...process.env, RUST_LOG: "error" };
for (const key of Object.keys(env))
  if (/^PH_(SWITCHBOARD|REACTOR|RENOWN|CONNECT|DATA_DIR)/.test(key))
    delete env[key];

const servers = new Set();
const proxies = new Set();
async function serve(store, { port = 0, args = [], variables = {} } = {}) {
  const child = spawn(
    "target/debug/ph-switchboard",
    ["--host", "127.0.0.1", "--port", String(port), "--examples"].concat(
      ["--data-dir", join(temp, store)],
      args,
    ),
    { env: { ...env, ...variables }, stdio: ["ignore", "pipe", "inherit"] },
  );
  const done = once(child, "close");
  const server = {
    async stop() {
      servers.delete(server);
      await stopServer(child);
    },
  };
  servers.add(server);
  const [line] = await Promise.race([
    once(createInterface({ input: child.stdout }), "line"),
    done.then(([code]) => {
      throw Error("Switchboard exited with " + code);
    }),
  ]);
  server.url = JSON.parse(line).url;
  server.port = Number(new URL(server.url).port);
  return server;
}
const site = (connect, port) =>
  serve("site", {
    port,
    args: ["--connect", archive],
    variables: { PH_CONNECT_CONFIG_JSON: JSON.stringify({ connect }) },
  });
// Another way to a server, which keeps its first page of operations back.
async function slow(server, delay) {
  const proxy = createServer(async (req, res) => {
    const parts = [];
    for await (const part of req) parts.push(part);
    const body = Buffer.concat(parts);
    if (body.includes("pollSyncEnvelopes") && !proxy.waited) {
      proxy.waited = Date.now();
      await wait(delay);
      proxy.answered = true;
    }
    const {
      host: _,
      connection,
      "content-length": __,
      ...headers
    } = req.headers;
    let answer, data;
    try {
      answer = await fetch(server.url + req.url, {
        method: req.method,
        headers,
        ...(body.length ? { body } : {}),
      });
      data = Buffer.from(await answer.arrayBuffer());
    } catch {
      // The server restarts.
      return res.destroy();
    }
    const kept = [...answer.headers].filter(
      ([name]) =>
        !/^(content-(length|encoding)|transfer-encoding|connection)$/.test(
          name,
        ),
    );
    res.writeHead(answer.status, Object.fromEntries(kept));
    res.end(data);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  proxy.origin = "http://127.0.0.1:" + proxy.address().port;
  return proxy;
}
async function graphql(server, query) {
  const response = await fetch(server.url + "/graphql", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query }),
  });
  const { data, errors } = await response.json();
  assert(!errors, JSON.stringify(errors));
  return data;
}

let context;
async function open(url, prepare) {
  context = await launch(browserName, undefined, { loopbackOnly: true });
  const tabs = await context.newContext({
    viewport: { width: 1240, height: 825 },
  });
  await tabs.route("https://**", (route) => route.abort());
  if (prepare) await tabs.addInitScript(prepare);
  const page = await tabs.newPage();
  page.setDefaultTimeout(30000);
  if (process.env.PH_DEBUG_BROWSER)
    page.on("console", (message) => console.log("tab", message.text()));
  await page.goto(url);
  return page;
}
async function close() {
  await context?.close();
  context = undefined;
}
const home = (page) => page.getByRole("heading", { name: "Create New Drive" });
async function addDrive(page, url) {
  await home(page).click();
  await page.getByRole("tab", { name: "Add Drive" }).click();
  await page.getByPlaceholder("Drive URL").fill(url);
  await page.getByRole("button", { name: "Add drive", exact: true }).click();
  await page.getByRole("button", { name: "Add new drive" }).click();
}

// As an application adds a drive, without a look at its address first.
const addRemote = (page, name, id, origin) =>
  page.evaluate(
    ([name, id, url]) => {
      const { syncModule } = window.ph.reactorClientModule.reactorModule;
      const driveId = { driveId: id, branch: "main", key: "drive.main." + id };
      const config = { type: "gql", parameters: { url } };
      return syncModule.syncManager.add(name, driveId, config).then(
        () => "added",
        (error) => error.message,
      );
    },
    [name, id, origin + "/graphql/r"],
  );

async function drop(page, file) {
  const transfer = await page.evaluateHandle(
    ([name, data]) => {
      const all = new DataTransfer();
      const bytes = Uint8Array.from(atob(data), (c) => c.charCodeAt(0));
      all.items.add(new File([bytes], name));
      return all;
    },
    [basename(file), readFileSync(file, "base64")],
  );
  const target = page.getByText("Day 1", { exact: true }).first();
  for (const type of ["dragenter", "dragover", "drop"])
    await target.dispatchEvent(type, { dataTransfer: transfer });
}

const example = resolve("examples/field-notes");
for (const name of ["models.mjs", "app.tsx"])
  writeFileSync(
    join(project, name),
    `export * from ${JSON.stringify(join(example, name))};`,
  );
const settings = join(temp, "powerhouse.config.json");
const build = (drives, renown, rustRenown) => {
  const instance = { namespace: "remotes-test", reactorWorker: true };
  const app = { cookieBanner: false };
  const connect = { app, instance, drives, renown };
  writeFileSync(settings, JSON.stringify({ connect, rustRenown }));
  rmSync(archive, { force: true });
  const args = ["connect", "build", project, "--no-build"];
  execFileSync(
    "target/debug/ph-rs",
    [...args, "--settings", settings, "-o", archive],
    { env, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
  );
};

try {
  assert.throws(
    () => build({ allowedOrigins: ["https://hub.example/d/one"] }),
    (error) => error.stderr.includes("connect.drives.allowedOrigins:"),
  );
  build({ allowedOrigins: ["https://hub.example"] });
  let host = await site({});
  const access = { PH_SWITCHBOARD_ORIGINS: host.url };
  let hub = await serve("hub", { variables: access });
  const rename = (server, id, name) =>
    graphql(
      server,
      `mutation{renameDocument(documentIdentifier:"${id}",name:"${name}"){id}}`,
    );
  const create = async (server, name) => {
    const { createEmptyDocument } = await graphql(
      server,
      `
        mutation {
          createEmptyDocument(documentType: "powerhouse/reactor-drive") {
            id
          }
        }
      `,
    );
    await rename(server, createEmptyDocument.id, name);
    return createEmptyDocument.id;
  };
  const drive = await create(hub, "Harbor");
  const link = `${hub.url}/d/${drive}`;

  let page = await open(host.url);
  await addDrive(page, link);
  const notice = page.getByRole("alert").filter({ hasText: "RemoteDenied" });
  await notice.waitFor();
  const text = await notice.textContent();
  assert(text.includes(new URL(hub.url).origin), text);
  assert(text.includes("connect.drives.allowedOrigins"), text);
  assert.equal(await page.getByText("Harbor").count(), 0);
  await close();
  await host.stop();
  console.log("PASS a refused server is named together with the setting");

  // One deployment permits the server. The archive is the same.
  const detour = await slow(hub, 20_000);
  proxies.add(detour);
  host = await site(
    { drives: { allowedOrigins: [new URL(hub.url).origin, detour.origin] } },
    host.port,
  );
  page = await open(host.url);
  await addDrive(page, link);
  await page.getByText("Harbor").first().waitFor();
  await rename(hub, drive, "Harbor north");
  await page.getByText("Harbor north").first().waitFor();
  console.log("PASS a permitted second server sent its drive and a change");

  const far = await create(hub, "Lighthouse");
  assert.equal(await addRemote(page, "far", far, detour.origin), "added");
  await until(() => assert(detour.waited), "the request that has to wait");
  await rename(hub, drive, "Harbor west");
  await page.getByText("Harbor west").first().waitFor();
  assert(!detour.answered, "the other server had to wait too");
  // The page shows its first drive now, and knows the others too.
  await page.waitForFunction(
    () => window.ph.drives?.some(({ header }) => header.name === "Lighthouse"),
    undefined,
    { timeout: 60000 },
  );
  assert(detour.answered);
  await rename(hub, drive, "Harbor north");
  await page.getByText("Harbor north").first().waitFor();
  console.log(
    "PASS an answer after 20 seconds completes a first download, and other servers do not wait for it",
  );

  const closed = {
    AUTH_ENABLED: "true",
    DOCUMENT_PERMISSIONS_ENABLED: "true",
    DEFAULT_PROTECTION: "true",
  };
  // The hub starts to protect the drive while it is open.
  await page.getByText("Harbor north").first().click();
  await page.waitForURL("**/d/**");
  await hub.stop();
  hub = await serve("hub", {
    port: hub.port,
    variables: { ...access, ...closed },
  });
  const login = () =>
    page.getByRole("heading", { name: "Log in to access this drive" });
  await login().waitFor({ timeout: 60000 });
  await close();
  page = await open(host.url);
  await home(page).waitFor();
  // Discovery hides a protected drive, so an application adds it directly.
  const refusal = await addRemote(page, "private", drive, hub.url);
  assert.match(refusal, /^RemoteAccessError: .*Forbidden/);
  await login().waitFor();
  await close();
  console.log(
    "PASS a drive without access shows the sign-in page, for an open drive and for a new one",
  );

  // A site with accounts, whose own server protects its drives.
  await hub.stop();
  const port = host.port;
  await host.stop();
  const wallet = privateKeyToAccount(generatePrivateKey());
  const accounts = { chainId: 1, accounts: [wallet.address] };
  const directory = join(temp, "directory.json");
  writeFileSync(
    directory,
    JSON.stringify({ node: { renownDirectory: accounts } }),
  );
  build(
    {},
    { url: "${origin}", switchboardUrl: "${origin}/graphql/renown" },
    { offlineSeconds: 0 },
  );
  host = await serve("private", { port });
  const pier = await create(host, "Pier");
  const quay = await create(host, "Quay");
  await host.stop();
  host = await serve("private", {
    port,
    args: ["--connect", archive, "--config", directory],
    variables: { ...closed, ADMINS: wallet.address },
  });
  page = await open(host.url);
  await home(page).waitFor();
  for (const [name, id] of [
    ["private", pier],
    ["other", quay],
  ])
    assert.match(
      await addRemote(page, name, id, host.url),
      /^RemoteAccessError: .*Forbidden/,
    );
  // The worker stops with its only tab, and starts again.
  const remotes = () =>
    page.evaluate(() => {
      const { syncModule } = window.ph.reactorClientModule.reactorModule;
      return syncModule.syncManager
        .list()
        .map(({ meta }) => meta.name)
        .sort();
    });
  const restart = async () => {
    await page.goto("about:blank");
    await page.goto(host.url);
    await home(page).waitFor();
  };
  await restart();
  await until(
    async () => assert.deepEqual(await remotes(), ["other", "private"]),
    "both refused drives after a reload",
  );
  await page.evaluate(() => {
    const { syncModule } = window.ph.reactorClientModule.reactorModule;
    return syncModule.syncManager.remove("other");
  });
  await restart();
  await until(
    async () => assert.deepEqual(await remotes(), ["private"]),
    "the refused drive that is left",
  );
  assert.equal(await page.getByText("Pier").count(), 0);
  await page.exposeFunction("approveDelegation", (data) =>
    wallet.signTypedData(data),
  );
  await Promise.all([
    page.waitForEvent("domcontentloaded"),
    page.evaluate(
      (address) =>
        window.ph.renown.signIn({
          address,
          chainId: 1,
          signTypedData: window.approveDelegation,
        }),
      wallet.address,
    ),
  ]);
  await page.getByText("Pier").first().click();
  await page.waitForURL("**/d/pier-**");
  assert.deepEqual(await remotes(), ["private"]);
  await close();
  // The rest of the test has no accounts.
  await host.stop();
  build({ allowedOrigins: ["https://hub.example"] });
  host = await site({}, port);
  console.log(
    "PASS a refused drive stays until it is removed, and opens after the sign-in",
  );

  const large = await create(host, "Harbor log");
  await host.stop();
  const all = { url: "${origin}/d/" + large };
  host = await site({ drives: { defaultDrives: [all] } }, port);
  page = await open(host.url);
  await page.getByText("Harbor log").first().waitFor();
  const last = await page.evaluate(async (drive) => {
    const { client } = window.ph.reactorClientModule;
    const { drives } = client.write;
    const add = async (name, folder) => {
      const draft = await client.read.newDocument("lab/sprint", { name });
      await (
        await drives.addFile(drive, draft, folder)
      ).readable;
      return draft.header.id;
    };
    const folder = await drives.addFolder(drive, "Archive");
    await folder.readable;
    await add("Harbor notes", folder.nodeId);
    for (let day = 1; day < 300; day++) await add("Day " + day);
    return add("Day 300");
  }, large);
  const arrived = `{document(idOrSlug:"${last}"){document{id}}}`;
  await until(async () => {
    const response = await fetch(host.url + "/graphql", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: arrived }),
    });
    assert((await response.json()).data?.document);
  }, "the last document on the server");

  // The folder has a document with this name and type, and the root has not.
  const file = join(temp, "Harbor notes.phd");
  const other = (...args) =>
    execFileSync(
      "target/debug/ph-rs",
      ["--data-dir", join(temp, "other"), "document", ...args],
      { env, encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] },
    );
  const notes = JSON.parse(other("create", "lab/sprint", "Harbor notes"));
  other("export", notes.header.id, file);
  await page.goto(`${host.url}/d/${large}`);
  await page.getByText("Archive", { exact: true }).first().waitFor();
  await drop(page, file);
  await page.getByText("Upload successful").waitFor();
  const top = await page.evaluate(async (drive) => {
    const { client } = window.ph.reactorClientModule;
    const all = { cursor: "", limit: 1000 };
    const { results } = await client.read.drives.listNodes(drive, null, all);
    return results.map(({ name }) => name);
  }, large);
  assert.equal(top.filter((name) => name === "Harbor notes").length, 1);
  await close();
  console.log(
    "PASS an import into the root does not ask about a document of a folder",
  );

  // Someone gets a link to the last document, in a browser without the drive.
  // Connect waits for it until 15 seconds after the drive arrived, and then
  // shows the drive. Here the download takes about 7 seconds, but a busy
  // computer can need 20.
  page = await open(`${host.url}/d/${large}/${last}`);
  await page.waitForFunction(() => window.ph?.reactorClientModule?.client);
  const arrivals = await page.evaluate(
    async (ids) => {
      const seen = [];
      for (const id of ids) {
        const read = () => window.ph.reactorClientModule.client.read.get(id);
        while (!(await read().catch(() => undefined)))
          await new Promise((resolve) => setTimeout(resolve, 100));
        seen.push(performance.now());
      }
      return seen;
    },
    [large, last],
  );
  const seconds = (arrivals[1] - arrivals[0]) / 1000;
  const editor = page.locator("#document-editor-container");
  const overview = page.getByText("Create New Document").first();
  await editor.or(overview).first().waitFor();
  if (seconds < 14) {
    await editor.waitFor();
    assert(page.url().endsWith(last), page.url());
  } else await page.goto(`${host.url}/d/${large}/${last}`);
  await editor.waitFor();
  console.log(
    `PASS a new browser opens a link to the last of 300 documents, which arrived ${seconds.toFixed(1)} seconds after their drive`,
  );

  // Connect also takes its Reactor from a link or from an earlier visit.
  const kind = () => page.evaluate(() => window.ph?.reactorClientModule?.kind);
  for (const [query, stored] of [
    ["?reactorClient=in-process"],
    ["?reactorWorker=false"],
    ["", { "ph:reactorClient": "in-process", "ph:reactorWorker": "false" }],
    // The choice to work online, which this browser never made.
    ["?reactorClient=remote"],
    ["", { "ph:reactorClient": "remote" }],
  ]) {
    await page.evaluate((stored) => {
      for (const [key, value] of Object.entries(stored ?? {}))
        localStorage.setItem(key, value);
    }, stored);
    await page.goto(host.url + "/" + query);
    await page.getByText("Harbor log").first().waitFor();
    assert.equal(await kind(), "worker");
    assert(!page.url().includes("reactor"), page.url());
    assert.equal(
      await page.evaluate(
        () =>
          localStorage.getItem("ph:reactorClient") ??
          localStorage.getItem("ph:reactorWorker"),
      ),
      null,
    );
  }
  await close();
  console.log("PASS a link and an earlier choice keep the worker of the site");

  // Connect opens the port to the worker itself, and the page names itself.
  page = await open(host.url, () => {
    const { SharedWorker } = globalThis;
    globalThis.workers = [];
    globalThis.SharedWorker = class extends SharedWorker {
      constructor(...args) {
        super(...args);
        workers.push(this.port);
      }
    };
  });
  await page.getByText("Harbor log").first().waitFor();
  const reloaded = await page.context().newPage();
  const clients = () =>
    page.evaluate(
      () =>
        new Promise((resolve) => {
          const id = crypto.randomUUID();
          for (const port of workers) {
            const heard = ({ data }) => {
              if (data?.id !== id || data.k !== "res") return;
              port.removeEventListener("message", heard);
              resolve(data.value.connectedClients);
            };
            port.addEventListener("message", heard);
            port.postMessage({ k: "admin", id, method: "info" });
          }
        }),
    );
  const alone = await clients();
  for (let n = 0; n < 4; n++) {
    await reloaded.goto(host.url);
    await reloaded.getByText("Harbor log").first().waitFor();
  }
  await until(
    async () => assert.equal(await clients(), 2 * alone),
    "only the connections of the two open tabs",
  );
  // A poll without news sends no event about the server to any tab. The first
  // download sends many, and on a slow computer it takes longer and has breaks
  // of some seconds.
  await page.evaluate(() => {
    globalThis.heard = [];
    for (const port of workers)
      port.addEventListener("message", ({ data }) => {
        if (data?.k === "bus-event") heard.push(data.eventType);
      });
  });
  const during = (ms) =>
    page.evaluate(async (ms) => {
      heard.length = 0;
      await new Promise((resolve) => setTimeout(resolve, ms));
      return heard;
    }, ms);
  await until(
    async () => assert.deepEqual(await during(10_000), []),
    "ten seconds without events",
    120_000,
  );
  await reloaded.close();
  await until(
    async () => assert.equal(await clients(), alone),
    "only the connections of the tab that is left",
  );
  await close();
  console.log("PASS a tab of Connect that reloads or closes leaves the worker");

  // Only this API is missing, as in Chrome for Android before version 148.
  const old = () => delete globalThis.SharedWorker;
  page = await open(host.url, old);
  const problem = () => page.getByRole("dialog");
  await problem().getByText("This browser cannot keep documents").waitFor();
  assert.equal(await problem().getByRole("button").count(), 0);
  await close();
  const own = await create(host, "Team board");
  await graphql(
    host,
    `mutation{createEmptyDocument(documentType:"lab/sprint",parentIdOrSlug:"${own}"){id}}`,
  );
  const added = new Date().toISOString();
  await graphql(
    host,
    `mutation{mutateDocument(documentIdentifier:"${own}",actions:[{id:"folder",type:"ADD_FOLDER",scope:"document",timestampUtcMs:"${added}",input:{folderId:"empty",name:"Empty"}}]){id}}`,
  );
  await host.stop();
  const team = { name: "team", url: "${origin}/d/" + own };
  host = await site({ instance: { remoteBackends: [team] } }, host.port);
  page = await open(host.url, old);
  await page.getByRole("button", { name: "Work online" }).click();
  await page.getByText("Team board").first().waitFor();
  // The browser remembers the choice.
  await page.goto(host.url);
  await page.getByText("Team board").first().waitFor();
  assert.equal(await problem().count(), 0);
  // The page draws only the rows that it shows. The server has one document in
  // this drive, and the list of the drive gets many more here.
  const many = 2000;
  const tabs = page.context();
  await tabs.route("**/graphql", async (route) => {
    const response = await route.fetch();
    const answer = await response.json();
    const nodes = answer.data?.driveNodes?.results;
    if (nodes)
      answer.data.driveNodes.results = nodes.flatMap((node) =>
        node.id === "empty"
          ? node
          : Array.from({ length: many }, (_, n) => ({
              ...node,
              id: node.id + n,
              name: `Note ${1001 + n}`,
            })),
      );
    await route.fulfill({ response, json: answer });
  });
  // The list also looks at its place 150 ms after a scroll. The test holds these
  // reports, so that they come when another folder is open.
  await page.evaluate(() => {
    const { setTimeout: start, clearTimeout: stop } = window;
    const held = new Map();
    let holds = false;
    window.setTimeout = (run, ms, ...rest) => {
      const id = start(run, ms, ...rest);
      if (holds && ms === 150) {
        stop(id);
        held.set(id, run);
      }
      return id;
    };
    window.clearTimeout = (id) => {
      held.delete(id);
      stop(id);
    };
    window.holdReports = () => (holds = true);
    window.sendReports = () => {
      holds = false;
      const all = [...held.values()];
      held.clear();
      for (const report of all) report();
      return all.length;
    };
  });
  await page.getByText("Team board").first().click();
  await page.getByText("Note 1001").waitFor();
  const list = () =>
    page.evaluate(() => {
      const all = [...document.querySelectorAll("*")];
      const boxes = all.filter((box) => {
        const style = getComputedStyle(box);
        const scrolls = /auto|scroll/.test(style.overflowY);
        return scrolls && box.scrollHeight > box.clientHeight;
      });
      const notes = document.evaluate(
        "//*[starts-with(text(), 'Note ')]",
        document,
        null,
        XPathResult.ORDERED_NODE_SNAPSHOT_TYPE,
      );
      const places = Array.from({ length: notes.snapshotLength }, (_, n) =>
        notes.snapshotItem(n).getBoundingClientRect(),
      );
      const columns = new Set(places.map(({ left }) => Math.round(left))).size;
      return { elements: all.length, bars: boxes.length, columns };
    });
  const shown = await list();
  assert(shown.elements < 5000, `the page has ${shown.elements} elements`);
  assert.deepEqual([shown.bars, shown.columns], [1, 3]);
  const start = page.getByText("Note 1001");
  const end = page.getByText("Note 3000");
  await start.hover();
  // A browser can limit how far one turn of the wheel goes.
  const turn = (distance, target) =>
    until(async () => {
      await page.mouse.wheel(0, distance);
      const box = await target.boundingBox({ timeout: 1000 });
      const { height } = page.viewportSize();
      assert(box.y > 0 && box.y + box.height < height, "it is not visible");
    }, "the other end of the list");
  await turn(1e6, end);
  // Another width gives the list another number of columns.
  await page.setViewportSize({ width: 960, height: 825 });
  await until(async () => assert.equal((await list()).columns, 2), "2 columns");
  await turn(1e6, end);
  assert((await list()).elements < 5000);
  await turn(-1e6, start);
  const scroll = (top) =>
    page.evaluate((top) => {
      const all = [...document.querySelectorAll(".overflow-auto")];
      const box = all.find((box) => box.scrollHeight > box.clientHeight);
      box.scrollTop = top;
    }, top);
  // A new name that is not finished yet stays, also out of sight.
  await start.hover();
  await page
    .getByRole("link", { name: /Note 1001/ })
    .getByRole("button")
    .click();
  await page.getByText("Rename").click();
  const name = page.locator('input[type="text"]:focus');
  await name.fill("A new name");
  await turn(1e6, end);
  await turn(-1e6, page.getByText("Note 1004"));
  assert.equal(await name.inputValue(), "A new name");
  await page.keyboard.press("Escape");
  // So does an open menu, which is not a part of the list in the page.
  await start.hover();
  await page
    .getByRole("link", { name: /Note 1001/ })
    .getByRole("button")
    .click();
  await page.getByText("Rename").waitFor();
  await scroll(1e6);
  await end.waitFor();
  await page.waitForTimeout(500);
  assert.equal(await page.getByText("Rename").count(), 1);
  await page.keyboard.press("Escape");
  await scroll(0);
  await start.waitFor();
  // The end of a drag reaches its row. If not, a file from the computer would
  // move this document.
  const dragged = page.locator(".opacity-60", { hasText: "Note 1001" });
  await start.hover();
  await page.mouse.down();
  await page.mouse.move(600, 400, { steps: 5 });
  await dragged.waitFor();
  await scroll(1e6);
  await end.waitFor();
  await page.mouse.up();
  await dragged.waitFor({ state: "detached" });
  await scroll(0);
  // The place in one folder says nothing about the next one.
  await page.getByText("Empty", { exact: true }).last().click();
  await start.waitFor({ state: "detached" });
  await page.goBack();
  await start.waitFor();
  await page.evaluate(() => window.holdReports());
  await scroll(5000);
  await start.waitFor({ state: "detached" });
  await page.goForward();
  await page.getByText("No documents or files").last().waitFor();
  await end.waitFor({ state: "detached" });
  await page.getByText("Team board").last().click();
  await start.waitFor();
  assert(await page.evaluate(() => window.sendReports()));
  await page.waitForTimeout(500);
  await until(async () => {
    const { y } = await start.boundingBox({ timeout: 1000 });
    assert(y > 0 && y < page.viewportSize().height, "the list starts below");
  }, "the start of the list");
  console.log(
    `PASS a drive with ${many} documents has ${shown.elements} elements, one scroll bar, and its last document at the end`,
  );
  await tabs.unrouteAll({ behavior: "ignoreErrors" });
  await close();
  // An older browser cannot run the rest of the site either.
  page = await open(host.url, () => delete Promise.withResolvers);
  await problem().getByText("This browser cannot keep documents").waitFor();
  assert.equal(await problem().getByRole("button").count(), 0);
  console.log(
    "PASS a browser without shared workers explains itself, and works online when the site has a server for it",
  );
} finally {
  await close();
  for (const server of [...servers]) await server.stop();
  for (const proxy of proxies) {
    proxy.close();
    proxy.closeAllConnections();
  }
  rmSync(temp, { recursive: true, force: true });
  rmSync(project, { recursive: true, force: true });
}
