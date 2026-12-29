// What a visitor of a packaged site sees when the worker cannot go on: another
// owner of the profile, a slow connection or page, a new release, and an account that
// the site does not verify. Then Settings and the inspector on a site without
// an admin setting.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { once } from "node:events";
import { createServer, request as forward } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { Sprint } from "../../../interop/sprint.ts";
import { browserName, launch } from "../../ph-connect-worker/tests/launch.mjs";
import { stopServer } from "./stop.mjs";

const temp = mkdtempSync(join(tmpdir(), "ph-recovery-"));
const env = Object.fromEntries(
  Object.entries(process.env).filter(
    ([key]) =>
      !/^PH_(SWITCHBOARD|REACTOR|RENOWN|CONNECT_(?!SHELL)|ATTACHMENT|USER_DATA|DATA_DIR|OTEL)/.test(
        key,
      ),
  ),
);
const wallet = privateKeyToAccount(generatePrivateKey());
const authority = join(temp, "directory.json");
writeFileSync(
  authority,
  JSON.stringify({
    node: { renownDirectory: { chainId: 1, accounts: [wallet.address] } },
  }),
);

// The site does not set `rustRenown`, so its worker cannot verify an account.
function release(name, defaultDrives) {
  const config = JSON.parse(
    readFileSync("examples/field-notes/powerhouse.config.json"),
  );
  config.connect.drives.defaultDrives = defaultDrives;
  config.connect.renown = {
    url: "${origin}",
    switchboardUrl: "${origin}/graphql/renown",
  };
  const settings = join(temp, name + ".json");
  const archive = join(temp, name + ".zip");
  writeFileSync(settings, JSON.stringify(config));
  const { sha256 } = JSON.parse(
    execFileSync(
      "target/debug/ph-rs",
      [
        ...["connect", "build", "examples/field-notes", "--no-build"],
        ...["--settings", settings, "-o", archive],
      ],
      { env, encoding: "utf8", timeout: 180000 },
    ),
  );
  return ["--connect", archive, "--connect-sha256", sha256];
}
const first = release("first", []);
const second = release("second", [
  { local: true, id: "handbook", name: "Handbook" },
]);

let server, origin, context;
async function start(site) {
  server = spawn(
    "target/debug/ph-switchboard",
    [
      ...["--host", "127.0.0.1", "--data-dir", join(temp, "store")],
      ...["--port", origin ? new URL(origin).port : "0"],
      ...["--examples", "--config", authority, ...site],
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
  origin = JSON.parse(line).url;
}
async function stop() {
  if (!server) return;
  await stopServer(server);
  server = undefined;
}
async function browse(profile, serviceWorkers = "allow") {
  await context?.close();
  context = await launch(browserName, join(temp, profile), {
    loopbackOnly: true,
    serviceWorkers,
  });
  // Lets a test ask the worker of the page directly.
  await context.addInitScript(() => {
    const Original = globalThis.SharedWorker;
    globalThis.SharedWorker = class extends Original {
      constructor(...args) {
        super(...args);
        globalThis.testPort = this.port;
      }
    };
    globalThis.ask = (message) =>
      new Promise((resolve, reject) => {
        const id = "test-" + crypto.randomUUID();
        // The worker drops a request that arrives before the hello.
        setTimeout(() => reject(Error("No reply from the worker")), 5000);
        testPort.addEventListener("message", ({ data }) => {
          if (data?.id !== id) return;
          if (data.k === "res") resolve(data.value);
          else if (data.k === "err") reject(Error(data.error.message));
        });
        testPort.postMessage({ ...message, id });
      });
  });
}
async function tab() {
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.faults = [];
  page.visits = 0;
  page.on("pageerror", (error) => page.faults.push(error.message));
  // The router also changes the address without a load. Count only the loads.
  page.on("request", (request) => {
    if (request.isNavigationRequest() && request.frame() === page.mainFrame())
      page.visits++;
  });
  if (process.env.PH_DEBUG_BROWSER)
    page.on("console", (m) => console.log(m.type(), m.text().slice(0, 300)));
  return page;
}
const home = (page) =>
  page.getByRole("heading", { name: "Create New Drive" }).waitFor();
const button = (page, name) => page.getByRole("button", { name, exact: true });
const ready = (page) =>
  page.waitForFunction(() => !!globalThis.ph?.reactorClient?.read);
const ask = (page, message) =>
  page.evaluate((message) => globalThis.ask(message), { args: [], ...message });
const owner = async (page) =>
  (await ask(page, { k: "admin", method: "info" })).ownerId;
const goal = (page, id) =>
  page.evaluate(
    async (id) => (await ph.reactorClient.read.get(id)).state.global.goal,
    id,
  );
async function until(check, label) {
  const deadline = Date.now() + 25000;
  for (;;) {
    let cause;
    // The page can reload during a check.
    if (await check().catch((error) => void (cause = error))) return;
    if (Date.now() > deadline) throw Error(label, { cause });
    await wait(200);
  }
}

async function heldProfile() {
  await browse("held");
  const holder = await context.newPage();
  await holder.goto(origin + "/powerhouse.config.json");
  await holder.evaluate(
    () =>
      new Promise((locked) => {
        navigator.locks.request("ph-rust-v1-field-notes", () => {
          locked();
          return new Promise((resolve) => (globalThis.release = resolve));
        });
      }),
  );
  const page = await tab();
  const started = Date.now();
  await page.goto(origin);
  await page.getByText("Waiting for another Connect tab").waitFor();
  await wait(20000 - (Date.now() - started));
  assert.ok(page.visits <= 2, page.visits + " navigations in 20 s");
  assert.ok(
    await page.getByText("Waiting for another Connect tab").isVisible(),
  );
  await holder.evaluate(() => release());
  await home(page);
  assert.ok(page.visits <= 2);
  console.log(
    "PASS a held profile shows the waiting banner without reloads and opens after the release",
  );
}

async function slowConnection() {
  // Each file of the workers needs longer than a worker has to answer.
  let delay = 11000;
  const proxy = createServer((request, response) => {
    const to = new URL(request.url, origin);
    const { method, headers } = request;
    const passed = forward(to, { method, headers }, async (answer) => {
      if (
        /worker\.js$|\/asset-(worker|runtime)-/.test(to.pathname) &&
        answer.statusCode === 200
      ) {
        if (delay === Infinity) return;
        await wait(delay);
      }
      response.writeHead(answer.statusCode, answer.headers);
      answer.pipe(response);
    });
    passed.on("error", () => response.destroy());
    // The server cannot stop while an answer waits here for its reader.
    response.on("close", () => passed.destroy());
    request.pipe(passed);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  const address = `http://127.0.0.1:${proxy.address().port}/`;
  const failed = (page) => page.getByText("The local workspace did not start.");
  await browse("slow");
  const page = await tab();
  await page.goto(address);
  await page
    .getByRole("heading", { name: "Create New Drive" })
    .or(failed(page))
    .waitFor({ timeout: 60000 });
  await home(page);
  console.log("PASS a site opened over a connection that is slow");
  delay = Infinity;
  await browse("stalled");
  const stalled = await tab();
  await stalled.goto(address);
  await failed(stalled).waitFor({ timeout: 60000 });
  delay = 0;
  await button(stalled, "Retry").click();
  await home(stalled);
  await context.close();
  proxy.closeAllConnections();
  proxy.close();
  console.log("PASS a download that stops shows a message with Retry");
}

async function busyPage() {
  await browse("busy");
  const page = await tab();
  await page.addInitScript(() => {
    const times = (globalThis.times = {});
    addEventListener("load", () => (times.loaded = Date.now()));
    const { register } = ServiceWorkerContainer.prototype;
    ServiceWorkerContainer.prototype.register = function (...args) {
      times.registered = Date.now();
      return register.apply(this, args);
    };
    const work = setInterval(() => {
      for (const end = Date.now() + 300; Date.now() < end;);
    }, 600);
    globalThis.rest = () => {
      clearInterval(work);
      times.rested = Date.now();
    };
  });
  await page.goto(origin);
  await home(page);
  await wait(2000);
  await page.evaluate(() => globalThis.rest());
  await page.waitForFunction(() => !!navigator.serviceWorker.controller);
  const { loaded, rested, registered } = await page.evaluate(() => times);
  // A page that never rests stores its files after ten seconds.
  assert(registered >= rested || registered - loaded > 9500);
  console.log("PASS the offline copy waits until the page rests");
}

async function releases(serviceWorkers) {
  await browse("releases-" + serviceWorkers, serviceWorkers);
  const tabs = [await tab(), await tab()];
  for (const page of tabs) {
    await page.goto(origin);
    await home(page);
  }
  const [one, two] = tabs;
  const old = await owner(one);
  assert.equal(await owner(two), old);
  const id = await two.evaluate(async () => {
    const result = await ph.reactorClient.write.createEmpty("lab/sprint", {
      name: "Plan",
    });
    return (await result.document()).header.id;
  });
  await stop();
  await start(second);
  // The other tab writes while this one loads the new release.
  await two.evaluate(
    ([id, action]) => {
      void ph.reactorClient.write.execute(id, "main", [action]);
    },
    [id, Sprint.actions.setGoal({ goal: "Written before the switch" })],
  );
  await one.reload();
  for (const page of tabs)
    await until(async () => (await owner(page)) !== old, "Tab kept the worker");
  assert.equal(await owner(one), await owner(two));
  for (const page of tabs) {
    await ready(page);
    assert.equal(await goal(page, id), "Written before the switch");
    assert.ok(page.visits <= 4, page.visits + " navigations");
  }
  await stop();
  await start(first);
  console.log(
    "PASS both tabs moved to the worker of the new release with the pending write, service workers",
    serviceWorkers,
  );
}

async function controls() {
  await browse("controls");
  const page = await tab();
  await page.goto(origin);
  await home(page);
  const drive = page.getByRole("link", { name: "Research" }).first();
  await page.getByRole("heading", { name: "Create New Drive" }).click();
  await page.getByRole("textbox", { name: "Drive name" }).fill("Research");
  await button(page, "Create new drive").click();
  await drive.waitFor();
  await page.evaluate(async () => {
    const reservation = await ph.attachmentService.reserve({
      mimeType: "text/plain",
      fileName: "notes.txt",
    });
    await reservation.send(new Blob(["Field notes"]));
  });
  const files = async () => {
    const { held, bytesHeld } = await ask(page, {
      k: "inspector-op",
      method: "attachments.info",
    });
    return { held, bytesHeld };
  };
  assert.deepEqual(await files(), { held: 1, bytesHeld: 11 });

  await page.goto(origin + "/settings/about");
  await button(page, "Open Inspector").click();
  const notice = page.locator("#ph-worker-notice");
  const show = async (name, text) => {
    await page.getByRole("tab", { name, exact: true }).click();
    await page
      .getByRole("tabpanel", { name, exact: true })
      .getByText(text, { exact: true })
      .first()
      .waitFor();
  };
  await show("Database", "Select a table to view data");
  await show("Remotes", "No remotes configured");
  await show("Processors", "No processors registered");
  await show("Integrity", "Enter a document ID and run an action");
  await show("Catch-up", "No catch-up consumers");
  await show(
    "Worker",
    "authConditions,authEnforcement,authGroups,documentDecisions",
  );
  await show("Queue", "Running");
  assert.equal(await notice.count(), 0);
  assert.deepEqual(page.faults, []);
  console.log("PASS every inspector tab opens without a page error");
  await button(page, "Pause").click();
  await notice.getByText("queue.pause").waitFor();
  console.log("PASS a control that needs an administrator says why it failed");

  await page.goto(origin + "/settings/danger-zone");
  await button(page, "Clear Storage").click();
  await button(page.getByRole("dialog"), "Clear Storage").click();
  await home(page);
  await ready(page);
  assert.equal(await drive.count(), 0);
  assert.deepEqual(await files(), { held: 0, bytesHeld: 0 });
  console.log("PASS Clear Storage removed the drive and the attached bytes");

  // Damage a file of the database, as an interrupted write can.
  await page.goto(origin + "/powerhouse.config.json");
  await page.evaluate(
    () =>
      new Promise((resolve, reject) => {
        navigator.locks.request("ph-rust-v1-field-notes", () => {
          const open = indexedDB.open("/pglite/ph-rust-v1-field-notes");
          open.onerror = () => reject(open.error);
          open.onsuccess = () => {
            const db = open.result;
            const files = db
              .transaction("FILE_DATA", "readwrite")
              .objectStore("FILE_DATA");
            const path = "/pglite/ph-rust-v1-field-notes/global/pg_control";
            files.get(path).onsuccess = ({ target }) => {
              target.result.contents = new Uint8Array(8192);
              files.put(target.result, path);
            };
            files.transaction.onerror = () => reject(files.transaction.error);
            files.transaction.oncomplete = () => {
              db.close();
              resolve();
            };
          };
        });
      }),
  );
  await page.goto(origin);
  const problem = page.locator("#ph-boot-error");
  await problem.getByText("did not open").waitFor();
  await button(problem, "Clear storage").click();
  await button(problem, "Delete all local documents").click();
  await home(page);
  assert.equal(await problem.count(), 0);
  console.log(
    "PASS a damaged profile names the problem and opens after the user cleared it",
  );
}

async function account() {
  await browse("account");
  const page = await tab();
  await page.goto(origin);
  await home(page);
  await page.exposeFunction("approve", (data) => wallet.signTypedData(data));
  await page.evaluate(
    (address) =>
      ph.renown.signIn({ address, chainId: 1, signTypedData: approve }),
    wallet.address,
  );
  const notice = page.getByText("so you continue as a guest");
  await notice.waitFor();
  page.visits = 0;
  await page.reload();
  await notice.waitFor();
  await home(page);
  assert.equal(
    await page.evaluate(() => ph.renown.user?.address),
    wallet.address,
  );
  // An endless reload would show here.
  await wait(3000);
  assert.equal(page.visits, 1);
  await ready(page);
  console.log(
    "PASS a restored account that the site does not verify opens the guest workspace and says why",
  );
  // The editor names the account in each edit, and the worker signs as guest.
  await page.getByRole("heading", { name: "Create New Drive" }).click();
  await page.getByRole("textbox", { name: "Drive name" }).fill("Guest notes");
  await button(page, "Create new drive").click();
  await button(page, "Create New Document").click();
  await page.getByRole("textbox", { name: "Document name" }).fill("Plan");
  await page.getByText("Select document type…").click();
  await page.getByText("Sprint", { exact: true }).first().click();
  await button(page, "Create").click();
  await page.getByRole("textbox", { name: "New task" }).fill("Water plants");
  await button(page, "Add task").click();
  const task = page.getByText("Water plants", { exact: true });
  await task.waitFor();
  await page.reload();
  await task.waitFor();
  const signers = await page.evaluate(async () => {
    const id = location.pathname.split("/plan-").at(-1);
    const { results } = await ph.reactorClient.read.getOperations(id);
    return results.map(({ action }) => action.context.signer);
  });
  assert(signers.length > 0);
  for (const { user, signatures } of signers) {
    assert.notEqual(user.address, wallet.address);
    assert.equal(signatures.length, 1);
  }
  console.log(
    "PASS a person whose account the site does not verify edits as a guest",
  );
}

const scenarios = {
  held: heldProfile,
  slow: slowConnection,
  busy: busyPage,
  releases: () => releases("block"),
  cached: () => releases("allow"),
  controls,
  account,
};
try {
  await start(first);
  const only = process.argv.slice(2);
  for (const [name, run] of Object.entries(scenarios))
    if (!only.length || only.includes(name)) await run();
} finally {
  await context?.close();
  await stop();
  rmSync(temp, { recursive: true, force: true });
}
