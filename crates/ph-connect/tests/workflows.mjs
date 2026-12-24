// The workflow screens of Connect against a Rust server: draw, publish, run,
// approve, revert and archive a workflow, without a restart of anything.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { unzipSync } from "fflate";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { launch, browserName } from "../../ph-connect-worker/tests/launch.mjs";
import { stopServer } from "./stop.mjs";

// Inside the repository, because the piece loads npm packages of its project.
const temp = mkdtempSync(resolve("target", "ph-workflows-"));
const store = join(temp, "store");
const at = process.argv.indexOf("--shell");
const kit = at < 0 ? [] : ["--shell", process.argv[at + 1]];
const env = { ...process.env };
for (const key of Object.keys(env))
  if (
    /^PH_(SWITCHBOARD|REACTOR|RENOWN|CONNECT|WORKFLOWS|DATA_DIR|OTEL)/.test(key)
  )
    delete env[key];
const ph = (...args) =>
  JSON.parse(
    execFileSync("target/debug/ph-rs", args, {
      env,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }),
  );
const debug = !!process.env.PH_DEBUG_BROWSER;
const wallet = privateKeyToAccount(generatePrivateKey());
const directory = join(temp, "server.json");
let server, context, page, origin;

async function start(site) {
  server = spawn(
    "target/debug/ph-switchboard",
    [
      ...["--host", "127.0.0.1", "--data-dir", store, "--config", directory],
      ...["--port", origin ? new URL(origin).port : "0"],
      ...["reactor", "tickets"].flatMap((name) => [
        "--package",
        join(temp, name, "powerhouse.json"),
      ]),
      ...(site
        ? ["--connect", site.path, "--connect-sha256", site.sha256]
        : []),
    ],
    {
      env: { ...env, RUST_LOG: debug ? "warn" : "error" },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  const done = once(server, "close");
  const [line] = await Promise.race([
    once(createInterface({ input: server.stdout }), "line", {
      signal: AbortSignal.timeout(60000),
    }),
    done.then(() => {
      throw Error("Switchboard exited at startup");
    }),
  ]);
  origin ??= JSON.parse(line).url;
}
async function stop() {
  if (!server) return;
  await stopServer(server);
  server = undefined;
}
async function until(check, label) {
  const end = Date.now() + 60000;
  while (Date.now() < end) {
    const value = await check();
    if (value) return value;
    await wait(200);
  }
  throw Error(label);
}
async function open(profile) {
  context = await launch(browserName, join(temp, profile), {
    loopbackOnly: true,
  });
  await context.route("https://**", (route) => route.abort());
  await context.exposeFunction("approveDelegation", (data) =>
    wallet.signTypedData(data),
  );
  page = await context.newPage();
  page.setDefaultTimeout(60000);
  if (debug) {
    page.on("console", (m) => console.warn(m.type(), m.text().slice(0, 350)));
    page.on("pageerror", (e) => console.warn("exception", e.message));
  }
}
async function signIn(profile) {
  await context?.close();
  await open(profile);
  await page.goto(origin);
  await page.waitForFunction(() => !!window.ph?.renown?.did);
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
}
// Serve another site. The browser still has the client of the last one, which
// must work with the settings of the new one until the user updates it. Storing
// a client takes WebKit a minute when other tests use the same processors.
const slow = { timeout: 240000 };
async function change(site) {
  await page.waitForFunction(
    () => !!navigator.serviceWorker.controller,
    undefined,
    slow,
  );
  await stop();
  await start(site);
  await page.goto(origin + "/d/workflows");
  await text("Reactor access").or(button("Create New Document")).waitFor();
  const refresh = button("Refresh");
  await refresh.waitFor(slow);
  await Promise.all([page.waitForEvent("load", slow), refresh.click()]);
}
const button = (name) => page.getByRole("button", { name, exact: true });
const text = (value) => page.getByText(value, { exact: true }).first();

function site(name, workflows) {
  const config = JSON.parse(
    readFileSync("examples/field-notes/powerhouse.config.json"),
  );
  config.connect.app.workflowsEnabled = workflows;
  config.connect.app.cookieBanner = false;
  config.connect.renown = {
    url: "${origin}",
    switchboardUrl: "${origin}/graphql/renown",
  };
  config.rustRenown = { offlineSeconds: 3600 };
  const settings = join(temp, name + ".json");
  const path = join(temp, name + ".zip");
  writeFileSync(settings, JSON.stringify(config));
  const { sha256 } = ph(
    ...["connect", "build", "examples/field-notes", "--no-build"],
    ...["--settings", settings, "-o", path, ...kit],
  );
  const files = Object.values(unzipSync(readFileSync(path)));
  assert.equal(
    files.some((file) => Buffer.from(file).includes("powerhouse/workflow")),
    workflows,
  );
  return { path, sha256 };
}

// A field of the editor keeps its value when it loses the focus.
const titles = () => page.getByRole("textbox", { name: /^Title/ });
async function title(value) {
  await titles().fill(value);
  await titles().blur();
}
// Edit without the server, until the browser has the edit in its own store.
async function offline(value) {
  await title(value);
  await until(
    () =>
      page.evaluate(async (value) => {
        const { reactorClient, selectedNodeId } = window.ph;
        const document = await reactorClient.get(selectedNodeId);
        return JSON.stringify(document).includes(value);
      }, value),
    "The browser did not keep the edit " + value,
  );
}
async function publish() {
  await button("Publish").first().click();
  await page.getByRole("switch", { name: "Turn the workflow off" }).waitFor();
}
// What the server has, read as the person who signed in.
let token;
const documents = async (type) => {
  token ??= await page.evaluate(() =>
    window.ph.renown.getBearerToken({ expiresIn: 3600 }),
  );
  const response = await fetch(origin + "/graphql/r", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: "Bearer " + token,
    },
    body: JSON.stringify({
      query:
        "query($type:String!){findDocuments(search:{type:$type}){items{id name state}}}",
      variables: { type },
    }),
  });
  const { data, errors } = await response.json();
  assert(!errors, JSON.stringify(errors));
  return data.findDocuments.items;
};
const stored = (type, name, accept) =>
  until(async () => {
    const found = (await documents(type)).find((item) => item.name === name);
    return found && accept(found.state.global) && found.state.global;
  }, `The server has no ${name} in the expected state`);
// Every place of the page that has the value.
const traces = (value) =>
  page.evaluate(async (value) => {
    const decoder = new TextDecoder("latin1");
    const has = (item) =>
      item instanceof ArrayBuffer || ArrayBuffer.isView(item)
        ? decoder.decode(item).includes(value)
        : typeof item === "string"
          ? item.includes(value)
          : !!item && typeof item === "object" && Object.values(item).some(has);
    const found = [];
    if (document.documentElement.outerHTML.includes(value)) found.push("page");
    if (has({ ...localStorage })) found.push("localStorage");
    if (has({ ...sessionStorage })) found.push("sessionStorage");
    const settled = (request) =>
      new Promise((resolve, reject) => {
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    for (const { name } of await indexedDB.databases()) {
      const database = await settled(indexedDB.open(name));
      for (const store of database.objectStoreNames) {
        const objects = database.transaction(store).objectStore(store);
        if (has(await settled(objects.getAll()))) found.push(name);
      }
      database.close();
    }
    for (const name of await caches.keys()) {
      const cache = await caches.open(name);
      for (const response of await cache.matchAll())
        if (has(await response.arrayBuffer())) found.push(name);
    }
    return found;
  }, value);

try {
  writeFileSync(
    directory,
    JSON.stringify({
      node: {
        drives: [
          {
            slug: "workflows",
            name: "Workflows",
            preferredEditor: "workflow-studio",
          },
        ],
        renownDirectory: { chainId: 1, accounts: [wallet.address] },
      },
      authorization: {
        policy: "DOCUMENT_PERMISSIONS",
        admins: [wallet.address],
      },
      workflowDocuments: true,
    }),
  );
  // The server and not the build decides which drives a site opens.
  env.PH_CONNECT_CONFIG_JSON = JSON.stringify({
    connect: { drives: { defaultDrives: [{ url: "${origin}/d/workflows" }] } },
  });
  // The piece that reads and writes documents is a file of the npm package.
  ph(
    ...["package", "import"],
    "node_modules/@powerhousedao/workflow/dist/node/pieces/reactor",
    ...[join(temp, "reactor"), "--no-models", "--piece", "reactor"],
  );
  // A service with a token, to follow the value of a secret.
  mkdirSync(join(temp, "service"));
  writeFileSync(
    join(temp, "service", "index.mjs"),
    `export const tickets = {
      displayName: "Ticket service",
      logoUrl: "",
      auth: { type: "SECRET_TEXT", displayName: "Token", required: true },
      actions: () => ({
        list: {
          name: "list",
          displayName: "List tickets",
          description: "Lists the open tickets.",
          requireAuth: true,
          props: {},
          run: async ({ auth }) => (auth ? ["Ticket 7"] : []),
        },
      }),
      triggers: () => ({}),
    };`,
  );
  writeFileSync(
    join(temp, "service", "package.json"),
    '{"name":"@example/piece-tickets","version":"1.0.0","type":"module","main":"index.mjs"}',
  );
  ph(
    ...["package", "import", join(temp, "service"), join(temp, "tickets")],
    ...["--no-models", "--piece", "tickets"],
  );
  const screens = site("screens", true);
  await start(screens);
  await signIn("editor");
  await text("Workflows").click();

  // A connection to a service with a token. Only the server gets its value.
  const secret = "token-" + randomUUID();
  await button("New connection").click();
  await page.getByRole("textbox", { name: "Connection name" }).fill("Tickets");
  await page.getByRole("combobox").click();
  await page.getByRole("option", { name: /^Ticket service/ }).click();
  // The server keeps a secret only for a document that it has.
  await stored(
    "powerhouse/connection",
    "Tickets",
    (state) => !!state.connectorId,
  );
  await page.locator("input[type=password]").fill(secret);
  await button("Save Token").click();
  await text("Connected").waitFor();
  const tickets = await stored(
    "powerhouse/connection",
    "Tickets",
    (state) => state.status === "OK",
  );
  assert(JSON.stringify(tickets).includes("secret"), JSON.stringify(tickets));
  assert(!JSON.stringify(tickets).includes(secret));
  assert.deepEqual(await traces(secret), []);
  // The search does find a value that the browser stores.
  const name = await traces("Tickets");
  assert(name.includes("page") && name.length > 1, JSON.stringify(name));

  console.log("PASS a connection keeps its token on the server only");

  // Draw a trigger and three steps. The second one gets a new connection.
  await button("New workflow").first().click();
  await button("Choose a trigger").first().click();
  await page.getByRole("option", { name: /^Manual/ }).click();
  await button("Add step").first().click();
  await page.getByRole("option", { name: /^Request approval/ }).click();
  await title("Greet them?");
  await page.getByRole("textbox", { name: "Workflow name" }).fill("Welcome");
  await button("Add step").last().click();
  await page.getByRole("option", { name: /^Documents/ }).click();
  await page.getByRole("option", { name: /^List document types/ }).click();
  await page.getByRole("combobox", { name: "Reactor connection" }).click();
  await page.getByText("New reactor connection", { exact: true }).click();
  // The editor adds the connection to the step when it exists.
  await text("Ready to run").waitFor();
  // The third one uses the connection that the server has, and is tested as a
  // draft.
  await button("Add step").last().click();
  await page.getByRole("option", { name: /^Ticket service/ }).click();
  await page.getByRole("option", { name: /^List tickets/ }).click();
  await button("Choose a connection").click();
  const search = page.getByPlaceholder(/^Search connections/);
  await search
    .locator("..")
    .getByRole("button", { name: /Tickets/ })
    .click();
  // The server tests the draft that it has.
  await stored("powerhouse/workflow", "Welcome", (state) =>
    state.steps.some((step) => step.connectionId),
  );
  await button("Test step").click();
  await page.getByText("Ticket 7").first().waitFor();
  await text("Ready to run").waitFor();
  await publish();
  await stored(
    "powerhouse/workflow",
    "Welcome",
    (state) => state.status === "ENABLED",
  );

  // The connection names the workflow that uses it.
  await button("Reactor access").click();
  await text("Used by").waitFor();
  await page.getByText("Welcome · List document types").waitFor();
  await button("Tickets").click();
  await page.getByRole("button", { name: /^Welcome.*List tickets/ }).waitFor();

  // Run it and approve, then cancel a second run.
  await button("Welcome").click();
  await button("Run now").click();
  await page.getByText("Greet them?").waitFor();
  await button("Approve").click();
  await text("Succeeded1").or(button("Succeeded1")).first().waitFor();
  // The list of approvals and the list of runs load separately.
  await button("Approve").waitFor({ state: "detached" });
  await button("Run now").click();
  await button("Approve").waitFor();
  await page
    .getByRole("row", { name: /^Waiting/ })
    .getByRole("button", { name: /^Show steps of the run/ })
    .click();
  // The approval of an open run loads after its steps and moves the button
  // below it. A click at that moment starts on the button and ends beside it.
  await page
    .getByRole("table")
    .getByRole("region", { name: /^Approval for/ })
    .waitFor();
  await button("Cancel run").click();
  await text("Cancelled").waitFor();

  console.log("PASS a workflow is drawn, published, approved and cancelled");

  // An edit changes only the draft, until the next publication.
  await button("Edit workflow").click();
  await text("Request approval").click();
  await title("A mistake");
  await text("Unpublished changes").waitFor();
  await button("Discard changes").click();
  await text("Unpublished changes").waitFor({ state: "hidden" });
  // An open field of the published editor keeps its text, so open it again.
  await text("List document types").click();
  await text("Request approval").click();
  assert.equal(await titles().inputValue(), "Greet them?");
  await title("Greet them now?");
  await publish();
  await stored("powerhouse/workflow", "Welcome", (state) =>
    JSON.stringify(state.published).includes("Greet them now?"),
  );

  // The editor works after a reload and without the server.
  await page.reload();
  await titles().waitFor();
  assert.equal(await titles().inputValue(), "Greet them now?");
  await stop();
  await offline("Written offline");
  await start(screens);
  const draft = await stored("powerhouse/workflow", "Welcome", (state) =>
    JSON.stringify(state).includes("Written offline"),
  );
  assert(!JSON.stringify(draft.published).includes("Written offline"));

  console.log("PASS a draft is reverted, published again and edited offline");

  // A site without workflows opens the drive too. It has no screen for these
  // documents, and it still sends what another site left in the browser.
  await stop();
  await offline("Written before the change");
  const plain = site("plain", false);
  await change(plain);
  await stored("powerhouse/workflow", "Welcome", (state) =>
    JSON.stringify(state).includes("Written before the change"),
  );
  await text("Reactor access").click();
  await text("Document type not supported").waitFor();

  // A browser that never had the screens can still use the other documents,
  // and it gets the workflows as soon as the site has the screens again.
  await signIn("visitor");
  await text("Workflows").click();
  await button("Create New Document").click();
  await page.getByRole("textbox", { name: "Document name" }).fill("Team");
  await text("Select document type…").click();
  await text("ReactorGroup").click();
  await button("Create").click();
  await stored("powerhouse/reactor-group", "Team", () => true);
  await change(screens);
  await button("Welcome").click();
  await button("Edit workflow").click();
  await text("Request approval").click();
  assert.equal(await titles().inputValue(), "Written before the change");
  await button("Overview").click();

  console.log("PASS a site without workflows keeps the documents");

  // The published version runs, not the draft.
  await button("Welcome").click();
  await button("Run now").click();
  await page.getByText("Greet them now?").waitFor();
  await button("Reject").click();

  await button("More actions for Welcome").last().click();
  await page.getByRole("menuitem", { name: /^Archive/ }).click();
  await text("Archived").waitFor();
  await stored(
    "powerhouse/workflow",
    "Welcome",
    (state) => state.status === "ARCHIVED",
  );
  console.log("PASS the published version runs, and the workflow is archived");
} catch (error) {
  await page
    ?.screenshot({ path: `target/workflows-failure-${browserName}.png` })
    .catch(() => {});
  console.error("On", page?.url());
  throw error;
} finally {
  await context?.close();
  await stop();
  rmSync(temp, { recursive: true, force: true });
}
