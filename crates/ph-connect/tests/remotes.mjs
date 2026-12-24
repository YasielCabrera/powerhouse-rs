// A site and a drive of another server, which is a real second Switchboard. Then
// the same site in a browser that cannot run its worker.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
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

const example = resolve("examples/field-notes");
for (const name of ["models.mjs", "app.tsx"])
  writeFileSync(
    join(project, name),
    `export * from ${JSON.stringify(join(example, name))};`,
  );
const settings = join(temp, "powerhouse.config.json");
const build = (drives) => {
  const instance = { namespace: "remotes-test", reactorWorker: true };
  const app = { cookieBanner: false };
  writeFileSync(
    settings,
    JSON.stringify({ connect: { app, instance, drives } }),
  );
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
  host = await site(
    { drives: { allowedOrigins: [new URL(hub.url).origin] } },
    host.port,
  );
  page = await open(host.url);
  await addDrive(page, link);
  await page.getByText("Harbor").first().waitFor();
  await rename(hub, drive, "Harbor north");
  await page.getByText("Harbor north").first().waitFor();
  console.log("PASS a permitted second server sent its drive and a change");

  // The hub starts to protect the drive while it is open.
  await page.getByText("Harbor north").first().click();
  await page.waitForURL("**/d/**");
  await hub.stop();
  hub = await serve("hub", {
    port: hub.port,
    variables: {
      ...access,
      AUTH_ENABLED: "true",
      DOCUMENT_PERMISSIONS_ENABLED: "true",
      DEFAULT_PROTECTION: "true",
    },
  });
  const login = () =>
    page.getByRole("heading", { name: "Log in to access this drive" });
  await login().waitFor({ timeout: 60000 });
  await close();
  page = await open(host.url);
  await home(page).waitFor();
  // Discovery hides a protected drive, so an application adds it directly.
  const refusal = await page.evaluate(
    ([id, url]) => {
      const { syncModule } = window.ph.reactorClientModule.reactorModule;
      const driveId = { driveId: id, branch: "main", key: "drive.main." + id };
      const config = { type: "gql", parameters: { url } };
      return syncModule.syncManager.add("private", driveId, config).then(
        () => "added",
        (error) => error.message,
      );
    },
    [drive, hub.url + "/graphql/r"],
  );
  assert.match(refusal, /^RemoteAccessError: .*Forbidden/);
  await login().waitFor();
  await close();
  await hub.stop();
  console.log(
    "PASS a drive without access shows the sign-in page, for an open drive and for a new one",
  );

  // Only this API is missing, as in Chrome for Android before version 148.
  const old = () => delete globalThis.SharedWorker;
  page = await open(host.url, old);
  const problem = () => page.getByRole("dialog");
  await problem().getByText("This browser cannot keep documents").waitFor();
  assert.equal(await problem().getByRole("button").count(), 0);
  await close();
  const own = await create(host, "Team board");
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
  rmSync(temp, { recursive: true, force: true });
  rmSync(project, { recursive: true, force: true });
}
