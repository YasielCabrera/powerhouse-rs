// Exercise the installed Powerhouse shell, sign-in assets, packaged Node
// helper, Rust service, Connect worker and GraphQL client. A disposable
// browser replaces the OS command IPC with a test bridge. Only the official
// helper creates credentials and only the packaged Rust process serves data.
// Arguments: the output of the build and, for an app that an installer put
// somewhere, the JSON file that scripts/verify-tauri.mjs writes about it.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  mkdirSync,
  rmSync,
  realpathSync,
  writeFileSync,
} from "node:fs";
import { join, resolve, dirname } from "node:path";
import { plainEnvironment } from "../scripts/installation.mjs";
import { tmpdir } from "node:os";
import { writeEarlierStore } from "./earlier-desktop.mjs";
import { setTimeout as delay } from "node:timers/promises";
import {
  launch,
  browserName,
} from "../crates/ph-connect-worker/tests/launch.mjs";

const bundle = realpathSync.native(resolve(process.argv[2]));
const read = (file) => JSON.parse(readFileSync(file));
const { shell } = read(join(bundle, "release.json"));
assert.equal(shell.runtime, "tauri");
const windows = process.platform === "win32";
const suffix = windows ? ".exe" : "";
let installed;
if (process.argv[3]) installed = read(process.argv[3]);
else {
  const app = join(bundle, shell.installer);
  installed = {
    program: join(app, "Contents/MacOS", shell.binary),
    programs: join(app, "Contents/MacOS"),
    files: join(app, "Contents/Resources"),
  };
  execFileSync("codesign", ["--verify", "--strict", "--deep", app]);
}
const root = realpathSync.native(mkdtempSync(join(tmpdir(), "ph-desktop-")));
const binaries = installed.programs,
  stack = join(installed.files, "stack"),
  node = join(binaries, "node" + suffix),
  launcher = join(stack, "node_modules/@powerhousedao/ph-run/dist/cli.mjs"),
  origin = "http://127.0.0.1:" + shell.connectPort;
for (const name of ["powerhouse-LICENSE", "THIRD-PARTY-LICENSES.txt"])
  assert(readFileSync(join(stack, name), "utf8").length > 10_000, name);
const credentialsPath = join(root, "local/.ph/.credentials.json"),
  keyPath = join(root, "local-key.json");
mkdirSync(dirname(credentialsPath), { recursive: true });
const env = {
  ...plainEnvironment(root),
  PH_DESKTOP_ROOT: root,
  PH_WIN_DATA_DIR: join(root, "local/pglite"),
  PH_WIN_CONNECT_PORT: String(shell.connectPort),
};
let application, exited, service, closed, browser, account, did;
const waitFor = async (path, label, processExit) => {
  for (let i = 0; i < 900; i++) {
    const response = await Promise.race([
      fetch(origin + path, { signal: AbortSignal.timeout(1500) }).catch(
        () => undefined,
      ),
      processExit.then(() => {
        throw Error(label + " exited");
      }),
    ]);
    if (response?.ok) return response;
    await delay(100);
  }
  throw Error(label + " was not ready");
};
const stopApp = async () => {
  if (!application) return;
  application.kill("SIGTERM");
  const timeout = setTimeout(() => application?.kill("SIGKILL"), 30000);
  try {
    await exited;
  } finally {
    clearTimeout(timeout);
    application = null;
  }
};
function supervisor(admin = account, settings = {}) {
  const child = spawn(node, [launcher, "run", "desktop"], {
    cwd: stack,
    env: {
      ...env,
      PH_USER_DATA_DIR: join(root, "local"),
      PH_STOP_ON_STDIN: "1",
      ...(admin ? { ADMINS: admin, RENOWN_SOURCE: "kept" } : {}),
      ...settings,
    },
    stdio: ["pipe", "ignore", "pipe"],
  });
  return child;
}
async function start(settings) {
  service = supervisor(account, settings);
  service.stderr.pipe(process.stderr, { end: false });
  closed = once(service, "exit");
  await waitFor("/ready", "Rust service", closed);
}
// The installed app replaces a TypeScript app that has documents already.
async function replacesEarlierApp() {
  const data = join(root, "local/.ph");
  const earlier = await writeEarlierStore(join(root, "local"));
  service = supervisor();
  closed = once(service, "exit");
  let page = "";
  for (let i = 0; i < 300 && !page; i++) {
    await delay(100);
    const reply = await fetch(origin + "/").catch(() => undefined);
    if (reply?.status === 503) page = await reply.text();
  }
  assert(page.includes(join(data, "reactor-storage")), page);
  for (const name of ["switchboard", "installed"])
    assert(!existsSync(join(data, name)), "The service wrote " + name);
  service.stdin.end("stop\n");
  await closed;
  service = null;
  console.log(
    "PASS the installed app named the folder of the earlier documents and did not start its service",
  );
  // Run the command that the window shows. This app does not have the model of
  // the document, so it opens it read only.
  const command = page.match(/<code>ph-rs (.*?)<\/code>/)[1];
  const args = command.match(/"[^"]*"|\S+/g).map((x) => x.replaceAll('"', ""));
  const report = JSON.parse(
    execFileSync("target/debug/ph-rs" + suffix, ["--examples", ...args], {
      encoding: "utf8",
    }),
  );
  assert.equal(report.documents, 2);
  await start();
  const response = await fetch(origin + "/graphql/r", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query:
        "query($id:String!){document(identifier:$id){document{id name state}}}",
      variables: { id: earlier.id },
    }),
  });
  const { data: found, errors } = await response.json();
  assert(!errors, JSON.stringify(errors));
  const { document } = found.document;
  assert.deepEqual(
    [document.id, document.state.global],
    [earlier.id, earlier.state],
  );
  await stop();
  // The rest of this test starts with an empty profile.
  rmSync(data, { recursive: true });
  mkdirSync(data);
  console.log(
    "PASS the installed app opened the imported document of the TypeScript app",
  );
}
async function stop() {
  if (!service) return;
  service.stdin.end("stop\n");
  const limit = setTimeout(() => service?.kill("SIGKILL"), 30000);
  try {
    assert.equal((await closed)[0], 0);
  } finally {
    clearTimeout(limit);
    service = null;
  }
  await assert.rejects(fetch(origin + "/ready"));
}
function helper(command, input) {
  return JSON.parse(
    execFileSync(node, [join(stack, "local-key.mjs"), command], {
      input: JSON.stringify(input) + "\n",
      encoding: "utf8",
      env,
      cwd: stack,
      timeout: 60000,
    }),
  );
}
const launchApp = (env) => {
  application = spawn(installed.program, [], {
    cwd: root,
    env,
    stdio: ["ignore", "ignore", "inherit"],
  });
  exited = once(application, "exit");
};
const portIsFree = async () => {
  const ready = () =>
    fetch(origin + "/ready", { signal: AbortSignal.timeout(2000) });
  for (let n = 0; n < 200; n++) {
    if (!(await ready().catch(() => null))) break;
    await delay(100);
  }
  await assert.rejects(ready());
};
// Start the app as its user does, without the variables of a test. It keeps its
// documents in the folder that it has for each user.
async function keepsDocuments(home) {
  const ask = async (query) => {
    const response = await fetch(origin + "/graphql/r", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query }),
    });
    const { data, errors } = await response.json();
    assert(!errors, JSON.stringify(errors));
    return data;
  };
  launchApp(plainEnvironment(home));
  await waitFor("/ready", "installed app", exited);
  const { createEmptyDocument } = await ask(
    'mutation{createEmptyDocument(documentType:"powerhouse/workflow"){id}}',
  );
  const id = JSON.stringify(createEmptyDocument.id);
  await ask(
    `mutation{renameDocument(documentIdOrSlug:${id},name:"Travel log"){id}}`,
  );
  const stored = () =>
    ask(
      `{document(idOrSlug:${id}){document{id name state revisionsList{scope revision}}}` +
        `documentOperations(filter:{documentIdOrSlug:${id}}){items{id hash action{type context{signer{app{key} signatures}}}}}}`,
    );
  const before = await stored();
  assert.equal(before.document.document.name, "Travel log");
  const rename = before.documentOperations.items.find(
    ({ action }) => action.type === "SET_NAME",
  );
  assert.match(rename.action.context.signer.app.key, /^did:key:/);
  assert(rename.action.context.signer.signatures.length > 0);
  await stopApp();
  await portIsFree();
  launchApp(plainEnvironment(home));
  await waitFor("/ready", "restarted app", exited);
  assert.deepEqual(await stored(), before);
  await stopApp();
  await portIsFree();
  console.log("PASS a signed document of the user after a restart of the app");
}
async function signIn(page) {
  await page.exposeFunction("desktopCommand", async (name, args) => {
    if (name === "desktop_state")
      return {
        appName: "Field Notes",
        root,
        rootLocked: true,
        rootMissing: false,
        syncedFolder: null,
        identities: [],
        hasLocalKey: false,
        oldData: false,
        settingsError: null,
        renownUrl: origin,
        renownSwitchboardUrl: origin + "/graphql/renown",
        chainId: 1,
      };
    if (name === "local_create") {
      const result = helper("create", { keyPath, password: args.password });
      assert.equal(result.ok, true);
      account = result.address;
      return;
    }
    if (name === "local_unlock") {
      assert.equal(args.appName, "connect");
      did = args.appDid;
      const input = {
        keyPath,
        credentialsPath,
        chainId: 1,
        appDid: did,
        appName: args.appName,
      };
      assert.equal(
        helper("sign", { ...input, password: "intentionally incorrect" }).code,
        "WRONG_PASSWORD",
      );
      const reply = helper("sign", { ...input, password: args.password });
      assert(reply.ok);
      assert.equal(reply.address, account);
      return { credential: reply.credential };
    }
    if (name === "start_stack") {
      assert.equal(args.identity, "local");
      return;
    }
    throw Error("Unexpected desktop request " + name);
  });
  await page.addInitScript(() => {
    if (location.pathname !== "/sign-in.html") return;
    window.__TAURI_INTERNALS__ = {
      async invoke(name, args) {
        const response = await window.desktopCommand(name, args);
        if (name === "start_stack") window.ready = true;
        return response;
      },
    };
  });
  await page.goto(origin + "/sign-in.html");
  await page.locator("#local").click();
  const password = randomBytes(24).toString("hex");
  for (const id of ["password", "repeat"])
    await page.locator("#" + id).fill(password);
  await page.locator("#create").click();
  await page.waitForFunction(() => window.ready === true, undefined, {
    timeout: 60000,
  });
  assert.match(did, /^did:key:/);
  assert(read(credentialsPath)[account.toLowerCase() + "|1|" + did]);
  console.log(
    "PASS published sign-in page, wrong-password refusal and local wallet delegation",
  );
}
async function denied() {
  const wrong = supervisor("0x" + "11".repeat(20));
  let error = "";
  wrong.stderr.on("data", (chunk) => (error += chunk));
  const timer = setTimeout(() => wrong.stdin.end(), 60000);
  try {
    const [exit] = await once(wrong, "exit");
    assert.notEqual(exit, 0);
    assert.match(error, /missing active desktop delegation/);
  } finally {
    clearTimeout(timer);
  }
}
// The shell turns the settings.json of the person into variables. Others can
// come from the computer, and they must not change what the build fixed.
async function followsSettings() {
  const settings = join(root, "settings.json");
  writeFileSync(settings, JSON.stringify({ memory: { mainMb: 2048 } }));
  const started = start({
    LOG_LEVEL: "debug",
    PH_WORKFLOWS_ENABLED: "false",
    PORT: "1",
    AUTH_ENABLED: "false",
    PH_REACTOR_DATABASE_URL: "postgres://127.0.0.1:1/other",
  });
  let log = "";
  service.stderr.on("data", (chunk) => (log += chunk));
  await started;
  for (const name of ["PORT", "AUTH_ENABLED", "PH_REACTOR_DATABASE_URL"])
    assert.match(log, new RegExp(`^${name} has no effect in this app`, "m"));
  assert.match(log, /^memory\.mainMb in settings\.json has no effect/m);
  assert.match(log, /DEBUG/);
  const guest = await fetch(origin + "/graphql/r", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: '{"query":"{__typename}"}',
  });
  assert.equal(guest.status, 401);
  await stop();
  rmSync(settings);
  console.log(
    "PASS settings of the person in the service, and a fixed address, store and sign-in",
  );
}
async function enter(page) {
  await page.goto(origin + "/");
  await page.waitForFunction(() => !!window.ph?.reactorClient?.read);
  if (shell.signIn) {
    const { address, key } = await page.evaluate(() => ({
      address: window.ph.renown.user?.address,
      key: window.ph.renown.did,
    }));
    assert.equal(address?.toLowerCase(), account.toLowerCase());
    assert.equal(key, did);
  }
}
const gql = (page, query) =>
  page.evaluate(async (query) => {
    const token = await window.ph.renown.getBearerToken({ expiresIn: 600 });
    const result = await fetch("/graphql/r", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer " + token,
      },
      body: JSON.stringify({ query }),
    });
    if (!result.ok) throw Error("GraphQL denied " + result.status);
    const payload = await result.json();
    if (payload.errors) throw Error(payload.errors[0].message);
    return payload.data;
  }, query);
try {
  await assert.rejects(
    fetch(origin + "/ready"),
    "The desktop test needs an unused port",
  );
  if (!shell.signIn) await replacesEarlierApp();
  launchApp(env);
  const response = await waitFor(
    shell.signIn ? "/sign-in.html" : "/ready",
    "installed shell",
    exited,
  );
  if (shell.signIn) assert.match(await response.text(), /sign-in/);
  else assert.equal(await response.text(), "OK");
  console.log(
    "PASS installed shell ready without project access",
    shell.signIn ? "sign-in" : "guest",
  );
  browser = await launch(browserName, join(root, "browser"), {
    loopbackOnly: true,
  });
  const page = await browser.newPage();
  page.setDefaultTimeout(180000);
  page.on("pageerror", (error) => console.error(error.message.slice(0, 180)));
  if (!shell.signIn) {
    await enter(page);
    await stopApp();
    await portIsFree();
    console.log(
      "PASS original supervisor launched the installed Rust service and closed the listener on exit",
    );
    if (installed.home) await keepsDocuments(installed.home);
  } else {
    await signIn(page);
    await stopApp();
    await denied();
    await followsSettings();
    await start();
    assert.equal(
      (
        await fetch(origin + "/graphql/r", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: '{"query":"{__typename}"}',
        })
      ).status,
      401,
    );
    const mode = await (await fetch(origin + "/api/ph-desktop/session")).json();
    assert.equal(mode.local, true);
    console.log(
      "PASS profile mismatch rejected and signed-in service refused a guest write context",
    );
    await enter(page);
    const value = await gql(
      page,
      'mutation{renameDocument(documentIdOrSlug:"powerhouse",name:"Travel log"){id name}}',
    );
    assert.equal(value.renameDocument.name, "Travel log");
    const id = value.renameDocument.id;
    await page.waitForFunction(async (id) => {
      try {
        return (
          (await window.ph.reactorClient.read.get(id)).header.name ===
          "Travel log"
        );
      } catch {
        return false;
      }
    }, id);
    console.log(
      "PASS authenticated mutation visible in the Rust browser worker",
      browserName,
    );
    await page.goto("about:blank");
    await stop();
    await start();
    await enter(page);
    const state = await gql(
      page,
      '{document(idOrSlug:"powerhouse"){document{id name}}}',
    );
    assert.deepEqual(state.document.document, { id, name: "Travel log" });
    console.log(
      "PASS controlled service restart, persistent identity and the original document",
    );
  }
} finally {
  await browser?.close();
  await stopApp();
  await stop();
  rmSync(root, { force: true, recursive: true, maxRetries: 20 });
}
