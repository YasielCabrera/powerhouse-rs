// A real OS WebView. Keep the test profile outside the project, and stop
// services by closing the window or the host's lease, never by signalling
// an arbitrary process from a control file.
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:net";
import { createServer as createSite } from "node:http";
import { execFile, execFileSync, spawn } from "node:child_process";
import {
  copyFileSync,
  mkdtempSync,
  readFileSync,
  writeFileSync,
  rmSync,
  statSync,
  existsSync,
  appendFileSync,
  mkdirSync,
  readdirSync,
  renameSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import { promisify } from "node:util";
import { SwitchboardClient, buildAndSignCredential } from "@renown/sdk";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { list, plain, runWindow, script } from "./window-run.mjs";

const root = mkdtempSync(join(tmpdir(), "ph-window-"));
const profile = join(root, "profile");
const target = resolve("target/verification");
const suffix = process.platform === "win32" ? ".exe" : "";
const app = resolve("examples/field-notes");
const bin = (name) =>
  resolve(process.env.PH_WINDOW_TEST_BIN ?? "target/debug", name + suffix);
const env = { ...process.env };
for (const name in env)
  if (
    /^PH_(SWITCHBOARD|REACTOR|DATA_DIR|RENOWN|ATTACHMENT|DESKTOP_SHELL)/.test(
      name,
    )
  )
    delete env[name];
const mac = process.platform === "darwin";
const output = join(target, "connect-window.png");
const capture = mac ? ["--capture", output] : [];
const invoke = (cmd, args, options = {}) =>
  execFileSync(cmd, args, {
    env,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    timeout: 180000,
    ...options,
  });
const ph = (...args) => JSON.parse(invoke(bin("ph-rs"), args));
const fresh = (cmd, args) =>
  JSON.parse(
    invoke(cmd, args, {
      cwd: root,
      env: {
        ...env,
        PH_TS_SOURCE: undefined,
        PH_CONNECT_SHELL: undefined,
        PATH: mac ? "/usr/bin:/bin" : env.PATH,
      },
    }),
  );
const windowConfig = join(root, "window.json");
writeFileSync(
  windowConfig,
  JSON.stringify({
    title: "Field Notes",
    width: 1100,
    height: 780,
    minWidth: 620,
    minHeight: 480,
  }),
);
const site = join(root, "site.zip");
const host = join(
  env.PH_TS_SOURCE,
  "apps/reactor-monitor/src/lib/__fixtures__/host-export/desktop.json",
);
const control = [
  "--project",
  root,
  "--user-data",
  join(root, "state"),
  "--project-name",
  "my-project",
];
const packaged = process.argv.includes("--installer");
// Compile the worker and the models of the site, without the browser profile of
// scripts/verify.mjs before this script.
const compile = process.argv.includes("--build");
const prebuilt = compile ? [] : ["--no-build"];
const slowly = compile ? { timeout: 30 * 60 * 1000 } : {};
const flags = ["--data-dir", profile, "--probe"];

async function verifyProfile(program, args) {
  const run = (...action) => fresh(program, [...args, ...flags, ...action]);
  const first = run("--probe-create", "lab/sprint", ...capture);
  assert.equal(first.ready, true);
  assert.equal(first.workers, true);
  assert.match(first.id, /\S/);
  assert.equal(first.model, "lab/sprint");
  assert.equal(first.name, "Desktop field notes");
  assert.match(first.did, /^did:key:/);
  if (mac) assert(statSync(output).size > 12000);
  const { port } = new URL(first.origin);
  assert.equal(readFileSync(join(profile, "port"), "utf8").trim(), port);
  const occupied = createServer().listen(Number(port), "127.0.0.1");
  await once(occupied, "listening");
  try {
    assert.throws(
      () => run("--probe-read", first.id),
      ({ status, stdout, stderr }) => {
        const address = "127.0.0.1:" + port;
        assert.equal(status, 1);
        assert(stderr.includes(address), stderr);
        // The text of the dialog that a person would see.
        const { dialog } = JSON.parse(stdout);
        const log = join(profile, "logs/desktop.log");
        assert(dialog.includes(address) && dialog.includes("desktop.log"));
        assert.match(
          readFileSync(log, "utf8"),
          new RegExp("ERROR start: .*127\\.0\\.0\\.1:" + port),
        );
        return true;
      },
    );
  } finally {
    await new Promise((done) => occupied.close(done));
  }
  const next = run("--probe-read", first.id);
  for (const key of ["id", "did", "origin", "model", "name", "ready"])
    assert.equal(next[key], first[key], key);
  console.log(
    "PASS  Desktop Connect, signed code-first document, occupied port refusal, persistent origin and identity",
  );
}

// A second start shows the window of the first one, also when it is minimized.
async function verifySecondStart() {
  const file = join(root, "second-start.js");
  writeFileSync(
    file,
    script(async ({ until, count, pause }) => {
      await pause(1000);
      const allowed = document.hasFocus();
      window.ipc.postMessage('{"minimize":true}');
      await until(() => count("raised"), "second start");
      return allowed;
    }),
  );
  const args = ["--connect", site, "--data-dir", join(root, "one-window")];
  const first = await runWindow(
    bin("ph-window"),
    [...args, "--window", windowConfig, "--probe", "--probe-script", file],
    {
      cwd: root,
      env,
      onEvent: async ({ minimized }) => {
        if (!minimized) return;
        const second = await promisify(execFile)(
          bin("ph-window"),
          [...args, "--probe"],
          { cwd: root, env, timeout: 60000 },
        );
        assert.deepEqual(second, { stdout: "", stderr: "" });
      },
    },
  );
  const [raised, ...more] = list(first.events, "raised");
  assert.deepEqual(more, []);
  assert.equal(raised.minimized, false);
  // macOS gives the focus only to a program that the person started, and a
  // display without a window manager gives it to none.
  if (!mac && first.report.result) assert.equal(raised.focused, true);
  console.log(
    `PASS  A second start restores the minimized window (${raised.focused ? "with" : "the system refused"} the focus) and ends without an error`,
  );
}

// Another program takes the store of a minimized window, which ends and tells
// why.
async function verifyLostStore() {
  const folder = join(root, "lost-store");
  const file = join(root, "lost-store.js");
  writeFileSync(
    file,
    script(async ({ until }) => {
      window.ipc.postMessage('{"minimize":true}');
      await until(() => false, "stop", 60000);
    }),
  );
  const services = join(root, "lost-store.json");
  writeFileSync(services, JSON.stringify({ node: { leaseMs: 3000 } }));
  const lost = runWindow(
    bin("ph-window"),
    [
      ...["--connect", site, "--services", services, "--data-dir", folder],
      ...["--probe", "--probe-script", file],
    ],
    {
      cwd: root,
      env,
      onEvent: async ({ minimized }) => {
        if (!minimized) return;
        await new Promise((done) => setTimeout(done, 1500));
        const store = join(folder, "switchboard/reactor.sqlite3");
        const db = new DatabaseSync(store, { timeout: 5000 });
        const { changes } = db
          .prepare(
            `UPDATE ph_store_kv SET revision=revision+1, payload=json_set(payload,
             '$.owner','another program','$.fence',1000,'$.expiresAtMs',9999999999999)
             WHERE namespace='$ph/lease' AND entry_key='runtime/writer'`,
          )
          .run();
        db.close();
        assert.equal(changes, 1);
      },
    },
  );
  await assert.rejects(
    lost,
    /the window stopped with 1: [^]*the writer lease of the store is lost/,
  );
  console.log("PASS  A minimized window ends when it loses its store");
}

// Stand in for the Renown website. The person signs in as soon as the browser
// opens the page, and the site stores the credential at the authority.
async function startRenown(authority) {
  const wallet = privateKeyToAccount(generatePrivateKey());
  const sessions = new Map();
  let port;
  const server = createSite(async (req, res) => {
    const url = new URL(req.url, "http://127.0.0.1:" + port);
    const reply = (status, value) =>
      res
        .writeHead(status, {
          "content-type": "application/json",
          "access-control-allow-origin": "*",
        })
        .end(JSON.stringify(value));
    if (url.pathname === "/console") {
      const app = url.searchParams.get("app");
      const credential = await buildAndSignCredential({
        signTypedData: (args) => wallet.signTypedData(args),
        address: wallet.address,
        chainId: 1,
        app: "Field Notes",
        appId: app,
      });
      await new SwitchboardClient(authority()).issueCredential(credential);
      sessions.set(url.searchParams.get("session"), {
        status: "ready",
        address: wallet.address,
        chainId: 1,
        did: credential.issuer.id,
        credentialId: credential.id,
        userDocumentId: "profile",
      });
      return reply(200, {});
    }
    const session = url.pathname.match(/^\/api\/console\/session\/(.+)$/);
    if (session)
      return reply(200, {
        sessionId: session[1],
        status: "pending",
        ...sessions.get(session[1]),
      });
    reply(404, {});
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  port = server.address().port;
  return { server, wallet, url: "http://127.0.0.1:" + port };
}

async function verifyConnect(renown, settings) {
  const services = join(root, "services.json");
  writeFileSync(services, JSON.stringify(settings));
  const program = bin("ph-window");
  const files = join(root, "exports");
  mkdirSync(files);
  const run = (name, action, options = {}, ...args) => {
    const file = join(root, name + ".js");
    writeFileSync(file, script(action, ...args));
    return runWindow(
      program,
      [
        "--connect",
        site,
        "--services",
        services,
        "--window",
        windowConfig,
        "--data-dir",
        join(root, options.profile ?? "account"),
        "--probe",
        "--probe-script",
        file,
        ...(options.save ? ["--probe-save", files] : []),
        ...(options.open ?? []),
      ],
      { cwd: root, env, onEvent: options.onEvent },
    );
  };

  const signed = await run(
    "sign-in",
    async ({ click, until }) => {
      if (!window.ph.renown.user) {
        await click("button", "Open Account");
        await click("span", "Connect");
        // The page loads again with the documents of the account.
        await until(() => false, "account", 60000);
      }
      return window.ph.renown.user.address;
    },
    {
      // The system browser of the person.
      onEvent: async ({ opened }) => {
        assert((await fetch(opened)).ok);
      },
    },
  );
  const [page, ...more] = list(signed.events, "opened").map((x) => new URL(x));
  assert.deepEqual(more, []);
  assert.equal(page.origin + page.pathname, renown.url + "/console");
  assert.equal(page.searchParams.get("app"), signed.report.did);
  assert.equal(signed.report.result, renown.wallet.address);

  const text = "Field notes\nSamples #1, #3\n";
  const work = await run(
    "work",
    async (tools, text) => {
      const { click, count, enter, fill, find, pause, until } = tools;
      const account = window.ph.renown.user?.address;
      const create = async (name, type) => {
        await click("button", "Create New Document");
        await fill('input[placeholder="Document name"]', name);
        await click("p", "Select document type…");
        await click("p", type);
        await click("button", "Create");
      };
      const menu = async (name, action) => {
        const row = await until(
          () =>
            [...document.querySelectorAll("a,div")].findLast(
              (node) =>
                node.offsetParent &&
                node.textContent.includes(name) &&
                node.querySelector("button"),
            ),
          "row " + name,
        );
        const button = row.querySelector("button");
        button.dispatchEvent(
          new PointerEvent("pointerdown", { bubbles: true, button: 0 }),
        );
        button.click();
        const before = count("saved");
        await click("[role=menuitem]", action);
        await until(() => count("saved") > before, action + " " + name);
      };
      await click("button", "Create New Drive");
      await fill('input[placeholder="Drive name"]', "Research");
      await click("button", "Create new drive");
      await click("button", "Add new");
      await enter('input[placeholder="New Folder"]', "Expedition");
      await find("a", "Expedition");
      await create("Rainfall log", "Sprint");
      await fill('input[aria-label="New task"]', "Record first sample");
      await click("button", "Add task");
      const task = await find("span,p,label,li,div", "Record first sample");
      // A link in the document leaves the window through the browser.
      const link = document.createElement("a");
      link.href = "https://example.org/samples?set=1#first";
      link.textContent = "Samples";
      task.append(link);
      link.click();
      await until(() => count("opened"), "page in the browser");
      link.remove();

      await click("a", "Research");
      await menu("Expedition", "Download as zip");
      await click("a", "Expedition");
      await menu("Rainfall log", "Download");
      await click("a", "Research");
      await create("Samples", "Files");
      const input = await until(
        () => document.querySelector('input[aria-label="Add a file"]'),
        "file field",
      );
      const transfer = new DataTransfer();
      transfer.items.add(new File([text], "Blue Hill.txt"));
      input.files = transfer.files;
      input.dispatchEvent(new Event("change", { bubbles: true }));
      const before = count("saved");
      await click("button", "Download Blue Hill.txt");
      await until(() => count("saved") > before, "attachment");
      await pause(200);
      return { account };
    },
    { save: true },
    text,
  );
  assert.equal(work.report.result.account, renown.wallet.address);
  assert.equal(work.report.did, signed.report.did);
  assert.deepEqual(list(work.events, "opened"), [
    "https://example.org/samples?set=1#first",
  ]);
  assert.deepEqual(list(work.events, "message"), []);
  for (const name of readdirSync(files))
    renameSync(join(files, name), join(files, plain(name)));
  assert.deepEqual(readdirSync(files).sort(), [
    "Blue Hill.txt",
    "Expedition.zip",
    "Rainfall log.sprint.phd",
  ]);
  assert.equal(readFileSync(join(files, "Blue Hill.txt"), "utf8"), text);

  // The native workspace writes the same kind of file.
  invoke(bin("ph-desktop"), [
    "--smoke-export",
    files,
    "--smoke-test",
    join(target, "native-export.png"),
  ]);
  const archives = ["Rainfall log.sprint.phd", "Desktop beta.sprint.phd"];
  const imported = await run(
    "import",
    async ({ click, fill, find, until }, archives) => {
      await click("button", "Create New Drive");
      await fill('input[placeholder="Drive name"]', "Copies");
      await click("button", "Create new drive");
      const zone = await find("button", "Create New Document");
      const transfer = new DataTransfer();
      for (const { name, data } of archives) {
        const bytes = Uint8Array.from(atob(data), (c) => c.charCodeAt(0));
        transfer.items.add(new File([bytes], name));
      }
      zone.dispatchEvent(
        new DragEvent("drop", { bubbles: true, dataTransfer: transfer }),
      );
      const { read } = window.ph.reactorClient;
      return until(async () => {
        const { results } = await read.find({ type: "lab/sprint" });
        // A document is listed before all its operations are applied.
        const found = results.flatMap((doc) => {
          const task = doc.state.global?.tasks?.at(-1);
          return task ? [[doc.header.name, task.title]] : [];
        });
        return found.length === archives.length && found;
      }, "imported documents");
    },
    { profile: "copies" },
    archives.map((name) => ({
      name,
      data: readFileSync(join(files, name)).toString("base64"),
    })),
  );
  const log = readFileSync(join(root, "account/logs/desktop.log"), "utf8");
  assert.match(log, /Switchboard listening/);
  for (const secret of ["Rainfall", "first sample", "Blue Hill", "eyJ"])
    assert(!log.includes(secret), secret);
  assert.deepEqual(imported.report.result.sort(), [
    ["Desktop beta", "Verify the release build"],
    ["Rainfall log", "Record first sample"],
  ]);
  console.log(
    "PASS  Renown sign-in through the system browser that survives a restart, a link in a document, saved exports, and imports in a new profile",
  );
  await verifyOpenedFiles(run, files, archives);
}

// The system starts the app with a document, or sends it to the open window.
async function verifyOpenedFiles(run, files, [cold, warm]) {
  const options = { profile: "opened" };
  await run(
    "drive",
    async ({ click, fill, find }) => {
      await click("button", "Create New Drive");
      await fill('input[placeholder="Drive name"]', "Opened");
      await click("button", "Create new drive");
      await find("button", "Create New Document");
    },
    options,
  );
  const notes = join(files, "notes.txt");
  writeFileSync(notes, "Not a document");
  const last = join(files, "From the system.sprint.phd");
  copyFileSync(join(files, warm), last);
  const opened = await run(
    "open",
    async ({ click, find, until }, cold, last) => {
      const { read } = window.ph.reactorClient;
      const imported = async (count) => {
        // The label depends on whether the drive already has the document.
        const button = await until(
          () =>
            [...document.querySelectorAll("button")].find((node) =>
              ["Import", "Rename and import"].includes(node.textContent.trim()),
            ),
          "import of document " + count,
        );
        await until(() => !button.disabled, "a checked document");
        button.click();
        await until(async () => {
          const { results } = await read.find({ type: "lab/sprint" });
          return results.length === count;
        }, count + " documents");
      };
      await find("span", cold);
      await imported(1);
      // Tell the test to start the second program.
      await window.phDesktop.openExternal("https://example.org/next");
      await imported(2);
      if (!last) return;
      window.ipc.postMessage(JSON.stringify({ finder: last }));
      await imported(3);
    },
    {
      ...options,
      open: [join(files, cold), notes],
      onEvent: async (event) => {
        if (!event.opened) return;
        const second = await promisify(execFile)(
          bin("ph-window"),
          [
            "--connect",
            site,
            "--data-dir",
            join(root, options.profile),
            "--probe",
            warm,
          ],
          { cwd: files, env, timeout: 60000 },
        );
        assert.deepEqual(second, { stdout: "", stderr: "" });
      },
    },
    cold,
    mac ? last : undefined,
  );
  assert.deepEqual(list(opened.events, "document"), [
    cold,
    warm,
    ...(mac ? ["From the system.sprint.phd"] : []),
  ]);
  assert.deepEqual(list(opened.events, "message"), [
    "notes.txt is not a Powerhouse document. Open a .phd or .phdm file",
  ]);
  console.log(
    `PASS  Documents that open at the start, through a second start${mac ? " and through an event of the system" : ""}, and a refused file`,
  );
}

async function verifyHost() {
  const common = [
    "dev",
    host,
    ...control,
    "--port",
    "0",
    ...prebuilt,
    "--app",
    app,
  ];
  const metadata = join(root, "hosts/desktop/app.json");
  mkdirSync(join(root, "hosts/desktop"), { recursive: true });
  const definition = {
    identifier: "org.example.rehearsal",
    productName: "Rehearsal",
    icon: resolve("crates/ph-desktop/assets/powerhouse.svg"),
    window: JSON.parse(readFileSync(windowConfig)),
  };
  writeFileSync(metadata, JSON.stringify({ ...definition, signIn: true }));
  assert.throws(() => ph(...common, "--check"), /desktop sign-in/);
  writeFileSync(metadata, JSON.stringify(definition));
  const start = [...common, "--probe", ...capture];
  const lines = invoke(bin("ph-rs"), start, slowly)
    .trim()
    .split("\n")
    .map((x) => JSON.parse(x));
  const [summary, report] = lines;
  assert.equal(summary.record.verb, "dev");
  assert.equal(summary.record.kind, "compound");
  assert.equal(report.ready, true);
  assert.equal(summary.url, report.origin);
  assert.deepEqual(ph("ps", ...control), {});
  await assert.rejects(fetch(report.origin + "/health"));
  const server = spawn(bin("ph-rs"), common, {
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  const done = once(server, "exit");
  let stderr = "";
  server.stderr.on("data", (chunk) => (stderr += chunk));
  const timeout = setTimeout(() => server.kill("SIGTERM"), 120000);
  try {
    const output = createInterface({ input: server.stdout });
    const [line] = await Promise.race([
      once(output, "line"),
      done.then(() => {
        throw Error("desktop host stopped early " + stderr);
      }),
    ]);
    const { url, record } = JSON.parse(line);
    assert.equal(record.verb, "dev");
    assert.equal(ph("ps", ...control).desktop.status, "live");
    assert((await fetch(url + "/ready")).ok);
    ph("stop", "desktop", ...control);
    const [status] = await done;
    assert.equal(status, 0, stderr);
    assert.deepEqual(ph("ps", ...control), {});
    await assert.rejects(fetch(url + "/health"));
  } finally {
    clearTimeout(timeout);
    if (server.exitCode === null && server.signalCode === null)
      server.kill("SIGTERM");
    await done;
  }
  console.log(
    "PASS  Original desktop host export, app.json, live Switchboard, v2 dev record and coordinated stop",
  );
}

async function installer() {
  assert(mac, "Use macOS for this installer check");
  const packager = join(target, "packaging/bin/cargo-packager");
  if (!env.PH_CARGO_PACKAGER && existsSync(packager))
    env.PH_CARGO_PACKAGER = packager;
  // Compile the worker of the site too. This check runs alone, and files of
  // other sources in target/browser give a page that never becomes ready.
  const steps = [
    "run",
    host,
    "build",
    ...control,
    "--app",
    app,
    "--debug",
    "--locked",
    "-o",
    join(root, "bundle"),
  ];
  const build = JSON.parse(
    invoke(bin("ph-rs"), steps, { timeout: 30 * 60 * 1000 }),
  );
  assert.deepEqual(Object.keys(build.application.resources).sort(), [
    "connect.zip",
    "services.json",
    "window.json",
  ]);
  const [installed] = build.artifacts;
  // Each app has its own program, so that two of them can be installed.
  const programName = build.application.identifier
    .toLowerCase()
    .replaceAll(".", "-");
  invoke("/usr/bin/codesign", ["--verify", "--deep", "--strict", installed]);
  const program = join(installed, "Contents/MacOS", programName);
  await verifyProfile(program, []);
  const settings = join(installed, "Contents/Resources/services.json");
  const service = JSON.parse(readFileSync(settings, "utf8"));
  assert.equal(service.node.dataDir, "switchboard");
  assert.equal(service.server.port, 0);
  appendFileSync(settings, "\n");
  assert.throws(
    () => fresh(program, flags),
    /installed asset changed: services.json/,
  );
  console.log(
    "PASS  Signed local installation, no Node on PATH, verified resources and changed service refusal",
  );
}
try {
  mkdirSync(target, { recursive: true });
  if (packaged) await installer();
  else {
    // The window finds the key worker of a site below a base path.
    const config = readFileSync(join(app, "powerhouse.config.json"));
    const settings = JSON.parse(config);
    const renown = await startRenown(() => {
      const port = readFileSync(join(root, "account/port"), "utf8").trim();
      return `http://127.0.0.1:${port}/graphql/renown`;
    });
    settings.connect.renown = {
      url: renown.url,
      switchboardUrl: "${origin}/graphql/renown",
      chainId: 1,
      networkId: "eip155",
    };
    settings.rustRenown = { offlineSeconds: 3600 };
    settings.connect.app = { ...settings.connect.app, basePath: "/notes" };
    const file = join(root, "site.json");
    writeFileSync(file, JSON.stringify(settings));
    const from = ["--settings", file, ...prebuilt, "--output", site];
    invoke(bin("ph-rs"), ["connect", "build", app, ...from], slowly);
    try {
      await verifyProfile(bin("ph-window"), [
        "--connect",
        site,
        "--window",
        windowConfig,
      ]);
      await verifySecondStart();
      await verifyLostStore();
      await verifyConnect(renown, {
        node: {
          renownDirectory: { chainId: 1, accounts: [renown.wallet.address] },
        },
      });
    } finally {
      renown.server.closeAllConnections();
      renown.server.close();
    }
    await verifyHost();
  }
} finally {
  rmSync(root, { recursive: true, force: true });
}
