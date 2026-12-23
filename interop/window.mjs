// A real OS WebView. Keep the test profile outside the project, and stop
// services by closing the window or the host's lease, never by signalling
// an arbitrary process from a control file.
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:net";
import { execFileSync, spawn } from "node:child_process";
import {
  mkdtempSync,
  readFileSync,
  writeFileSync,
  rmSync,
  statSync,
  existsSync,
  appendFileSync,
  mkdirSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { createInterface } from "node:readline";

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
    assert.throws(() => run("--probe-read", first.id), /127\.0\.0\.1:/);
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

async function verifyHost() {
  const common = [
    "dev",
    host,
    ...control,
    "--port",
    "0",
    "--no-build",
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
  const lines = invoke(bin("ph-rs"), [...common, "--probe", ...capture])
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
  const build = ph(
    "build",
    host,
    ...control,
    "--app",
    app,
    "--debug",
    "--locked",
    "--no-build",
    "-o",
    join(root, "bundle"),
  );
  assert.deepEqual(Object.keys(build.application.resources).sort(), [
    "connect.zip",
    "services.json",
    "window.json",
  ]);
  const [installed] = build.artifacts;
  invoke("/usr/bin/codesign", ["--verify", "--deep", "--strict", installed]);
  const program = join(installed, "Contents/MacOS/ph-window");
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
    settings.connect.app = { ...settings.connect.app, basePath: "/notes" };
    const file = join(root, "site.json");
    writeFileSync(file, JSON.stringify(settings));
    const from = ["--settings", file, "--no-build", "--output", site];
    ph("connect", "build", app, ...from);
    await verifyProfile(bin("ph-window"), [
      "--connect",
      site,
      "--window",
      windowConfig,
    ]);
    await verifyHost();
  }
} finally {
  rmSync(root, { recursive: true, force: true });
}
