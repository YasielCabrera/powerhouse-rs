// Installed macOS checks. Use only disposable app data, signing keys and
// update metadata. No publishing, external update checks or production keys.
// With --release the two apps of the update check are release builds.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import {
  mkdtempSync,
  mkdirSync,
  readFileSync,
  writeFileSync,
  rmSync,
  readdirSync,
  existsSync,
  realpathSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { solidPng } from "@powerhousedao/desktop";

assert.equal(process.platform, "darwin", "Run this installer test on macOS");
assert(
  process.env.PH_TS_SOURCE,
  "Provide PH_TS_SOURCE for the original host export fixture",
);
// Tauri refuses to locate its resources when the executable path contains
// a symlink. macOS temporary directories live under one (/var).
const root = realpathSync(mkdtempSync(join(tmpdir(), "ph-shell-test-")));
const source = join(root, "project");
const host = join(source, "hosts/desktop");
const write = (file, data) => writeFileSync(file, JSON.stringify(data));
const read = (file) => JSON.parse(readFileSync(file));
const env = {
  ...process.env,
  CARGO_TARGET_DIR: resolve("target"),
  CARGO_INCREMENTAL: "0",
  CARGO_PROFILE_DEV_DEBUG: "0",
};
for (const key of Object.keys(env))
  if (
    /^(?:TAURI_SIGNING|APPLE_|PH_DESKTOP_|PH_WIN_|PH_USER_DATA|PH_RUN_)/.test(
      key,
    )
  )
    delete env[key];
env.PH_TAURI_TARGET_DIR ??= join(root, "compiled");
const run = (file, args, options = {}) =>
  execFileSync(file, args, {
    encoding: "utf8",
    timeout: 15 * 60 * 1000,
    env,
    stdio: ["ignore", "pipe", "inherit"],
    ...options,
  });
const release = process.argv.includes("--release");
const project = join(
  env.PH_TS_SOURCE,
  "apps/reactor-monitor/src/lib/__fixtures__/host-export/desktop.json",
);
let version = "2.3.9";
const ports = new Set();
async function freePort() {
  const handle = createServer();
  handle.listen(0, "127.0.0.1");
  await once(handle, "listening");
  const port = handle.address().port;
  await new Promise((r) => handle.close(r));
  if (ports.has(port)) return freePort();
  ports.add(port);
  return port;
}
const journeys = [];
async function journey(file, ...args) {
  const child = spawn(process.execPath, ["interop/" + file, ...args], {
    env,
    stdio: "inherit",
  });
  const [code] = await once(child, "exit");
  if (code !== 0) throw Error("Installed app failed " + args[0]);
}
async function build(
  name,
  { id = name, port, signIn = false, updates, sign = false, vars = {} } = {},
) {
  const output = join(root, name);
  port ??= await freePort();
  const data = {
    productName: "Sample Notes",
    identifier: "dev.powerhouse.test." + id,
    icon: "icon.png",
    loading: {
      message: "Opening your notebook…",
      background: "#fdfcf8",
      color: "#17241f",
      accent: "#197159",
    },
    background: {
      layers: [
        {
          src: { light: "icon.png", dark: "icon.png" },
          width: 210,
          height: 210,
          position: { right: 0, bottom: 0 },
        },
      ],
    },
    window: {
      title: "Sample Notes",
      width: 1152,
      height: 740,
      minWidth: 760,
      resizable: true,
    },
    fileAssociations: [
      {
        ext: ["phd"],
        name: "Powerhouse Document",
        mimeType: "application/x-powerhouse",
      },
    ],
    signIn,
    updates,
  };
  write(join(host, "app.json"), data);
  const result = JSON.parse(
    run(
      "target/debug/ph-rs",
      [
        "run",
        project,
        "build",
        "--project",
        source,
        "--app",
        "examples/field-notes",
        ...(release && updates ? [] : ["--debug"]),
        "--no-build",
        "--locked",
        "--tauri",
        "--port",
        String(port),
        "-o",
        output,
        ...(sign ? ["--sign-updates"] : []),
      ],
      { env: { ...env, ...vars } },
    ),
  );
  assert.deepEqual(readdirSync(host).sort(), ["app.json", "icon.png"]);
  assert.equal(result.version, version);
  assert.equal(result.shell.connectPort, port);
  assert.equal(result.shell.signIn, signIn);
  assert.equal(result.shell.updater, !!updates);
  assert.equal(result.shell.signed, sign);
  const installed = join(output, result.shell.installer);
  if (vars.APPLE_SIGNING_IDENTITY) {
    assert.deepEqual(result.signature, { identity: "-", notarized: false });
    const programs = join(installed, "Contents/MacOS");
    for (const name of readdirSync(programs))
      assert.match(
        run("/bin/sh", ["-c", 'codesign -dv "$0" 2>&1', join(programs, name)]),
        /flags=.*runtime/,
      );
  }
  const plist = JSON.parse(
    run("/usr/bin/plutil", [
      "-convert",
      "json",
      "-o",
      "-",
      join(installed, "Contents/Info.plist"),
    ]),
  );
  assert.equal(plist.CFBundleIdentifier, data.identifier);
  assert.equal(plist.CFBundleShortVersionString, version);
  assert.deepEqual(plist.CFBundleDocumentTypes[0].CFBundleTypeExtensions, [
    "phd",
  ]);
  // Exercise this installation while the next one builds. Each has its own
  // port, profile and installed files.
  if (!updates) {
    const pending = journey("tauri.mjs", output);
    pending.catch(() => {});
    journeys.push(pending);
  }
  return { output, receipt: result.shell };
}
try {
  mkdirSync(host, { recursive: true });
  write(join(source, "package.json"), { name: "my-project", version });
  writeFileSync(join(host, "icon.png"), solidPng(1024, [39, 87, 72, 255]));
  await build("signedin", { signIn: true });
  await build("guest");
  const key = join(root, "test.key");
  run("node_modules/.bin/tauri", ["signer", "generate", "--ci", "-w", key], {
    stdio: "ignore",
  });
  const feedPort = await freePort();
  const updates = {
    pubkey: readFileSync(key + ".pub", "utf8").trim(),
    endpoints: [
      `https://127.0.0.1:${feedPort}/latest-{{target}}-{{arch}}.json`,
    ],
  };
  const signed = {
    id: "updater",
    port: await freePort(),
    updates,
    sign: true,
    vars: {
      TAURI_SIGNING_PRIVATE_KEY: readFileSync(key, "utf8").trim(),
      TAURI_SIGNING_PRIVATE_KEY_PASSWORD: "",
      PH_DESKTOP_RELEASE_URL: "https://updates.invalid/releases/sample",
      // The steps of a signed release, without a certificate from Apple.
      APPLE_SIGNING_IDENTITY: "-",
      // The feed of this test has a certificate that no authority signed.
      TAURI_CONFIG: JSON.stringify({
        plugins: { updater: { dangerousAcceptInvalidCerts: true } },
      }),
    },
  };
  const older = await build("older", signed);
  version = "2.4.0";
  write(join(source, "package.json"), { name: "my-project", version });
  const { output, receipt } = await build("newer", signed);
  assert.match(receipt.feed, /^latest-darwin-.*\.json$/);
  const feed = read(join(output, "updates", receipt.feed));
  assert.equal(feed.version, version);
  const releases = Object.values(feed.platforms);
  assert(releases.length > 0);
  for (const item of releases) {
    assert(
      item.signature &&
        item.url.startsWith("https://updates.invalid/releases/sample/"),
    );
    assert(
      existsSync(
        join(output, "updates", decodeURIComponent(item.url.split("/").at(-1))),
      ),
    );
  }
  assert(
    !readFileSync(join(output, "release.json"), "utf8").includes(
      readFileSync(key, "utf8").trim(),
    ),
  );
  await Promise.all(journeys);
  await journey("tauri-update.mjs", older.output, output, String(feedPort));
  console.log(
    "PASS generated a local signed update, app archive and platform feed",
  );
} finally {
  await Promise.allSettled(journeys);
  rmSync(root, { recursive: true, force: true });
}
