// Checks of the installed shell. Use only disposable app data, signing keys and
// update metadata. No publishing, external update checks or production keys.
// macOS builds app bundles and installs an update. With --release the two apps
// of the update check are release builds.
// Windows and Linux install and remove the apps, also for all users, and need
// --install, which says that this computer is a disposable one. --format selects
// another installer than the default one. The check of an installed update runs
// only on macOS.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import {
  createHash,
  createPublicKey,
  verify as verifySignature,
} from "node:crypto";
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
import { parseArgs } from "node:util";
import { solidPng } from "@powerhousedao/desktop";
import {
  associations,
  install,
  profile,
  registry,
  shortcuts,
} from "./installation.mjs";

const { values } = parseArgs({
  options: {
    install: { type: "boolean" },
    format: { type: "string" },
    release: { type: "boolean" },
  },
});
const mac = process.platform === "darwin";
const windows = process.platform === "win32";
const format = values.format ?? (mac ? "app" : windows ? "nsis" : "deb");
assert(
  mac || values.install,
  "This test installs apps. On a disposable computer, add --install.",
);
assert.equal(mac, format === "app", "Choose an installer of this system");
assert(
  process.env.PH_TS_SOURCE,
  "Provide PH_TS_SOURCE for the original host export fixture",
);
// Tauri refuses to locate its resources when the executable path contains
// a symlink. macOS temporary directories live under one (/var).
const root = realpathSync.native(mkdtempSync(join(tmpdir(), "ph-shell-test-")));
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
    timeout: 60 * 60 * 1000,
    env,
    stdio: ["ignore", "pipe", "inherit"],
    ...options,
  });
const { release } = values;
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
const removals = new Set();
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
  {
    id = name,
    product = "Sample Notes",
    port,
    signIn = false,
    updates,
    sign = false,
    vars = {},
    errors = "inherit",
  } = {},
) {
  const output = join(root, name);
  port ??= await freePort();
  const data = {
    productName: product,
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
      "target/debug/ph-rs" + (windows ? ".exe" : ""),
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
        "--format",
        format,
        "--port",
        String(port),
        "-o",
        output,
        ...(sign ? ["--sign-updates"] : []),
      ],
      { env: { ...env, ...vars }, stdio: ["ignore", "pipe", errors] },
    ),
  );
  assert.deepEqual(readdirSync(host).sort(), ["app.json", "icon.png"]);
  assert.equal(result.version, version);
  assert.equal(result.shell.connectPort, port);
  assert.equal(result.shell.signIn, signIn);
  assert.equal(result.shell.updater, !!updates);
  assert.equal(result.shell.signed, sign);
  const installed = join(output, result.shell.installer);
  if (!mac) {
    if (!updates)
      await installedJourney(output, installed, {
        ...{ product, signIn, identifier: data.identifier },
        binary: result.shell.binary,
      });
    return { output, receipt: result.shell };
  }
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
/** Install the app, use it as its user does, remove it and look at the rest. */
async function installedJourney(output, file, options) {
  const { product, signIn, identifier, binary } = options;
  const home = join(root, "home");
  mkdirSync(home, { recursive: true });
  const documents = profile(identifier, home, true);
  assert(!existsSync(documents), documents + " exists already");
  const kinds = { phd: identifier + ".phd" };
  if (windows) associations.gone(kinds);
  const app = await install(file, { format, product, binary, home });
  const remove = async () => {
    removals.delete(remove);
    await app.remove();
  };
  removals.add(remove);
  if (windows) assert(shortcuts(product).length > 0);
  if (format === "nsis") associations.check(kinds, app.program);
  // This installer is for all users.
  const everybody = "HKLM\\Software\\Classes\\.phd";
  if (format === "wix") assert(registry.exists(everybody));
  if (format === "deb") {
    // The node of the system, or of another app, stays what it was.
    assert.throws(() => run("dpkg", ["--search", "/usr/bin/ph-stack"]));
    assert.match(
      run("cat", [`/usr/share/mime/packages/${identifier}.xml`]),
      /pattern="\*\.phd"/,
    );
  }
  const place = join(root, "installed.json");
  write(place, { ...app, home: signIn ? undefined : home });
  await journey("tauri.mjs", output, place);
  await remove();
  assert.deepEqual(shortcuts(product), []);
  if (windows) associations.gone(kinds);
  if (format === "wix") assert(!registry.exists(everybody));
  if (!signIn) {
    assert(readdirSync(documents, { recursive: true }).length > 0);
    console.log("PASS the documents of the user stay after the removal");
    rmSync(documents, { recursive: true, force: true, maxRetries: 20 });
  }
}
async function signedFiles(output, receipt, key) {
  const system = mac ? "darwin" : windows ? "windows" : "linux";
  assert.match(receipt.feed, new RegExp(`^latest-${system}-.*\\.json$`));
  const feed = read(join(output, "updates", receipt.feed));
  assert.equal(feed.version, version);
  const releases = Object.values(feed.platforms);
  assert(releases.length > 0);
  for (const item of releases) {
    assert(item.url.startsWith("https://updates.invalid/releases/sample/"));
    const name = decodeURIComponent(item.url.split("/").at(-1));
    const file = join(output, "updates", name);
    assert(verifies(readFileSync(file), item.signature, key), name);
  }
  assert(
    !readFileSync(join(output, "release.json"), "utf8").includes(
      readFileSync(key, "utf8").trim(),
    ),
  );
}
/** The check of the updater: a minisign signature over the BLAKE2b digest. */
function verifies(data, signature, key) {
  const lines = (text) =>
    Buffer.from(text.trim(), "base64").toString("utf8").split("\n");
  const open = Buffer.from(
    lines(readFileSync(key + ".pub", "utf8"))[1],
    "base64",
  );
  const signed = Buffer.from(lines(signature)[1], "base64");
  assert.equal(signed.subarray(0, 2).toString(), "ED");
  assert.deepEqual(signed.subarray(2, 10), open.subarray(2, 10));
  // The header of an Ed25519 key in DER.
  const der = Buffer.from("302a300506032b6570032100", "hex");
  return verifySignature(
    null,
    createHash("blake2b512").update(data).digest(),
    createPublicKey({
      key: Buffer.concat([der, open.subarray(10)]),
      format: "der",
      type: "spki",
    }),
    signed.subarray(10),
  );
}
try {
  mkdirSync(host, { recursive: true });
  write(join(source, "package.json"), { name: "my-project", version });
  writeFileSync(join(host, "icon.png"), solidPng(1024, [39, 87, 72, 255]));
  await build("signedin", { product: "Sample Accounts", signIn: true });
  await build("guest");
  const key = join(root, "test.key");
  const tauri = "node_modules/@tauri-apps/cli/tauri.js";
  run(process.execPath, [tauri, "signer", "generate", "--ci", "-w", key], {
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
      ...(mac ? { APPLE_SIGNING_IDENTITY: "-" } : {}),
      // The feed of this test has a certificate that no authority signed.
      TAURI_CONFIG: JSON.stringify({
        plugins: { updater: { dangerousAcceptInvalidCerts: true } },
      }),
    },
  };
  const older = mac && (await build("older", signed));
  version = "2.4.0";
  write(join(source, "package.json"), { name: "my-project", version });
  if (format === "wix") {
    const refused = build("newer", { ...signed, errors: "pipe" });
    await assert.rejects(
      refused,
      /updates of the Powerhouse shell have no MSI/,
    );
    console.log("PASS refused a signed update as an MSI");
  } else {
    const { output, receipt } = await build("newer", signed);
    await signedFiles(output, receipt, key);
    await Promise.all(journeys);
    if (mac)
      await journey("tauri-update.mjs", older.output, output, String(feedPort));
    console.log(
      "PASS generated a local signed update, app archive and platform feed",
    );
  }
} finally {
  await Promise.allSettled(journeys);
  for (const remove of [...removals])
    await remove().catch((error) => console.error(error));
  rmSync(root, { recursive: true, force: true, maxRetries: 20 });
}
