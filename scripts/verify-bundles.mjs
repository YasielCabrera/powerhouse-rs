// Run with the platform installer tooling installed. Use app bundles from a
// clean working directory, and launch package code with no Node on PATH.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  mkdtempSync,
  readFileSync,
  writeFileSync,
  appendFileSync,
  mkdirSync,
  readdirSync,
  rmSync,
  statSync,
  copyFileSync,
  existsSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const debian = process.platform === "linux";
assert(
  debian || process.platform === "darwin",
  "The native installer tests use macOS app bundles or Debian archives.",
);
const verify = resolve("target/verification");
const root = mkdtempSync(join(tmpdir(), "ph-bundle-"));
const env = { ...process.env, CARGO_TARGET_DIR: resolve("target") };
// A certificate of this computer must not become a part of the test.
for (const key of Object.keys(env))
  if (/^APPLE_|^PH_WINDOWS_SIGN/.test(key)) delete env[key];
if (!env.PH_CARGO_PACKAGER) {
  const local = join(verify, "packaging/bin/cargo-packager");
  if (statSync(local, { throwIfNoEntry: false })) env.PH_CARGO_PACKAGER = local;
}
const invoke = (bin, args, other = {}) =>
  execFileSync(bin, args, {
    env,
    encoding: "utf8",
    timeout: 600000,
    stdio: ["ignore", "pipe", "inherit"],
    ...other,
  });
const ph = (...args) => JSON.parse(invoke(resolve("target/debug/ph-rs"), args));
const run = (bin, ...args) =>
  invoke(bin, args, {
    cwd: root,
    env: {
      PATH: "/usr/bin:/bin",
      HOME: root,
      TMPDIR: root,
      ...(debian &&
        Object.fromEntries(
          [
            "DISPLAY",
            "XAUTHORITY",
            "DBUS_SESSION_BUS_ADDRESS",
            "XDG_RUNTIME_DIR",
            "WAYLAND_DISPLAY",
            "GDK_BACKEND",
            "LIBGL_ALWAYS_SOFTWARE",
          ]
            .filter((k) => process.env[k])
            .map((k) => [k, process.env[k]]),
        )),
    },
    timeout: 90000,
  });
function notices(directory, ...packages) {
  const read = (name) => readFileSync(join(directory, name), "utf8");
  assert.match(read("powerhouse-LICENSE"), /GNU AFFERO GENERAL PUBLIC LICENSE/);
  const list = read("THIRD-PARTY-LICENSES.txt");
  for (const name of ["ph-model", "serde", ...packages])
    assert.match(list, new RegExp(`^${name} \\S+: `, "m"));
}
function bundle(project, directory, binary, ...args) {
  const result = ph(
    "bundle",
    project,
    "--debug",
    "--locked",
    "-o",
    join(root, directory),
    ...args,
  );
  assert.equal(result.artifacts.length, 1);
  const [app] = result.artifacts;
  if (debian) {
    const stage = join(root, directory, "unpacked");
    const depends = invoke("dpkg-deb", ["--field", app, "Depends"]);
    assert.match(depends, /libc6/);
    assert.match(depends, /libxkbcommon/);
    if (binary === "ph-desktop") assert.match(depends, /libwebkit2gtk-4\.1/);
    invoke("dpkg-deb", ["--extract", app, stage]);
    const name = join(stage, "usr/bin", binary);
    assert(statSync(name).size > 1e6);
    notices(join(stage, "usr/lib", binary), "egui");
    return name;
  }
  invoke("/usr/bin/codesign", ["--verify", "--deep", "--strict", app]);
  invoke("/usr/bin/plutil", ["-lint", join(app, "Contents/Info.plist")]);
  const name = join(app, "Contents/MacOS", binary);
  assert(statSync(name).size > 1e6);
  notices(join(app, "Contents/Resources"), "egui");
  return name;
}
try {
  mkdirSync(verify, { recursive: true });
  invoke("cargo", ["build", "--locked", "-p", "ph-cli"]);
  const wasm = [
    "build",
    "--locked",
    "--release",
    "--target",
    "wasm32-unknown-unknown",
    "--no-default-features",
  ];
  invoke("cargo", [...wasm, "-p", "ledger", "-p", "ph-tracker"]);
  invoke("cargo", [...wasm, "-p", "ph-system-models", "--examples"]);
  const tracker = bundle("crates/ph-tracker", "tracker", "tracker");
  invoke(process.execPath, ["interop/tracker.mjs", tracker], {
    stdio: "inherit",
  });
  // Read the declaration of the installer. Do not start this app, because the
  // system could then use it for the documents of this computer.
  const kinds = join(root, "files.json");
  writeFileSync(
    kinds,
    JSON.stringify([{ ext: ["phd", "phdm"], name: "Field Note" }]),
  );
  const associated = bundle(
    "crates/ph-tracker",
    "associated",
    "tracker",
    "--identifier",
    "org.example.associated",
    "--file-associations",
    kinds,
  );
  const mime = "application/vnd.powerhouse.document+zip";
  if (debian) {
    const usr = join(associated, "../..");
    const [entry] = readdirSync(join(usr, "share/applications"));
    const desktop = readFileSync(join(usr, "share/applications", entry));
    assert.match(String(desktop), /^Exec=.*%F$/m);
    assert(String(desktop).includes("MimeType=" + mime));
    const types = join(usr, "share/mime/packages/org.example.associated.xml");
    assert.match(readFileSync(types, "utf8"), /pattern="\*\.phdm"/);
  } else {
    const types = invoke("/usr/bin/plutil", [
      "-extract",
      "CFBundleDocumentTypes",
      "json",
      "-o",
      "-",
      join(associated, "../../Info.plist"),
    ]);
    assert.deepEqual(JSON.parse(types), [
      {
        CFBundleTypeExtensions: ["phd", "phdm"],
        CFBundleTypeName: "Field Note",
        CFBundleTypeRole: "Editor",
      },
    ]);
  }
  console.log("PASS  File associations in the installer");
  const project = join(root, "source");
  mkdirSync(project);
  copyFileSync("interop/sprint.ts", join(project, "sprint.ts"));
  copyFileSync(
    "crates/ph-desktop/tests/editor.tsx",
    join(project, "editor.tsx"),
  );
  const recipe = join(project, "recipe.json");
  writeFileSync(
    recipe,
    JSON.stringify({
      models: [{ entry: "sprint.ts", export: "Sprint" }],
      extensions: [
        {
          kind: "editor",
          entry: "editor.tsx",
          export: "SprintEditor",
          options: { documentTypes: ["lab/sprint"], readDrive: true },
        },
        {
          kind: "editor",
          entry: "editor.tsx",
          export: "FilesEditor",
          options: { documentTypes: ["lab/files"], attachments: true },
        },
      ],
    }),
  );
  const approved = ph(
    "package",
    "import",
    project,
    join(root, "studio"),
    "--name",
    "@studio/planning",
    "--standalone",
    "--recipe",
    recipe,
  );
  const options = [
    "--name",
    "Planning Studio",
    "--identifier",
    "dev.powerhouse.rehearsal",
    "--package",
    approved.manifest,
    "--node-runtime",
    process.execPath,
    ...(process.env.PH_NODE_LICENSE
      ? ["--node-license", process.env.PH_NODE_LICENSE]
      : []),
  ];
  const studio = bundle(
    "crates/ph-desktop",
    "product",
    "ph-desktop",
    ...options,
  );
  let hardened;
  if (!debian) {
    // A certificate that does not work leaves nothing behind.
    env.APPLE_SIGNING_IDENTITY = "Certificate that nobody has";
    assert.throws(() => bundle("crates/ph-desktop", "refused", "ph-desktop"));
    assert(!existsSync(join(root, "refused")));
    // Without a certificate, but with the steps and options of a real one.
    env.APPLE_SIGNING_IDENTITY = "-";
    hardened = bundle(
      "crates/ph-desktop",
      "hardened",
      "ph-desktop",
      ...options,
    );
    delete env.APPLE_SIGNING_IDENTITY;
    const shown = (...args) =>
      invoke("/bin/sh", ["-c", 'codesign "$@" 2>&1', "sh", "-d", ...args]);
    const node = join(hardened, "../../Resources/powerhouse-node");
    for (const name of [hardened, node])
      assert.match(shown("-v", name), /flags=.*runtime/);
    const rights = ["--entitlements", "-", "--xml"];
    assert.match(shown(...rights, node), /cs\.allow-jit/);
    assert.doesNotMatch(shown(...rights, hardened), /com\.apple\.security/);
  }
  rmSync(project, { recursive: true, force: true });
  rmSync(join(root, "studio"), { recursive: true, force: true });
  const data = join(root, "workspace");
  const capture = join(verify, "installed-desktop.png");
  const launch = () => run(studio, "--smoke-test", capture, "--data-dir", data);
  launch();
  assert(statSync(capture).size > 10000);
  launch();
  if (hardened) {
    const other = join(root, "hardened-workspace");
    run(hardened, "--smoke-test", capture, "--data-dir", other);
    console.log("PASS  Hardened runtime for the app and for embedded Node");
  }
  const receipt = JSON.parse(
    readFileSync(join(root, "product/release.json"), "utf8"),
  );
  const [entry] = receipt.packages;
  assert.equal(entry.digest, approved.digest);
  const manifest = join(data, "installed", entry.sha256, "powerhouse.json");
  const file = JSON.parse(readFileSync(manifest, "utf8")).extensions[0].path;
  appendFileSync(
    join(data, "installed", entry.sha256, file),
    "\n/* changed */\n",
  );
  assert.throws(
    () =>
      invoke(studio, ["--data-dir", data, "--smoke-test", capture], {
        cwd: root,
        stdio: "pipe",
        timeout: 60000,
      }),
    /digest mismatch/,
  );
  console.log(
    "PASS  %s, native sync, embedded Node, React, code-first TypeScript model, streamed attachments, second launch and changed package refusal",
    debian ? "Debian archives" : "Signed local app bundles",
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
