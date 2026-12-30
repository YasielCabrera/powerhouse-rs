// Run with the platform installer tooling installed. Use app bundles from a
// clean working directory, and launch package code with no Node on PATH.
// --format selects another installer than the default one of the platform.
// --install really installs and removes the apps. Without it the test unpacks a
// Debian archive, and it refuses a format that only an installation can check.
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
  realpathSync,
} from "node:fs";
import { createHash } from "node:crypto";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import {
  associations,
  install,
  plainEnvironment,
  profile,
  shortcuts,
} from "./installation.mjs";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const { values } = parseArgs({
  options: { install: { type: "boolean" }, format: { type: "string" } },
});
const mac = process.platform === "darwin";
const windows = process.platform === "win32";
const suffix = windows ? ".exe" : "";
const format = values.format ?? (mac ? "app" : windows ? "nsis" : "deb");
const unpack = format === "deb" && !values.install;
assert(
  values.install || unpack || format === "app",
  "This test installs apps. On a disposable computer, add --install.",
);
const verify = resolve("target/verification");
const root = realpathSync.native(mkdtempSync(join(tmpdir(), "ph-bundle-")));
const env = { ...process.env, CARGO_TARGET_DIR: resolve("target") };
// A certificate of this computer must not become a part of the test.
for (const key of Object.keys(env))
  if (/^APPLE_|^PH_WINDOWS_SIGN/.test(key)) delete env[key];
if (!env.PH_CARGO_PACKAGER) {
  const local = join(verify, "packaging/bin/cargo-packager" + suffix);
  if (statSync(local, { throwIfNoEntry: false })) env.PH_CARGO_PACKAGER = local;
}
const invoke = (bin, args, other = {}) =>
  execFileSync(bin, args, {
    env,
    encoding: "utf8",
    timeout: 60 * 60 * 1000,
    stdio: ["ignore", "pipe", "inherit"],
    ...other,
  });
const ph = (...args) =>
  JSON.parse(invoke(resolve("target/debug/ph-rs" + suffix), args));
const run = (bin, ...args) =>
  invoke(bin, args, {
    cwd: root,
    env: plainEnvironment(root),
    timeout: 180000,
  });
function notices(directory, ...packages) {
  const read = (name) => readFileSync(join(directory, name), "utf8");
  assert.match(read("powerhouse-LICENSE"), /GNU AFFERO GENERAL PUBLIC LICENSE/);
  const list = read("THIRD-PARTY-LICENSES.txt");
  for (const name of ["ph-model", "serde", ...packages])
    assert.match(list, new RegExp(`^${name} \\S+: `, "m"));
}
const removals = new Set();
async function bundle(project, directory, binary, product, ...args) {
  const result = ph(
    "bundle",
    project,
    "--debug",
    "--locked",
    "--format",
    format,
    "--name",
    product,
    "-o",
    join(root, directory),
    ...args,
  );
  assert.equal(result.artifacts.length, 1);
  const [file] = result.artifacts;
  if (format === "deb") {
    const depends = invoke("dpkg-deb", ["--field", file, "Depends"]);
    assert.match(depends, /libc6/);
    assert.match(depends, /libxkbcommon/);
    if (binary === "ph-desktop") assert.match(depends, /libwebkit2gtk-4\.1/);
  }
  const home = join(root, directory);
  if (unpack) {
    const usr = join(home, "unpacked/usr");
    invoke("dpkg-deb", ["--extract", file, join(usr, "..")]);
    const app = {
      program: join(usr, "bin", binary),
      files: join(usr, "lib", binary),
      remove: async () => {},
    };
    return tracked(app, file, product);
  }
  if (format === "app") {
    invoke("/usr/bin/codesign", ["--verify", "--deep", "--strict", file]);
    invoke("/usr/bin/plutil", ["-lint", join(file, "Contents/Info.plist")]);
  }
  return place(file, { product, binary, home });
}
async function place(file, options) {
  const { binary, product } = options;
  const app = await install(file, { ...options, format, folder: binary });
  if (windows) assert(shortcuts(product).length > 0);
  return tracked(app, file, product);
}
/** Look at the files, and remove the app at the end at the latest. */
function tracked(app, file, product) {
  const { remove } = app;
  app.file = file;
  app.remove = async () => {
    removals.delete(app.remove);
    await remove();
    assert.deepEqual(shortcuts(product), []);
  };
  removals.add(app.remove);
  assert(statSync(app.program).size > 1e6);
  notices(app.files, "egui");
  return app;
}
/** Each file in a folder with its digest. */
const contents = (folder) =>
  readdirSync(folder, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name))
    .sort()
    .map((file) => [
      file,
      createHash("sha256").update(readFileSync(file)).digest("hex"),
    ]);
const profiles = ["dev.powerhouse.project-tracker"].map((id) =>
  profile(id, root),
);
for (const folder of profiles)
  assert(!existsSync(folder), folder + " exists already");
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
  invoke("cargo", [
    ...wasm,
    ...["-p", "ledger", "-p", "ph-tracker"],
    ...["--features", "ledger/guest,ph-model/guest"],
  ]);
  invoke("cargo", [
    ...wasm,
    ...["-p", "ph-system-models", "--examples"],
    ...["--features", "ph-model/guest"],
  ]);
  const tracker = await bundle(
    "crates/ph-tracker",
    "tracker",
    "tracker",
    "Project Tracker",
  );
  invoke(process.execPath, ["interop/tracker.mjs", tracker.program, root], {
    stdio: "inherit",
  });
  const [documents] = profiles;
  const kept = contents(documents);
  assert(kept.length > 0);
  await tracker.remove();
  assert.deepEqual(contents(documents), kept);
  console.log("PASS  The documents of the user stay after the removal");
  // Read the declaration of the installer. Do not start this app, because the
  // system could then use it for the documents of this computer.
  const identifier = "org.example.associated";
  const declare = (...ext) => {
    const directory = ext.join("-");
    const kinds = join(root, directory + ".json");
    writeFileSync(kinds, JSON.stringify([{ ext, name: "Field Note" }]));
    return bundle(
      "crates/ph-tracker",
      directory,
      "tracker",
      "Field Tracker",
      "--identifier",
      identifier,
      "--file-associations",
      kinds,
    );
  };
  const mime = "application/vnd.powerhouse.document+zip";
  if (format === "wix") {
    // The template of cargo-packager leaves the associations out.
    await assert.rejects(declare("phd", "phdm"));
  } else if (windows) {
    const classes = { phd: identifier + ".phd", phdm: identifier + ".phdm" };
    associations.gone(classes);
    const associated = await declare("phd", "phdm");
    associations.check(classes, associated.program);
    await associations.opens(associated.program, join(root, "note.phd"));
    // An update installs over the app.
    invoke(associated.file, ["/S"]);
    associations.check(classes, associated.program);
    // The next version opens fewer files.
    removals.delete(associated.remove);
    const fewer = await declare("phd");
    associations.check({ phd: classes.phd }, fewer.program);
    associations.gone({ phdm: classes.phdm });
    await fewer.remove();
    associations.gone(classes);
    // Now on a computer where other apps have these files too.
    const left = identifier + ".left";
    const others = associations.others(["phd", "phdm"], left);
    const again = await place(associated.file, {
      product: "Field Tracker",
      binary: "tracker",
      home: root,
    });
    associations.check(classes, again.program);
    invoke(again.file, ["/S"]);
    others.takes("phdm");
    await again.remove();
    others.check(classes);
  } else if (!mac) {
    const associated = await declare("phd", "phdm");
    const usr = unpack
      ? join(associated.program, "../..")
      : format === "deb"
        ? "/usr"
        : join(associated.programs, "..");
    const entry = readdirSync(join(usr, "share/applications")).find((name) =>
      /tracker/i.test(name),
    );
    const desktop = readFileSync(join(usr, "share/applications", entry));
    assert.match(String(desktop), /^Exec=.*%F$/m);
    assert(String(desktop).includes("MimeType=" + mime));
    // An AppImage cannot add a type to the system.
    if (format === "deb") {
      const types = join(usr, `share/mime/packages/${identifier}.xml`);
      assert.match(readFileSync(types, "utf8"), /pattern="\*\.phdm"/);
    }
    await associated.remove();
  } else {
    const associated = await declare("phd", "phdm");
    const types = invoke("/usr/bin/plutil", [
      "-extract",
      "CFBundleDocumentTypes",
      "json",
      "-o",
      "-",
      join(associated.files, "../Info.plist"),
    ]);
    assert.deepEqual(JSON.parse(types), [
      {
        CFBundleTypeExtensions: ["phd", "phdm"],
        CFBundleTypeName: "Field Note",
        CFBundleTypeRole: "Editor",
      },
    ]);
    await associated.remove();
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
  const studio = await bundle(
    "crates/ph-desktop",
    "product",
    "ph-desktop",
    "Planning Studio",
    ...options,
  );
  let hardened;
  if (mac) {
    // A certificate that does not work leaves nothing behind.
    env.APPLE_SIGNING_IDENTITY = "Certificate that nobody has";
    await assert.rejects(
      bundle("crates/ph-desktop", "refused", "ph-desktop", "Refused"),
    );
    assert(!existsSync(join(root, "refused")));
    // Without a certificate, but with the steps and options of a real one.
    env.APPLE_SIGNING_IDENTITY = "-";
    const app = await bundle(
      "crates/ph-desktop",
      "hardened",
      "ph-desktop",
      "Hardened Studio",
      ...options,
    );
    hardened = app.program;
    delete env.APPLE_SIGNING_IDENTITY;
    const shown = (...args) =>
      invoke("/bin/sh", ["-c", 'codesign "$@" 2>&1', "sh", "-d", ...args]);
    const node = join(app.files, "powerhouse-node");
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
  const launch = () =>
    run(studio.program, "--smoke-test", capture, "--data-dir", data);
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
  const installed = join(data, "installed", entry.sha256, file);
  const approvedFile = readFileSync(installed);
  appendFileSync(installed, "\n/* changed */\n");
  launch();
  assert.deepEqual(readFileSync(installed), approvedFile);
  const damaged = readFileSync(join(data, "installed", "damaged", file));
  assert.match(damaged.toString(), /changed \*\/\n$/);
  await studio.remove();
  const names = {
    app: "Signed local app bundles",
    deb: unpack ? "Unpacked Debian archives" : "Installed Debian packages",
    appimage: "AppImages",
    nsis: "NSIS installers",
    wix: "MSI installers",
  };
  console.log(
    "PASS  %s, native sync, embedded Node, React, code-first TypeScript model, streamed attachments, second launch and repair of a changed package",
    names[format],
  );
} finally {
  for (const remove of [...removals])
    await remove().catch((error) => console.error(error));
  for (const folder of [...profiles, profile("org.example.associated", root)])
    rmSync(folder, { recursive: true, force: true });
  rmSync(root, { recursive: true, force: true, maxRetries: 10 });
}
