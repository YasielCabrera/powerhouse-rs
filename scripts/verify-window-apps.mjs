// Two apps of `ph-rs run HOST build` without --tauri on one computer, and for
// NSIS the update of an app from the time when each of them had the program
// ph-window. This installs and removes apps, also for all users, so it needs
// --install, which says that this computer is a disposable one.
// It needs PH_TS_SOURCE and PH_CONNECT_SHELL, as scripts/verify-tauri.mjs does.
import assert from "node:assert/strict";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  realpathSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { solidPng } from "@powerhousedao/desktop";
import {
  associations,
  install,
  plainEnvironment,
  profile,
  registry,
  shortcuts,
  target,
} from "./installation.mjs";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const { values } = parseArgs({
  options: { install: { type: "boolean" }, format: { type: "string" } },
});
const { format } = values;
const windows = process.platform === "win32";
const suffix = windows ? ".exe" : "";
assert(
  (windows ? ["nsis", "wix"] : ["deb", "appimage"]).includes(format),
  "Choose an installer of this system with --format",
);
assert(
  values.install,
  "This test installs apps. On a disposable computer, add --install.",
);
const root = realpathSync.native(mkdtempSync(join(tmpdir(), "ph-apps-")));
const env = { ...process.env, CARGO_TARGET_DIR: resolve("target") };
// A certificate of this computer must not become a part of the test.
for (const key of Object.keys(env))
  if (/^PH_WINDOWS_SIGN/.test(key)) delete env[key];
env.PH_CARGO_PACKAGER ??= resolve(
  "target/verification/packaging/bin/cargo-packager" + suffix,
);
const hostFile = join(
  env.PH_TS_SOURCE,
  "apps/reactor-monitor/src/lib/__fixtures__/host-export/desktop.json",
);
// Windows Installer gets no file associations from cargo-packager.
const associated = format !== "wix";
const app = (name, product, ext) => {
  const identifier = "org.example.window." + name;
  return {
    name,
    product,
    ext,
    identifier,
    binary: "org-example-window-" + name,
    classes: { [ext]: identifier + "." + ext },
    home: join(root, name),
    documents: profile(identifier, join(root, name)),
  };
};
const first = app("first", "First Notes", "phd");
const second = app("second", "Second Notes", "phdm");

/** Build the installer of one app. */
function build({ name, product, ext, identifier }) {
  const source = join(root, name, "project");
  const host = join(source, "hosts/desktop");
  mkdirSync(host, { recursive: true });
  const project = { name: "my-project", version: "1.2.0" };
  writeFileSync(join(source, "package.json"), JSON.stringify(project));
  writeFileSync(join(host, "icon.png"), solidPng(1024, [39, 87, 72, 255]));
  const settings = {
    productName: product,
    identifier,
    icon: "icon.png",
    window: { title: product, width: 1100, height: 780 },
    fileAssociations: associated
      ? [{ ext: [ext], name: product + " Document" }]
      : undefined,
  };
  writeFileSync(join(host, "app.json"), JSON.stringify(settings));
  const output = execFileSync(
    resolve("target/debug/ph-rs" + suffix),
    [
      ...["run", hostFile, "build", "--project", source],
      ...["--app", "examples/field-notes", "--debug", "--no-build"],
      ...["--locked", "--format", format, "-o", join(root, name, "bundle")],
    ],
    {
      env,
      encoding: "utf8",
      timeout: 60 * 60 * 1000,
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  const { artifacts, application } = JSON.parse(output);
  assert.equal(application.identifier, identifier);
  assert.equal(artifacts.length, 1);
  return artifacts[0];
}
const removals = new Set();
async function place(file, { product, binary, home }) {
  const placed = await install(file, {
    ...{ format, product, binary, home },
    folder: binary,
  });
  const remove = async () => {
    removals.delete(remove);
    await placed.remove();
    assert.deepEqual(shortcuts(product), []);
  };
  removals.add(remove);
  return { ...placed, remove };
}
/** Start the installed app with the documents of its user, and wait for it. */
function use(program, { home, documents }, ...args) {
  const output = execFileSync(
    program,
    ["--data-dir", documents, "--probe", ...args],
    {
      cwd: root,
      env: plainEnvironment(home),
      encoding: "utf8",
      timeout: 5 * 60 * 1000,
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  const report = JSON.parse(output);
  assert.equal(report.ready, true);
  return report;
}
const write = (program, app) =>
  use(program, app, "--probe-create", "lab/sprint").id;
const read = (program, app, id) => {
  const report = use(program, app, "--probe-read", id);
  assert.equal(report.id, id);
  assert.equal(report.name, "Desktop field notes");
};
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
/** What the system shows of an app on Windows. */
function visible({ product, classes }, program) {
  const links = shortcuts(product);
  assert(links.length > 0);
  for (const link of links) assert.equal(target(link), program, link);
  if (associated) associations.check(classes, program);
}

async function together(files) {
  const one = await place(files.first, first);
  const two = await place(files.second, second);
  assert.notEqual(one.program, two.program);
  for (const { program } of [one, two]) assert(existsSync(program), program);
  if (format === "nsis") {
    visible(first, one.program);
    visible(second, two.program);
  }
  const ids = [write(one.program, first), write(two.program, second)];
  const kept = contents(first.documents);
  assert(kept.length > 0);
  await one.remove();
  assert.deepEqual(contents(first.documents), kept);
  if (format === "nsis") {
    associations.gone(first.classes);
    visible(second, two.program);
  }
  read(two.program, second, ids[1]);
  // The next installation has the documents of the one before.
  const again = await place(files.first, first);
  read(again.program, first, ids[0]);
  await two.remove();
  read(again.program, first, ids[0]);
  await again.remove();
  if (windows && associated) associations.gone(second.classes);
  console.log("PASS  Two apps at the same time, and each removed alone");
}

/** Install over an app that has the program ph-window. */
async function update(file) {
  const { product, classes, documents } = first;
  const app = await place(file, first);
  const id = write(app.program, first);
  const earlier = join(app.programs, "ph-window.exe");
  renameSync(app.program, earlier);
  associations.point(classes, earlier);
  for (const link of shortcuts(product))
    assert.equal(target(link, earlier), earlier);
  const uninstall =
    "HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\" + product;
  registry.write(uninstall, "DisplayIcon", `"${earlier}"`);
  visible(first, earlier);
  const kept = contents(documents);

  const before = contents(app.programs);
  const open = join(root, "open");
  const running = spawn(earlier, ["--data-dir", open], {
    cwd: root,
    env: plainEnvironment(root),
    stdio: "ignore",
  });
  const ended = once(running, "exit");
  try {
    for (let n = 0; !existsSync(join(open, "port")); n++) {
      assert.equal(running.exitCode, null, "the earlier app did not start");
      assert(n < 300, "the earlier app has no window");
      await delay(200);
    }
    const { status } = spawnSync(file, ["/S"], { timeout: 5 * 60 * 1000 });
    assert.equal(typeof status, "number");
    assert.notEqual(status, 0);
    assert.equal(running.exitCode, null, "the installer ended the app");
    assert.deepEqual(contents(app.programs), before);
    assert.equal(registry.read(uninstall, "DisplayIcon"), `"${earlier}"`);
    visible(first, earlier);
  } finally {
    spawnSync("taskkill", ["/F", "/T", "/PID", String(running.pid)]);
    await ended;
  }
  // Windows can keep the files of an ended process open for a moment.
  await delay(2000);
  console.log("PASS  The installer changes nothing while the earlier app runs");

  const { status } = spawnSync(file, ["/S"], { timeout: 5 * 60 * 1000 });
  assert.equal(status, 0);
  assert(!existsSync(earlier), "the earlier program is still there");
  assert.equal(registry.read(uninstall, "DisplayIcon"), `"${app.program}"`);
  visible(first, app.program);
  assert.deepEqual(contents(documents), kept);
  read(app.program, first, id);
  await app.remove();
  associations.gone(classes);
  assert(!existsSync(app.programs));
  console.log("PASS  An update replaces ph-window and keeps the documents");
}

for (const { documents } of [first, second])
  assert(!existsSync(documents), documents + " exists already");
try {
  const files = { first: build(first), second: build(second) };
  await together(files);
  if (format === "nsis") await update(files.first);
} finally {
  for (const remove of [...removals])
    await remove().catch((error) => console.error(error));
  for (const { documents } of [first, second])
    rmSync(documents, { recursive: true, force: true, maxRetries: 20 });
  rmSync(root, { recursive: true, force: true, maxRetries: 20 });
}
