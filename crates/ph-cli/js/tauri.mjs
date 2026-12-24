// Materialize a standalone shell in the installer's temporary staging tree.
// Do not regenerate hosts/desktop, and do not run a project's npm scripts.
import {
  appJsonSchema,
  projectShell,
  DEFAULT_SHELL_CRATE_VERSION,
  ICON_SOURCE,
  UNSIGNED_BUILD_CONF,
  collectRelease,
  releaseBaseUrl,
} from "@powerhousedao/desktop";
import { execFileSync, spawnSync } from "node:child_process";
import {
  readFileSync,
  writeFileSync,
  mkdirSync,
  copyFileSync,
  renameSync,
  cpSync,
  readdirSync,
  existsSync,
  statSync,
  symlinkSync,
  realpathSync,
} from "node:fs";
import { resolve, join, dirname, basename } from "node:path";
import { fileURLToPath } from "node:url";

const read = (path) => JSON.parse(readFileSync(path, "utf8"));
const write = (path, value) =>
  writeFileSync(path, JSON.stringify(value, null, 2) + "\n");
const request = resolve(process.argv[2]);
const work = dirname(request),
  out = join(work, "out");
const spec = read(request);
const app = appJsonSchema.parse(read(spec.source));
if (!!app.signIn !== spec.signIn)
  throw Error("Sign-in policy changed during the build");
const asset = (path) => {
  if (!path || /^(?:https?:|data:)/i.test(path)) return path;
  const name = realpathSync(resolve(dirname(spec.source), path));
  if (!statSync(name).isFile()) throw Error("Expected a desktop asset file");
  return name;
};
app.identifier = spec.app.identifier;
app.productName = spec.app.productName;
app.icon = spec.icon ?? asset(app.icon);
app.window = { ...app.window, ...read(join(work, "window.json")) };
for (const key of Object.keys(app.window))
  if (app.window[key] == null) delete app.window[key];
for (const key of ["splash", "splashDark"])
  if (app[key]) app[key] = asset(app[key]);
for (const key of ["art", "artDark"])
  if (app.loading?.[key]) app.loading[key] = asset(app.loading[key]);
if (typeof app.background === "string") app.background = asset(app.background);
else
  for (const layer of app.background?.layers ?? []) {
    if (typeof layer.src === "string") layer.src = asset(layer.src);
    else
      for (const key of ["light", "dark"])
        if (layer.src[key]) layer.src[key] = asset(layer.src[key]);
  }
const pinned = DEFAULT_SHELL_CRATE_VERSION;
const standard =
  !app.shell?.git &&
  !app.shell?.path &&
  (!app.shell?.version || [pinned, "=" + pinned].includes(app.shell.version));
if (standard) app.shell = { version: "=" + pinned };
else {
  if (!spec.shellLock)
    throw Error(
      "Custom shell sources need --shell-lock to pin the selected project's Cargo dependencies",
    );
  if (app.shell?.path)
    app.shell.path = realpathSync(
      resolve(dirname(spec.source), app.shell.path),
    );
}
const projection = projectShell({
  hostDir: work,
  app: appJsonSchema.parse(app),
  connectPort: spec.port,
  version: spec.version ?? undefined,
});
const { shellDir, binName } = projection;
if (!/^[a-z0-9-]+$/.test(binName) || ["node", "ph-stack"].includes(binName))
  throw Error("Invalid or reserved application binary name");
const shell = (name) => join(shellDir, name);
const stack = shell("dist-stack");
const cfg = read(shell("tauri.conf.json"));
// The upstream shell detects its account gate by resolving sign-in.html.
// Tauri falls back to index.html for any absent asset. Give the ungated
// loading page its own explicit URL so a missing sign-in page stays absent.
if (!app.signIn) {
  renameSync(shell("ui/index.html"), shell("ui/loading.html"));
  cfg.app.windows[0].url = "loading.html";
}
cfg.bundle.externalBin.push("binaries/ph-stack");
for (const [system, settings] of Object.entries(spec.signing ?? {}))
  cfg.bundle[system] = { ...cfg.bundle[system], ...settings };
const format = spec.app.format;
if (spec.associations && format === "nsis") {
  // The script of Tauri takes the files of another app at the removal.
  delete cfg.bundle.fileAssociations;
  cfg.bundle.windows = {
    ...cfg.bundle.windows,
    nsis: { installerHooks: spec.associations },
  };
} else if (process.platform === "linux") {
  for (const [n, item] of (cfg.bundle.fileAssociations ?? []).entries())
    item.mimeType ??= spec.mimeTypes[n] ?? undefined;
}
if (spec.associations && format === "deb") {
  const types = `/usr/share/mime/packages/${app.identifier}.xml`;
  cfg.bundle.linux = { deb: { files: { [types]: spec.associations } } };
}
write(shell("tauri.conf.json"), cfg);
let manifest = readFileSync(shell("Cargo.toml"), "utf8");
// Keep the generated crate independent of the application's workspace.
// Both updater variants share one pinned dependency graph.
if (!app.updates && !spec.shellLock)
  manifest = manifest.replace(
    "[dependencies]",
    '[dependencies]\nserde_json = "1"',
  );
writeFileSync(shell("Cargo.toml"), manifest + "\n[workspace]\n");
if (spec.shellLock) copyFileSync(spec.shellLock, shell("Cargo.lock"));
else
  writeFileSync(
    shell("Cargo.lock"),
    readFileSync(
      new URL("../templates/tauri.lock.in", import.meta.url),
      "utf8",
    ).replace('name = "__PH_APP_BINARY__"', `name = "${binName}"`),
  );
for (const name of [...Object.keys(spec.app.resources), ...spec.packages])
  copyFileSync(join(work, name), join(stack, name));
const desktop = dirname(
  fileURLToPath(import.meta.resolve("@powerhousedao/desktop")),
);
const licenses = join(work, "licenses.json");
if (app.signIn) {
  const source = join(desktop, "local-key/local-key.mjs");
  copyFileSync(source, join(stack, "local-key.mjs"));
  // This bundle names its packages in comments, without their licenses.
  const record = read(licenses);
  const inside =
    /\.pnpm\/[^/]+?@(\d[^_/]*)[^/]*\/node_modules\/((?:@[^/]+\/)?[^/]+)/g;
  for (const [, version, name] of readFileSync(source, "utf8").matchAll(inside))
    record[`${name} ${version}`] ??= {
      license: null,
      source: `https://www.npmjs.com/package/${name}/v/${version}`,
      authors: [],
      texts: [],
    };
  write(licenses, record);
}
// The service and this shell are separate programs with their own packages.
execFileSync(spec.cli, ["licenses", licenses, shellDir, stack], {
  stdio: ["ignore", 2, 2],
});
mkdirSync(join(stack, "hosts"), { recursive: true });
write(join(stack, "hosts/desktop.json"), { name: "desktop", runtime: "rust" });
const cli = join(stack, "node_modules/@powerhousedao/ph-run/dist/cli.mjs");
mkdirSync(dirname(cli), { recursive: true });
copyFileSync(new URL("desktop-run.mjs", import.meta.url), cli);
copyFileSync(join(desktop, "../LICENSE"), join(stack, "desktop-LICENSE"));
const node = spec.runtime ?? process.execPath;
const license =
  spec.license ??
  [join(dirname(node), "../LICENSE"), join(dirname(node), "LICENSE")].find(
    existsSync,
  );
if (!license)
  throw Error(
    "Set --node-license to the distribution license for the node sidecar",
  );
copyFileSync(license, join(stack, "node-LICENSE"));
const triple = execFileSync("rustc", ["-vV"], { encoding: "utf8" })
  .match(/^host: (.+)$/m)?.[1]
  .trim();
if (!triple) throw Error("Missing Rust host toolchain");
mkdirSync(shell("binaries"), { recursive: true });
for (const [name, source] of [
  ["node", node],
  ["ph-stack", spec.binary],
]) {
  const suffix = process.platform === "win32" ? ".exe" : "";
  copyFileSync(source, shell(`binaries/${name}-${triple}${suffix}`));
}

const cliPath = join(
  dirname(fileURLToPath(import.meta.resolve("@tauri-apps/cli"))),
  "tauri.js",
);
const target = process.env.PH_TAURI_TARGET_DIR
  ? resolve(process.env.PH_TAURI_TARGET_DIR)
  : shell("target");
const env = { ...process.env, CARGO_TARGET_DIR: target };
if (spec.debug) env.CARGO_PROFILE_DEV_DEBUG ??= "0";
const tauri = (args) =>
  execFileSync(process.execPath, [cliPath, ...args], {
    cwd: shellDir,
    env,
    stdio: ["ignore", 2, 2],
  });
tauri(["icon", ICON_SOURCE]);
if (spec.signUpdates && (!app.updates || !env.TAURI_SIGNING_PRIVATE_KEY))
  throw Error(
    "Signing requires the app.json public key, update endpoint and TAURI_SIGNING_PRIVATE_KEY",
  );
if (format === "pacman") throw Error("Choose an installer supported by Tauri");
// Tauri names the installer, and cargo-packager the tool that builds it.
const kind = format === "wix" ? "msi" : format;
if (kind === "deb" && spawnSync("dpkg-deb", ["--version"]).status !== 0)
  throw Error("Install dpkg-deb, which changes the package of Tauri");
const started = Date.now();
tauri([
  "build",
  "--bundles",
  kind,
  "--ci",
  ...(spec.debug ? ["--debug"] : []),
  ...(app.updates && !spec.signUpdates
    ? ["--config", UNSIGNED_BUILD_CONF]
    : []),
  "--",
  "--locked",
]);
const bundleDir = join(target, spec.debug ? "debug" : "release", "bundle");
const installed = join(bundleDir, kind === "app" ? "macos" : kind);
const suffix = {
  app: ".app",
  nsis: ".exe",
  msi: ".msi",
  appimage: ".appimage",
  deb: ".deb",
  dmg: ".dmg",
}[kind];
const found = readdirSync(installed, { withFileTypes: true }).filter(
  (item) =>
    item.name.toLowerCase().endsWith(suffix) &&
    statSync(join(installed, item.name)).mtimeMs >= started - 2000,
);
if (found.length !== 1)
  throw Error("Expected a single fresh installer for " + format);
const file = found[0].name;
if (kind === "deb") relocate(join(installed, file));
cpSync(join(installed, file), join(out, file), {
  recursive: true,
  verbatimSymlinks: true,
});

// Tauri puts Node and the service into /usr/bin, next to the app. Debian's own
// Node and each other app of this kind have the same files there, and dpkg
// refuses the second package. Keep them in the folder of the app.
function relocate(file) {
  const dpkg = (...args) =>
    execFileSync("dpkg-deb", args, { stdio: ["ignore", 2, 2] });
  const tree = join(work, "deb");
  dpkg("--raw-extract", file, tree);
  const home = `usr/lib/${app.productName}/bin/`;
  mkdirSync(join(tree, home));
  const sums = join(tree, "DEBIAN/md5sums");
  let list = readFileSync(sums, "utf8");
  for (const name of [binName, "node", "ph-stack"]) {
    renameSync(join(tree, "usr/bin", name), join(tree, home, name));
    list = list.replace(`  usr/bin/${name}\n`, `  ${home}${name}\n`);
  }
  writeFileSync(sums, list);
  symlinkSync(`../../${home}${binName}`, join(tree, "usr/bin", binName));
  dpkg("--root-owner-group", "--build", tree, file);
  if (spec.signUpdates)
    tauri(["signer", "sign", "--app-version", cfg.version, file]);
}

let feed = null;
if (spec.signUpdates) {
  const release = collectRelease({
    bundleDir,
    productName: app.productName,
    version: cfg.version,
    baseUrl: releaseBaseUrl(app.updates, cfg.version, env),
    since: started,
  });
  if (
    !release.files.length ||
    release.unsigned.length > 0 ||
    !release.targets.length
  )
    throw Error("Tauri did not produce a signed update");
  cpSync(release.dir, join(out, "updates"), { recursive: true });
  feed = release.feed;
}
copyFileSync(shell("Cargo.lock"), join(out, "Cargo.lock"));
write(join(out, "release.json"), {
  application: spec.app,
  version: cfg.version,
  shell: {
    runtime: "tauri",
    crate: standard ? pinned : "project",
    binary: binName,
    installer: basename(file),
    connectPort: spec.port,
    signIn: spec.signIn,
    updater: !!app.updates,
    signed: spec.signUpdates,
    feed,
  },
});
