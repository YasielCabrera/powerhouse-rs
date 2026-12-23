// Publish a Rust package to a registry on this computer, and load it with the
// loaders of TypeScript: the one of Switchboard, the one of the Connect worker,
// and the entry that the page of Connect imports. A test server takes the place
// of the registry. Set PH_TS_REGISTRY to the `dist/cli.mjs` of
// `@powerhousedao/registry` to use the real one.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { register } from "node:module";
import { createServer } from "node:net";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { reduceOne, stateReducerOf } from "document-model";
import { HttpPackageLoader } from "@powerhousedao/reactor-api";
import { WorkerPackageLoader } from "@powerhousedao/reactor-browser/rpc";
import { until } from "./mesh-peer.mjs";

// Connect imports from the registry. Node needs a hook for that.
register("@powerhousedao/reactor-api/https-hooks", import.meta.url);

const windows = process.platform === "win32";
const ph = resolve("target/debug/ph-rs" + (windows ? ".exe" : ""));
const guest = resolve(
  "target/wasm32-unknown-unknown/release/examples/board_model.wasm",
);
const secret = "token-of-the-registry-test";
const tmp = await mkdtemp(resolve("target/npm-registry-"));
let server;

async function registry() {
  const real = process.env.PH_TS_REGISTRY;
  const folder = join(tmp, "registry");
  await mkdir(folder);
  if (!real) {
    await writeFile(join(folder, "packages.json"), "[]");
    const script = "crates/ph-cli/tests/fixtures/registry.mjs";
    server = spawn(process.execPath, [script, folder, secret], {
      stdio: ["pipe", "inherit", "inherit"],
    });
    const file = join(folder, "registry.url");
    await until(async () => {
      assert(existsSync(file) && readFileSync(file, "utf8"));
    }, "registry");
    return { url: readFileSync(file, "utf8"), token: secret };
  }
  const probe = createServer().listen(0, "127.0.0.1");
  await once(probe, "listening");
  const { port } = probe.address();
  probe.close();
  const url = "http://127.0.0.1:" + port;
  const storage = ["--storage-dir", join(folder, "storage")];
  const args = ["--port", port, "--cdn-cache-dir", join(folder, "cdn")];
  server = spawn(process.execPath, [real, ...args, ...storage], {
    cwd: folder,
    stdio: ["pipe", "ignore", "inherit"],
  });
  await until(async () => assert((await fetch(url)).ok), "registry");
  const name = "team";
  const answer = await fetch(url + "/-/user/org.couchdb.user:" + name, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ name, password: "password-of-the-test" }),
  });
  return { url, token: (await answer.json()).token };
}

// One action on a new document, through the reducer of the package.
function rename(model) {
  const action = model.actions.renameBoard({ title: "From the registry" });
  const next = reduceOne(
    model.utils.createDocument(),
    {
      action,
      id: action.id,
      timestampUtcMs: action.timestampUtcMs,
      index: 0,
      hash: "",
      skip: 0,
    },
    () => stateReducerOf(model.reducer),
  );
  assert.equal(next.state.global.title, "From the registry");
}
const versions = (models) =>
  models.map((m) => [m.documentModel.global.id, m.version]);
const expected = [
  ["lab/board", 1],
  ["lab/board", 2],
];

try {
  const { url, token } = await registry();
  // The npm settings of this test. The ones of the user stay unread.
  await writeFile(
    join(tmp, "user.npmrc"),
    `${url.slice(5)}/:_authToken=\${TEAM_TOKEN}\n`,
  );
  // `npm run` hands its own settings to a script, also the ones of the user.
  const inherited = Object.entries(process.env).filter(
    ([key]) => !/^npm_config_/i.test(key),
  );
  const env = {
    ...Object.fromEntries(inherited),
    HOME: tmp,
    USERPROFILE: tmp,
    NPM_CONFIG_USERCONFIG: join(tmp, "user.npmrc"),
    NPM_CONFIG_CACHE: join(tmp, "cache"),
    PH_REGISTRY_URL: url,
    TEAM_TOKEN: token,
  };
  const run = async (...args) => {
    const { stdout } = await promisify(execFile)(ph, args, { cwd: tmp, env });
    return JSON.parse(stdout);
  };
  const name = "@team/board";
  await run(
    "package",
    "export-npm",
    guest,
    "board",
    ...["--name", name, "--version", "1.2.0", "--publisher", "Team Board"],
    ...["--description", "Boards of a team"],
  );
  const manifest = JSON.parse(
    readFileSync(join(tmp, "board/powerhouse.manifest.json"), "utf8"),
  );
  assert.equal(manifest.version, "1.2.0");
  assert.deepEqual(manifest.publisher, { name: "Team Board" });
  assert.equal(manifest.description, "Boards of a team");
  const sent = await run("publish", "board");
  assert.equal(sent.version, "1.2.0");
  // A registry prepares a package after it took it.
  await until(async () => {
    const info = await run("registry", "info", name);
    assert.equal(info.latestVersion ?? info.version, "1.2.0");
    assert.deepEqual(info.manifest.publisher, { name: "Team Board" });
    const file = `${url}/-/cdn/${name}/browser/index.js`;
    assert((await fetch(file)).ok);
  }, "published package");

  const cacheDir = join(tmp, "cached");
  const http = new HttpPackageLoader({ registryUrl: url, cacheDir });
  const cached = await http.cachePackage(name);
  assert.equal(cached.version, "1.2.0");
  // Without type "module", Node reads a `.js` file of the cache as CommonJS.
  await writeFile(join(tmp, "package.json"), '{"type":"commonjs"}');
  const models = await http.loadDocumentModels(name);
  assert.deepEqual(versions(models), expected);
  assert.equal((await http.loadUpgradeManifests(name)).length, 1);
  rename(models[1]);

  // The page gives its worker the addresses of the modules that they share.
  let count = 0;
  const shared = ["document-model", "document-model/scalars", "zod"];
  const worker = new WorkerPackageLoader({
    cdnUrl: url + "/-/cdn",
    importPackage: (address) => import(address),
    resolvePackages: async () => [name],
    sharedImports: Object.fromEntries(
      shared.map((spec) => [spec, import.meta.resolve(spec)]),
    ),
    createModuleUrl(source) {
      // Node imports no blob, so use a file for each module.
      const file = join(tmp, `module-${count++}.mjs`);
      writeFileSync(file, source);
      return pathToFileURL(file).href;
    },
  });
  const latest = await worker.load("lab/board");
  assert.deepEqual(worker.loadFailures, []);
  assert.deepEqual(versions(worker.models), expected);
  assert.equal(worker.upgradeManifests.length, 1);
  rename(latest);

  const page = await import(`${url}/-/cdn/${name}/browser/index.js`);
  assert.deepEqual(versions(page.documentModels), expected);
  assert.deepEqual(page.manifest, manifest);
  assert.deepEqual(page.editors, []);

  // A Rust server takes it from the same registry, with one command.
  await mkdir(join(tmp, "app"));
  await writeFile(join(tmp, "app/powerhouse.config.json"), "{}");
  const { installed } = await run("install", name, "--yes", "--project", "app");
  assert.equal(installed[0].digest, sent.digest);
  const [listed] = await run("list", "--project", "app");
  assert.equal(listed.digest, sent.digest);
  assert.equal(listed.version, "1.2.0");
  console.log(
    "PASS  A Rust package from a registry in the loaders of Switchboard, the Connect worker and the Connect page",
  );
} finally {
  if (server) {
    server.kill();
    if (server.exitCode === null && !server.signalCode)
      await once(server, "exit");
  }
  await rm(tmp, { recursive: true, force: true, maxRetries: 5 });
}
