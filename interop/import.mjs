// A Powerhouse package with separate server and browser entrypoints. All
// inputs, builds and storage stay in the temporary consumer's project.
import { execFile, spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { once } from "node:events";
import {
  mkdir,
  mkdtemp,
  copyFile,
  writeFile,
  readFile,
  rm,
  appendFile,
  rename,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { resolve, join } from "node:path";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";
import { fixture, confirmFactory, negativeCases } from "./discovery.mjs";

const run = promisify(execFile);
const source = await mkdtemp(resolve("target/import-"));
let cwd = source;
const standalone = process.argv.includes("--standalone");
const discover = process.argv.includes("--discover");
const ph = resolve("target/debug/ph-rs");
const root = join(cwd, "node_modules/@sample/studio");
const exec = (...args) =>
  run(ph, ["package", ...args], {
    cwd,
    timeout: standalone ? 900_000 : 60_000,
    env,
  }).then((r) => JSON.parse(r.stdout));
const env = { ...process.env };
// Only the npmrc of this user says where the npm cache is.
if (standalone) {
  const windows = process.platform === "win32";
  const cache = await run(
    windows ? "npm.cmd" : "npm",
    ["config", "get", "cache"],
    {
      shell: windows,
    },
  );
  for (const name of Object.keys(env))
    if (/^npm_config_(cache|userconfig)$/i.test(name)) delete env[name];
  env.NPM_CONFIG_USERCONFIG = join(source, "user.npmrc");
  await writeFile(
    env.NPM_CONFIG_USERCONFIG,
    "cache=" + cache.stdout.trim().replaceAll("\\", "/") + "\n",
  );
  env.HOME = env.LOCALAPPDATA = join(source, "home");
}
const manifest = "bundle/powerhouse.json";
/** Rename a folder. Windows refuses it while a scanner reads one of the files. */
async function place(from, to) {
  const end = Date.now() + 60_000;
  for (;;) {
    try {
      return await rename(from, to);
    } catch (error) {
      const busy = ["EPERM", "EACCES", "EBUSY"].includes(error.code);
      if (process.platform !== "win32" || !busy || Date.now() > end)
        throw error;
    }
    await delay(100);
  }
}
// A copy to another drive opens each of the many files again, which takes
// minutes on Windows. So the build is on the drive of its later place.
const built = standalone
  ? await mkdtemp(join(tmpdir(), "ph-built-"))
  : undefined;
const output = built ? join(built, "bundle") : "bundle";
try {
  await mkdir(root, { recursive: true });
  await writeFile(
    join(root, "package.json"),
    JSON.stringify({
      name: "@sample/studio",
      version: "2.0.1",
      type: "module",
      exports: {
        ".": "./index.ts",
        "./document-models": "./sprint.ts",
        "./subgraphs": "./extensions.ts",
        "./processors": "./extensions.ts",
        "./editors": "./editor.tsx",
      },
    }),
  );
  await copyFile("interop/sprint.ts", join(root, "sprint.ts"));
  await copyFile("interop/extensions.ts", join(root, "extensions.ts"));
  await copyFile(
    "crates/ph-desktop/tests/editor.tsx",
    join(root, "editor.tsx"),
  );
  await writeFile(
    join(root, "index.ts"),
    "export const greet = async (name:string) => ({hello: name});export const dynamic = (pkg:string) => import(pkg).then(m=>m.default);",
  );
  const editor = {
    kind: "editor",
    entry: "editor.tsx",
    export: "SprintEditor",
    options: { documentTypes: ["lab/sprint"], readDrive: true },
  };
  if (discover) await fixture(root, cwd);
  if (standalone)
    await writeFile(
      join(source, "studio.json"),
      JSON.stringify({ extensions: [editor] }),
    );
  const imported = await exec(
    "import",
    "@sample/studio",
    output,
    ...(discover
      ? ["--discover"]
      : [
          "--subgraph",
          "Planning",
          "--processor",
          "countActions",
          ...(standalone
            ? ["--recipe", "studio.json"]
            : ["--editor", "SprintEditor=lab/sprint"]),
        ]),
    "--function",
    "greet",
    ...(standalone
      ? [
          "--standalone",
          "--node-project",
          resolve("."),
          "--function",
          "dynamic",
          "--with-dependency",
          "luxon",
        ]
      : []),
  );
  assert.equal(imported.name, "@sample/studio");
  assert.equal(imported.version, "2.0.1");
  assert.equal(imported.models.length, 1);
  assert.equal(imported.extensions.length, standalone ? 5 : 4);
  if (discover) {
    assert.equal(
      imported.extensions.find((e) => e.kind === "editor").options.editorId,
      "studio-editor",
    );
    assert.equal(
      imported.extensions.find((e) => e.kind === "processor").export,
      "processorFactory",
    );
    assert.match(
      imported.extensions.find((e) => e.kind === "subgraph").export,
      /\.Planning$/,
    );
  }
  assert.ok(imported.external.includes("document-model"));
  if (!standalone) {
    await copyFile(
      "crates/ph-extensions/tests/fixtures/entities.ts",
      join(source, "entities.ts"),
    );
    await assert.rejects(
      exec(
        "import",
        "./entities.ts",
        "entities",
        "--no-models",
        "--subgraph",
        "Builders",
      ),
      /schema\.entity\(\.\.\.\): Builder\. This host does not support entities/,
    );
    const plain = ["--no-models", "--subgraph", "Plain"];
    await exec("import", "./entities.ts", "plain", ...plain);
  }
  await assert.rejects(
    exec("import", "@sample/studio", output),
    /already exists/,
  );
  await assert.rejects(
    exec("import", "@sample/studio", "absent", "--function", "unlisted"),
    /missing function export/,
  );
  await assert.rejects(
    exec(
      "import",
      "@sample/studio",
      "typo",
      "--no-models",
      "--editor",
      "Missing=lab/sprint",
    ),
    /No matching export|Missing/,
  );
  if (standalone) {
    assert.ok(imported.nodeTree.entries > 0);
    cwd = await mkdtemp(join(tmpdir(), "ph-deployed-"));
    await place(output, join(cwd, "bundle"));
    await rm(source, { recursive: true, force: true });
    // Materialize an ancestor dependency that must never be visible to this package.
    const leak = join(cwd, "node_modules", "ambient-only");
    await mkdir(leak, { recursive: true });
    await writeFile(
      join(leak, "index.js"),
      "module.exports = 'wrong project';",
    );
    await assert.rejects(
      exec("call", manifest, "dynamic", '["ambient-only"]'),
      /outside the standalone dependency tree/,
    );
    console.log(
      "Relocated standalone package rejects a parent project's dependencies",
    );
  }
  const checked = await exec("verify", manifest);
  assert.equal(checked.verified, true);
  assert.equal(checked.digest, imported.digest);
  assert.deepEqual(await exec("call", manifest, "greet", '["switchboard"]'), {
    hello: "switchboard",
  });
  await assert.rejects(exec("call", manifest, "unlisted"), /unknown function/);
  console.log(
    "Installed package, conditional entrypoints, approved calls and rejected exports passed",
  );

  const server = spawn(
    resolve("target/debug/ph-switchboard"),
    ["--memory", "--port", "0", "--no-examples", "--package", manifest],
    { cwd, stdio: ["ignore", "pipe", "inherit"] },
  );
  const stopped = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  try {
    const [line] = await once(lines, "line", {
      signal: AbortSignal.timeout(standalone ? 300_000 : 30_000),
    });
    const url = JSON.parse(line).url + "/graphql";
    async function gql(query) {
      const response = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ query }),
        signal: AbortSignal.timeout(12_000),
      });
      assert.equal(response.status, 200);
      const result = await response.json();
      assert.equal(result.errors, undefined, JSON.stringify(result.errors));
      return result.data;
    }
    const id = (await gql('mutation{Sprint{createDocument(name:"Team"){id}}}'))
      .Sprint.createDocument.id;
    const write = await gql(
      'mutation{planningSetGoal(id:"' + id + '",goal:"Deployed")}',
    );
    assert.equal(write.planningSetGoal, "Deployed");
    assert.deepEqual(
      await gql("{planningCount planningReadOnly planningModelProbe}"),
      { planningCount: 1, planningReadOnly: true, planningModelProbe: true },
    );
    assert.deepEqual(await gql("mutation{planningClientProbe}"), {
      planningClientProbe: "passed",
    });
    if (discover) await confirmFactory(cwd);
    console.log(
      "Imported TypeScript model, subgraph and processor on Rust Switchboard passed",
    );
  } finally {
    lines.close();
    // A signal on Windows would leave the package processes in this folder.
    if (!(await requestStop(server.pid))) server.kill();
    await stopped;
  }
  if (standalone) {
    if (process.argv.includes("--desktop")) {
      await run(
        resolve("target/debug/ph-desktop"),
        [
          "--package",
          manifest,
          "--smoke-test",
          resolve("target/verification/standalone.png"),
        ],
        { cwd, timeout: 120_000 },
      );
      console.log(
        "Relocated React editor and TypeScript model in the Rust desktop passed",
      );
    }
    const dependency = join(cwd, "bundle/node_modules/luxon/package.json");
    await appendFile(dependency, " ");
    await assert.rejects(
      exec("verify", manifest),
      /Node dependency digest mismatch/,
    );
    await assert.rejects(
      exec("call", manifest, "greet", '["x"]'),
      /Node dependency digest mismatch/,
    );
    console.log("Modified dependency rejected on verify and invoke");
  } else {
    if (discover) {
      if (process.argv.includes("--desktop"))
        await run(
          resolve("target/debug/ph-desktop"),
          [
            "--package",
            manifest,
            "--smoke-test",
            resolve("target/verification/discovered.png"),
          ],
          { cwd, timeout: 60000 },
        );
      await negativeCases(root, exec);
    } else {
      const recipe = {
        models: [],
        extensions: [editor],
      };
      await writeFile(join(cwd, "desktop.json"), JSON.stringify(recipe));
      const ui = await exec(
        "import",
        root,
        "client",
        "--recipe",
        "desktop.json",
      );
      assert.equal(ui.extensions[0].options.readDrive, true);
      if (process.argv.includes("--desktop")) {
        await run(
          resolve("target/debug/ph-desktop"),
          [
            "--package",
            ui.manifest,
            "--smoke-test",
            resolve("target/verification/import.png"),
          ],
          { cwd, timeout: 60_000 },
        );
        console.log(
          "React editor on the native desktop with a Rust model passed",
        );
      }
    }
    const entry = imported.extensions.find((e) => e.kind === "function");
    await appendFile(join(cwd, "bundle", entry.path), "\n// changed\n");
    await assert.rejects(
      exec("call", manifest, "greet", '["x"]'),
      /digest|sha256|hash|checksum/i,
    );
    await assert.rejects(
      exec("verify", manifest),
      /digest|sha256|hash|checksum/i,
    );
    assert.equal(
      (await readFile(join(cwd, manifest), "utf8")).includes("greet"),
      true,
    );
    console.log("Changed artifact rejected on verify and invoke");
  }
} finally {
  await rm(cwd, { recursive: true, force: true });
  if (cwd !== source) await rm(source, { recursive: true, force: true });
  if (built) await rm(built, { recursive: true, force: true });
}
