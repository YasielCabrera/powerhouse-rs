// Pack exactly what a Rust author distributes. The consumer installs the
// tarballs offline. It resolves shared runtime peers from the test workspace.
import { mkdtemp, writeFile, readFile, rm, appendFile } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { join, resolve, dirname } from "node:path";
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { once } from "node:events";
import { requestStop } from "@powerhousedao/host-core";
import { ImportPackageLoader } from "@powerhousedao/reactor-api";
import { hashDocumentStateForScope } from "document-model";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { until } from "./mesh-peer.mjs";
import { startConnect } from "./server.ts";
import { build } from "esbuild";
import ts from "typescript";

const cwd = await mkdtemp(resolve("target/npm-consumer-"));
const exe = (name) =>
  resolve("target/debug", name + (process.platform === "win32" ? ".exe" : ""));
const ph = exe("ph-rs");
const guest = resolve("target/wasm32-unknown-unknown/release");
const run = (program, ...args) =>
  promisify(execFile)(program, args, {
    cwd,
    timeout: 60000,
    maxBuffer: 4 * 1024 * 1024,
  }).then((r) => r.stdout);
const command = (...args) => run(ph, ...args).then(JSON.parse);
const npm = (...args) =>
  process.env.npm_execpath?.endsWith("npm-cli.js") ||
  process.platform === "win32"
    ? run(
        process.execPath,
        process.env.npm_execpath ??
          join(dirname(process.execPath), "node_modules/npm/bin/npm-cli.js"),
        ...args,
      )
    : run("npm", ...args);
const src = (name) => join(cwd, "node_modules/@team", name);
const model = join(guest, "ph_sprint_example.wasm");
const suite = resolve("contracts/models/sprint.json");
const dist = async (name, dir, artifact, extra = []) =>
  command(
    "package",
    "export-npm",
    artifact,
    dir,
    "--name",
    "@team/" + name,
    "--version",
    "1.2.0",
    ...extra,
  );

async function consumer() {
  await writeFile(
    join(cwd, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  const sprint = await dist("sprint", "sprint", model, ["--case", suite]);
  const board = await dist(
    "board",
    "board",
    join(guest, "examples/board_model.wasm"),
  );
  assert.equal(sprint.cases, 1);
  assert.deepEqual(
    board.models.map((m) => m.version),
    [1, 2],
  );
  assert.equal(
    (await dist("sprint", "again", model, ["--case", suite])).digest,
    sprint.digest,
  );
  await assert.rejects(dist("sprint", "again", model), /new package directory/);
  const wrong = JSON.parse(await readFile(suite, "utf8"));
  wrong.steps[0].expect.global.name = "tampered";
  await writeFile(join(cwd, "wrong.json"), JSON.stringify(wrong));
  await assert.rejects(
    dist("sprint", "bad", model, ["--case", "wrong.json"]),
    /step 1 failed/,
  );
  await assert.rejects(readFile(join(cwd, "bad/package.json")), {
    code: "ENOENT",
  });
  const tarballs = JSON.parse(
    await npm(
      "pack",
      "--offline",
      "--ignore-scripts",
      "--json",
      "./sprint",
      "./board",
    ),
  );
  assert.equal(tarballs.length, 2);
  await npm(
    "install",
    "--offline",
    "--no-save",
    "--no-audit",
    "--no-fund",
    "--ignore-scripts",
    "--legacy-peer-deps",
    ...tarballs.map((t) => "./" + t.filename),
  );
  const pinned = join(src("sprint"), "powerhouse.json");
  assert.equal(
    (await command("package", "verify", pinned)).name,
    "@team/sprint",
  );
  const checked = await command(
    "--no-examples",
    "--package",
    pinned,
    "cases",
    join(src("sprint"), "cases/model-1.json"),
  );
  assert.equal(checked[0].status, "PASS");
  const native = await command("package", "models", "@team/board");
  assert.equal(native.length, 2);
  const file = join(cwd, "app.mts");
  await writeFile(
    file,
    `import { BoardV1, BoardV2, type BoardV2State } from "@team/board/document-models";
import { manifest, documentModels } from "@team/board/reactor";
import { SprintV1 } from "@team/sprint/document-models";
import { documentModels as sprintModels } from "@team/sprint";
import type {DocumentModelLib, Manifest} from "document-model";
import * as kit from "@team/board";
const compatible: DocumentModelLib = kit;
const m: Manifest = manifest;
const title: string = BoardV1.utils.createDocument().state.global.title;
const state: BoardV2State = documentModels[1].utils.createDocument().state;
const action = BoardV2.actions.addItem({item:{id:"one",title:"Plan"}});
const ty: "ADD_ITEM" = action.type;
const sc: "local" = BoardV2.actions.selectItem({id:"one"}).scope;
const ver: 1 = SprintV1.version;
const goal: string = sprintModels[0].utils.createDocument().state.global.goal;
// @ts-expect-error state is still typed through the package collection
const count: number = sprintModels[0].utils.createDocument().state.global.goal;
// @ts-expect-error required custom scalar
BoardV2.actions.addItem({item:{id:"x"}});
// @ts-expect-error enum values are closed
BoardV2.actions.addItem({item:{id:"x",title:"Plan",status:"NONE"}});
// @ts-expect-error the old version has no items
BoardV1.actions.addItem({item:{id:"x",title:"Plan"}});
// @ts-expect-error invalid sprint input
SprintV1.actions.setGoal({goal:42});
`,
  );
  const program = ts.createProgram([file], {
    noEmit: true,
    strict: true,
    target: ts.ScriptTarget.ES2023,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    module: ts.ModuleKind.NodeNext,
    types: [],
  });
  const sources = program
    .getSourceFiles()
    .filter((f) => resolve(f.fileName).startsWith(cwd));
  assert(
    sources.length >= 5,
    sources.map((s) => s.fileName),
  );
  const issues = sources.flatMap((s) => [
    ...program.getSyntacticDiagnostics(s),
    ...program.getSemanticDiagnostics(s),
  ]);
  assert.equal(
    issues.length,
    0,
    ts.formatDiagnostics(issues, {
      getCanonicalFileName: (f) => f,
      getCurrentDirectory: () => cwd,
      getNewLine: () => "\n",
    }),
  );
  const root = await import(pathToFileURL(join(src("board"), "index.js")).href);
  const loader = new ImportPackageLoader(cwd);
  const documentModels = await loader.loadDocumentModels(src("board"));
  const manifests = await loader.loadUpgradeManifests(src("board"));
  assert.deepEqual(
    documentModels.map((m) => m.version),
    [1, 2],
  );
  assert.deepEqual(manifests[0].supportedVersions, [1, 2]);
  assert.equal(manifests[0].documentType, "lab/board");
  assert.equal(root.documentModels[1], documentModels[1]);
  assert.equal(root.manifest.documentModels[0].id, "lab/board");
  await appendFile(join(src("sprint"), "guest.mjs"), "//changed");
  await assert.rejects(
    command("package", "verify", pinned),
    /digest|hash|mismatch/i,
  );
  console.log(
    "PASS  Deterministic Rust exports, offline npm install, typed actions and state, code-first loader, rejected case and modified artifact",
  );
  return { documentModels, manifests };
}

async function mixed({ documentModels, manifests }) {
  const options = [
    "--data-dir",
    "client",
    "--no-examples",
    "--package",
    join(src("board"), "powerhouse.json"),
  ];
  const local = (...args) => command(...options, ...args);
  const drive = (
    await local("document", "create", "powerhouse/reactor-drive", "Release")
  ).header.id;
  await assert.rejects(
    local("document", "create", "lab/board", "Invalid", "--version", "3"),
    /ModelUnavailable/,
  );
  const v1 = await local(
    "document",
    "create",
    "lab/board",
    "Week",
    "--version",
    "1",
    "--drive",
    drive,
  );
  const id = v1.header.id;
  assert.equal(v1.state.document.version, 1);
  await local(
    "document",
    "apply",
    id,
    "RENAME_BOARD",
    JSON.stringify({ title: "Check old documents" }),
  );
  const upgraded = await local("document", "upgrade", id, "2");
  assert.equal(upgraded.state.global.title, "Check old documents");
  const driveModel = loadRustModel(
    readFileSync(join(guest, "examples/reactor_drive_model.wasm")),
  );
  const server = spawn(exe("ph-switchboard"), [...options, "--port", "0"], {
    cwd,
    stdio: ["ignore", "pipe", "inherit"],
  });
  const done = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  let peer;
  try {
    const [line] = await Promise.race([
      once(lines, "line", { signal: AbortSignal.timeout(30000) }),
      done.then(() => {
        throw Error("server quit during startup");
      }),
    ]);
    const url = JSON.parse(line).url + "/graphql/r";
    peer = await startConnect(
      url,
      drive,
      [driveModel, ...documentModels],
      undefined,
      manifests,
    );
    await until(async () => {
      const doc = await peer.read.get(id);
      assert.equal(doc.state.document.version, 2);
      assert.deepEqual(doc.state.global, upgraded.state.global);
    }, "npm family on a TypeScript peer");
    const action = documentModels[1].actions.renameBoard({
      title: "Release week",
    });
    await (
      await peer.write.execute(id, "main", [action])
    ).readable;
    const document = await peer.read.get(id);
    const hash = hashDocumentStateForScope(document);
    await until(async () => {
      const result = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          query:
            'query($id:String!){document(idOrSlug:$id){document{state operations(filter:{scopes:["global"]}){items{hash}}}}}',
          variables: { id },
        }),
      });
      const { data, errors } = await result.json();
      assert(!errors, JSON.stringify(errors));
      const snapshot = data.document.document;
      assert.deepEqual(snapshot.state.global, document.state.global);
      assert.equal(snapshot.operations.items.at(-1).hash, hash);
    }, "signed TS edit on Wasmi");
  } finally {
    try {
      await peer?.close();
    } finally {
      lines.close();
      // A signal ends the process at once on Windows and leaves its lease behind.
      await requestStop(server.pid);
      const timeout = setTimeout(() => server.kill("SIGKILL"), 15000);
      await done;
      clearTimeout(timeout);
    }
  }
  assert.equal(
    (await local("document", "get", id)).state.global.title,
    "Release week",
  );
  assert.equal((await local("doctor")).verifiedDocuments, 2);
  console.log(
    "PASS  Executable npm family on TypeScript and Rust, historical upgrade, signed round trip and cold replay",
  );
}

async function browser() {
  const { launch } =
    await import("../crates/ph-connect-worker/tests/launch.mjs");
  const entry = join(cwd, "browser.mjs");
  await writeFile(
    entry,
    `import { BoardV2 } from "@team/board/document-models";
 import {reduceOne,stateReducerOf} from "document-model";
 const action=BoardV2.actions.renameBoard({title:"Browser edit"});
 const next=reduceOne(BoardV2.utils.createDocument(),{action,id:action.id,timestampUtcMs:action.timestampUtcMs,index:0,hash:"",skip:0},()=>stateReducerOf(BoardV2.reducer));
 window.outcome={version:BoardV2.version,title:next.state.global.title,kind:next.state.global.history.at(-1).__typename};`,
  );
  const bundle = await build({
    entryPoints: [entry],
    bundle: true,
    platform: "browser",
    write: false,
    format: "iife",
    define: { "process.env.NODE_ENV": '"production"' },
  });
  for (const name of (process.env.PH_BROWSER ?? "chromium").split(",")) {
    const engine = await launch(name);
    try {
      const page = await engine.newPage();
      const errors = [];
      page.on("pageerror", (err) => errors.push(err.message.slice(0, 200)));
      await page.route("**/*", (route) =>
        route.fulfill({
          contentType: "text/html",
          body: "<!doctype html><title>Powerhouse</title>",
        }),
      );
      await page.goto("http://localhost/");
      await page.addScriptTag({ content: bundle.outputFiles[0].text });
      const result = await page.evaluate(() => window.outcome);
      assert.deepEqual(errors, []);
      assert.deepEqual(result, {
        version: 2,
        title: "Browser edit",
        kind: "BoardRenamed",
      });
    } finally {
      await engine.close();
    }
  }
  console.log(
    "PASS  npm family runs offline in a browser with no Node builtins or Wasm asset endpoint",
  );
}
try {
  const kit = await consumer();
  if (process.argv.includes("--browser")) await browser();
  else await mixed(kit);
} finally {
  await rm(cwd, { recursive: true, force: true });
}
