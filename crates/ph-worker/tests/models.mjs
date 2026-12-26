// The models of packages in the Worker: compiled into the program, as
// WebAssembly in its interpreter, and as JavaScript in QuickJS.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/models.mjs [--no-build]
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { bundle } from "../../ph-model-js/bundle.mjs";
import { check, finish, OPEN } from "./harness.mjs";

const target = resolve("target");
const cargo = (...args) =>
  execFileSync(
    "cargo",
    [args.shift(), "--quiet", "--locked", "--target-dir", target, ...args],
    { stdio: "inherit" },
  );
if (!process.argv.includes("--no-build")) {
  const wasm = ["--release", "--target", "wasm32-unknown-unknown"];
  const guest = ["--features", "ph-model/guest", "--example", "example_models"];
  cargo("build", "-p", "ph-examples", ...guest, ...wasm);
  const lock = ["--features", "quickjs", "--example", "lock"];
  cargo("build", "-p", "ph-packages", ...lock);
}

const files = mkdtempSync(join(tmpdir(), "ph-models-"));
const suite = (name) => readFileSync(`contracts/models/${name}.json`, "utf8");

/** Approve these files as `ph-rs package lock` does. */
function lock(name, runtime, entry, selector = "-") {
  const program = process.platform === "win32" ? "lock.exe" : "lock";
  const manifest = execFileSync(
    join(target, "debug/examples", program),
    [name, runtime, entry, selector],
    { cwd: files },
  ).toString();
  const encode = (path) => readFileSync(join(files, path)).toString("base64");
  const paths = JSON.parse(manifest).artifacts.map(({ path }) => path);
  return {
    manifest: Buffer.from(manifest).toString("base64"),
    files: Object.fromEntries(paths.map((path) => [path, encode(path)])),
  };
}
async function script(name, source, selected) {
  await bundle(source, selected, join(files, name + ".js"));
  return lock("test/" + name, "quickjs", name + ".js");
}

/** Sends a file of cases to the models of the server. */
async function cases(host, name) {
  const answer = await host.fetch("/test/cases", {
    method: "POST",
    body: suite(name),
  });
  const text = await answer.text();
  assert.equal(answer.status, 200, text);
  assert.equal(JSON.parse(text).status, "PASS");
}
const without = { ...OPEN, node: { ...OPEN.node, examples: false } };
const create = async (host, type) => {
  const { createEmptyDocument } = await host.query(
    `mutation ($type: String!) { createEmptyDocument(documentType: $type) { id } }`,
    { type },
  );
  return createEmptyDocument.id;
};
const action = (type, input = {}) => ({ type, scope: "global", input });
const send = (host, id, ...actions) =>
  host.query(
    `mutation ($id: String!, $actions: [JSONObject!]!) {
      mutateDocument(documentIdentifier: $id, actions: $actions) { id }
    }`,
    { id, actions },
  );
async function hashes(host, id) {
  const { documentOperations } = await host.query(
    `query ($id: String!) {
      documentOperations(filter: { documentId: $id, scopes: ["global"] },
        paging: { limit: 100 }) { items { index hash error action { type } } }
    }`,
    { id },
  );
  return documentOperations.items.map(
    ({ index, hash, error, action: { type } }) => [index, type, hash, error],
  );
}

const EDITS = [
  action("RENAME_SPRINT", { name: "Release • 東京" }),
  action("ADD_TASK", { id: "a", title: "One" }),
  action("ADD_TASK", { id: "b", title: "Two 🚀" }),
  action("SET_GOAL", { goal: "Ship" }),
];
const DOUBLE = action("ADD_TASK", { id: "a", title: "Again" });

try {
  copyFileSync(
    join(target, "wasm32-unknown-unknown/release/examples/example_models.wasm"),
    join(files, "examples.wasm"),
  );
  const javascript = [
    await script("sprint", "./interop/sprint.ts", "Sprint"),
    await script("ledger", "./interop/reference-ledger.ts", "ReferenceLedger"),
    await script("form", "./interop/form.ts", "Form"),
    await script(
      "quota",
      "./crates/ph-model-js/tests/fixtures/family.ts",
      "family",
    ),
  ];
  const careless = await script(
    "careless",
    "./crates/ph-worker/tests/careless.ts",
    "Careless",
  );

  const found = {};
  const contracts = (name, settings, packages, suites) =>
    check(`Model cases, ${name}`, settings, async (host) => {
      await host.supply(packages);
      for (const name of suites) await cases(host, name);
      const id = await create(host, "lab/sprint");
      await send(host, id, ...EDITS);
      await send(host, id, DOUBLE);
      found[name] = await hashes(host, id);
      const [, type, , error] = found[name].at(-1);
      assert.deepEqual([type, error], ["ADD_TASK", "DuplicateTask"]);
      return suites.join(", ");
    });
  // Both models of the program are Rust, and their guests export equal names.
  await contracts("Rust", OPEN, [], ["sprint", "ledger"]);
  await contracts(
    "WebAssembly",
    without,
    [lock("test/examples", "wasm", "examples.wasm")],
    ["sprint", "ledger"],
  );
  await contracts("JavaScript", without, javascript, [
    "sprint",
    "ledger",
    "defaults",
    "quota",
  ]);
  await check("Equal hashes in each engine", OPEN, async () => {
    assert(found.Rust?.length >= EDITS.length);
    assert.deepEqual(found.WebAssembly, found.Rust);
    assert.deepEqual(found.JavaScript, found.Rust);
  });

  await check("A reducer without an end", without, async (host) => {
    await host.supply([careless]);
    const id = await create(host, "test/careless");
    const text = async () => (await host.read(id)).text;
    await send(host, id, action("SET_TEXT", { text: "before" }));
    const before = await host.usage();
    const times = [];
    for (const [type, reason] of [
      ["LOOP", /the model timed out.*callSeconds/s],
      ["SEARCH", /the model timed out.*callSeconds/s],
      ["SCAN", /the model timed out.*callSeconds/s],
      ["FILL", /out of memory.*workerMemoryMb.*32 MB|32 MB.*workerMemoryMb/s],
      ["NEST", /QuickJS/],
    ]) {
      const started = performance.now();
      await assert.rejects(send(host, id, action(type)), reason);
      times.push(`${type} ${Math.round(performance.now() - started)} ms`);
      assert.equal(await text(), "before");
      await send(host, id, action("SET_TEXT", { text: type }));
      await send(host, id, action("SET_TEXT", { text: "before" }));
    }
    // This one is an error of the reducer, as in Node. The history has it.
    await send(host, id, action("RECURSE"));
    assert.match((await hashes(host, id)).at(-1)[3], /call stack/);
    const after = await host.usage();
    assert.equal(after.number, before.number, "the object started again");
    assert.equal(await text(), "before");
    return times.join(", ");
  });

  await check("Hashes, bytes and the clock", without, async (host) => {
    await host.supply([careless]);
    const id = await create(host, "test/careless");
    const time = 1_700_000_000_123;
    const timestampUtcMs = new Date(time).toISOString();
    await send(host, id, { ...action("SIGN"), id: "1", timestampUtcMs });
    const digest = createHash("sha256").update("añ€").digest("hex");
    const bytes = Buffer.from("añ€").toString("base64");
    assert.equal((await host.read(id)).text, `${digest} ${bytes} ${time}`);
  });

  await check("Engines that make room", without, async (host) => {
    await host.supply([...javascript, careless]);
    const ids = {};
    for (const type of ["lab/sprint", "test/careless"])
      ids[type] = await create(host, type);
    let most = 0;
    for (let round = 0; round < 3; round++) {
      for (const name of ["sprint", "ledger", "defaults", "quota"]) {
        await cases(host, name);
        most = Math.max(most, (await host.usage()).engines);
      }
      await send(host, ids["lab/sprint"], EDITS[0]);
      await send(
        host,
        ids["test/careless"],
        action("SET_TEXT", { text: String(round) }),
      );
    }
    assert.equal((await host.read(ids["test/careless"])).text, "2");
    assert(most <= 24 * 2 ** 20 + 40 * 2 ** 20, `${most} bytes`);
    return `${(most / 2 ** 20).toFixed(1)} MB`;
  });

  await check("1,000 actions of a JavaScript model", without, async (host) => {
    await host.supply(javascript);
    const id = await create(host, "lab/sprint");
    await send(host, id, ...EDITS);
    const thousand = async (edit) => {
      const started = performance.now();
      for (let batch = 0; batch < 10; batch++)
        await send(
          host,
          id,
          ...Array.from({ length: 100 }, (_, n) => edit(batch * 100 + n)),
        );
      return Math.round(performance.now() - started);
    };
    const small = await thousand((n) =>
      action("RENAME_SPRINT", { name: `Edit ${n}` }),
    );
    // The state gets larger with each of these.
    const growing = await thousand((n) =>
      action("ADD_TASK", { id: `task-${n}`, title: `Task ${n}` }),
    );
    const { name, tasks } = await host.read(id);
    assert.deepEqual([name, tasks.length], ["Edit 999", 1002]);
    // The goal is 3 seconds. A busy computer may need longer.
    assert(small < 30_000, `${small} ms`);
    return `${small} ms, and ${growing} ms for a list that grows`;
  });

  await check("A model that needs Node", without, async (host) => {
    await host.supply([careless]);
    const id = await create(host, "test/careless");
    const packed = structuredClone(careless);
    const manifest = JSON.parse(Buffer.from(packed.manifest, "base64"));
    manifest.models[0].runtime = "node";
    packed.manifest = Buffer.from(JSON.stringify(manifest)).toString("base64");
    // The server runs without this package, and its documents can be read.
    await host.supply([packed, ...javascript]);
    const ready = await host.fetch("/ready");
    assert.equal(ready.status, 200);
    assert.match(await ready.text(), /the package test\/careless is set aside/);
    assert.match(host.server.log(), /test\/careless need Node.*QuickJS/);
    assert.equal((await host.read(id)).text, "");
    await assert.rejects(send(host, id, action("SET_TEXT", { text: "a" })));
    await create(host, "lab/sprint");
  });
} finally {
  rmSync(files, { recursive: true, force: true, maxRetries: 10 });
}
finish();
