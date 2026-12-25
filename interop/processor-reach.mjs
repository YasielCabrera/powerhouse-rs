// One package with processors runs in a TypeScript Reactor and in the Rust
// Switchboard. The processors of each drive must receive the same operations:
// those of their drive, of the other drives and of documents outside a drive.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { processorFactory } from "./everything.ts";
import { until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";

const run = promisify(execFile);
const DRIVE = "powerhouse/reactor-drive";
const base = resolve("target/verification");
await mkdir(base, { recursive: true });
const root = await mkdtemp(join(base, "processor-reach-"));

async function rust(output) {
  const recipe = join(root, "recipe.json");
  await writeFile(
    recipe,
    JSON.stringify({
      name: "@example/everything",
      models: [],
      extensions: [
        {
          kind: "processor",
          export: "processorFactory",
          options: { config: { output } },
        },
      ],
    }),
  );
  const path = join(root, "package");
  await run(
    "target/debug/ph-rs",
    ["package", "import", "interop/everything.ts", path, "--recipe", recipe],
    { timeout: 60000 },
  );
  const args = ["--memory", "--port", "0", "--examples"];
  const child = spawn(
    resolve("target/debug/ph-switchboard"),
    [...args, "--package", join(path, "powerhouse.json")],
    { stdio: ["ignore", "pipe", "inherit"] },
  );
  const closed = once(child, "exit");
  const lines = createInterface({ input: child.stdout });
  const first = await lines[Symbol.asyncIterator]().next();
  assert(!first.done, "Switchboard did not start");
  const url = JSON.parse(first.value).url + "/graphql/r";
  return {
    url,
    first: await create(url, DRIVE),
    async close() {
      lines.close();
      const running = child.exitCode === null;
      if (running && !(await requestStop(child.pid))) child.kill();
      const [code] = await closed;
      assert.equal(code, 0, "shutdown failed");
    },
  };
}

async function typescript(output) {
  const server = await startServer([reactorDriveDocumentModelModule], DRIVE);
  await server.module.processorManager.registerFactory(
    "everything",
    processorFactory({ config: new Map([["output", output]]) }),
  );
  return { url: server.url, first: server.driveId, close: server.close };
}

async function mutate(url, field) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: `mutation { result: ${field} }` }),
    signal: AbortSignal.timeout(10000),
  });
  const { data, errors } = await response.json();
  assert.equal(errors, undefined, JSON.stringify(errors));
  return data.result;
}

async function create(url, type, drive) {
  const field = `createEmptyDocument(documentType:"${type}"){id}`;
  const { id } = await mutate(url, field);
  if (drive) {
    const link = `sourceIdOrSlug:"${drive}",targetIdOrSlug:"${id}"`;
    await mutate(url, `addRelationship(${link},relationshipType:"child"){id}`);
  }
  return id;
}

/** Edit one server, and return what each processor of each drive received. */
async function play(start, name) {
  const output = join(root, name + ".jsonl");
  await writeFile(output, "");
  const server = await start(output);
  try {
    const { url } = server;
    const ids = { first: server.first };
    const rename = (key, text) =>
      mutate(
        url,
        `renameDocument(documentIdOrSlug:"${ids[key]}",name:"${text}"){id}`,
      );
    const remove = (key) =>
      mutate(url, `deleteDocument(idOrSlug:"${ids[key]}",propagate:ORPHAN)`);
    async function received() {
      const labels = Object.fromEntries(
        Object.entries(ids).map(([key, id]) => [id, key]),
      );
      const lists = {};
      for (const line of (await readFile(output, "utf8")).split("\n")) {
        if (!line) continue;
        const row = JSON.parse(line);
        const list = (lists[`${labels[row.drive]}: ${row.processor}`] ??= []);
        list.push(
          row.document
            ? [labels[row.document], row.scope, row.index, row.type].join(" ")
            : row.type,
        );
      }
      return lists;
    }
    /** Wait until this is the last entry of the processors of these drives. */
    const settled = (entry, ...drives) =>
      until(async () => {
        const lists = await received();
        for (const drive of drives)
          for (const processor of ["all", "from now"])
            assert.equal(lists[`${drive}: ${processor}`]?.at(-1), entry);
      }, `${entry} in ${name}`);

    ids.outside = await create(url, "lab/sprint");
    await rename("outside", "before the drives");
    ids.left = await create(url, DRIVE);
    ids.inLeft = await create(url, "lab/sprint", ids.left);
    ids.right = await create(url, DRIVE);
    ids.inRight = await create(url, "lab/sprint", ids.right);
    await rename("inLeft", "in the left drive");
    await rename("inRight", "in the right drive");
    await rename("outside", "in no drive");
    await settled("outside global 1 SET_NAME", "first", "left", "right");
    await remove("left");
    await settled("closed", "left");
    await rename("outside", "after the deletion");
    await settled("outside global 2 SET_NAME", "first", "right");
    await remove("outside");
    return await until(async () => {
      const lists = await received();
      for (const [key, list] of Object.entries(lists)) {
        const last = key.startsWith("left")
          ? /^closed$/
          : /^outside .* DELETE_/;
        assert.match(list.at(-1), last);
      }
      return lists;
    }, "the last deletion in " + name);
  } finally {
    await server.close();
  }
}

try {
  // Both end before the folder with their output goes away.
  const runs = await Promise.allSettled([
    play(typescript, "typescript"),
    play(rust, "rust"),
  ]);
  for (const { reason } of runs) if (reason) throw reason;
  const [expected, actual] = runs.map(({ value }) => value);
  // The TypeScript server makes this drive before it has the package, so
  // "now" is another moment there.
  for (const lists of [expected, actual]) delete lists["first: from now"];
  assert.deepEqual(actual, expected);
} finally {
  await rm(root, { recursive: true, force: true, maxRetries: 5 });
}
console.log("PASS the processors of each drive receive the same operations");
