// Real TypeScript and Rust reactors store the same rows for reducers that
// throw, return values outside JSON or break their state schema. The Node,
// QuickJS and browser hosts run the same case file. `--record` writes the
// TypeScript observations to it.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { copyFile, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";
import {
  ChannelScheme,
  ReactorBuilder,
  ReactorClientBuilder,
} from "@powerhousedao/reactor";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { createZip } from "@powerhousedao/shared/document-model";
import { ConsoleLogger } from "document-model";
import { Reducers } from "./reducers.ts";

const run = promisify(execFile);
const path = new URL("./reducer-cases.json", import.meta.url);
const cases = JSON.parse(await readFile(path, "utf8"));
const action = ({ type, input }) => ({
  id: randomUUID(),
  timestampUtcMs: new Date().toISOString(),
  scope: "global",
  type,
  input,
});

/** What peers compare: the row's error, and the state and hash after it. */
const observe = ({ operation, state }) => ({
  error: operation.error ?? null,
  hash: operation.hash,
  state: JSON.parse(JSON.stringify(state)),
});

/** Compare stored rows. The per-row states are in the hashes. */
const check = (rows, label) => {
  assert.equal(rows.length, cases.rows.length, label);
  cases.rows.forEach(({ name, expect }, i) => {
    const { error, hash } = rows[i].operation ?? rows[i];
    assert.deepEqual(
      { error: error ?? null, hash },
      { error: expect.error, hash: expect.hash },
      label + ": " + name,
    );
  });
};

const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const logger = new ConsoleLogger(["reactor"]);
logger.level = "error";
logger.error = () => {};
const { reactorModule, read, write } = await new ReactorClientBuilder()
  .withReactorBuilder(
    new ReactorBuilder()
      .withLogger(logger)
      .withChannelScheme(ChannelScheme.CONNECT)
      .withExecutorConfig({ signatureVerification: "enforce" })
      .withDocumentModelSources([Reducers]),
  )
  .withSigner(
    new RenownCryptoSigner(keys, "Reducers", {
      address: "0xabc",
      networkId: "eip155",
      chainId: 1,
    }),
  )
  .buildModule();
let archive;
try {
  const draft = await read.newDocument(cases.model, { name: "Cases" });
  await (
    await write.create(draft)
  ).readable;
  const { id } = draft.header;
  const execute = async (row) =>
    (await write.execute(id, "main", [action(row)])).readable;
  const history = async () =>
    (await reactorModule.reactor.getOperations(id)).global.results;
  const rows = [];
  for (const row of cases.rows) {
    await execute(row);
    rows.push(
      observe({
        operation: (await history()).at(-1),
        state: (await read.get(id)).state.global,
      }),
    );
  }
  // JSON has no form for these. TypeScript stores no operation either.
  await assert.rejects(execute({ type: "OVERFLOW", input: {} }), /BigInt/);
  assert.equal((await history()).length, cases.rows.length);
  if (process.argv.includes("--record")) {
    cases.rows.forEach((row, i) => Object.assign(row, { expect: rows[i] }));
    await writeFile(path, JSON.stringify(cases, null, 2) + "\n");
  }
  cases.rows.forEach((row, i) =>
    assert.deepEqual(rows[i], row.expect, "TypeScript: " + row.name),
  );
  const document = await read.get(id);
  archive = {
    id,
    bytes: await createZip({
      ...document,
      operations: Object.fromEntries(
        Object.entries(await reactorModule.reactor.getOperations(id)).map(
          ([scope, page]) => [scope, page.results],
        ),
      ),
    }),
  };
} finally {
  await reactorModule.reactor.kill?.().completed;
}
console.log("TypeScript stores " + cases.rows.length + " expected rows");

const ph = resolve("target/debug/ph-rs");
const dir = await mkdtemp(resolve("target/reducers-"));
try {
  const cli = async (...args) =>
    JSON.parse(
      (await run(ph, args, { cwd: dir, timeout: 60_000 })).stdout || "null",
    );
  await writeFile(join(dir, "cases.phd"), archive.bytes);
  await copyFile("interop/reducers.ts", join(dir, "reducers.ts"));
  await cli("package", "import", "./reducers.ts", "bundle", "--name", "@t/r");
  const manifest = "bundle/powerhouse.json";
  const rust = (...args) =>
    cli("--data-dir", "store", "--package", manifest, ...args);
  const last = cases.rows.at(-1).expect.state;
  assert.deepEqual(
    (await rust("document", "import", "cases.phd")).state.global,
    last,
  );
  const imported = await rust(
    "document",
    "history",
    archive.id,
    "--scope",
    "global",
  );
  check(imported, "Rust import");
  console.log("ph-rs document import stores the same rows");

  const server = spawn(
    resolve("target/debug/ph-switchboard"),
    ["--memory", "--port", "0", "--no-examples", "--package", manifest],
    { cwd: dir, stdio: ["ignore", "pipe", "inherit"] },
  );
  const stopped = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  try {
    const [line] = await once(lines, "line", {
      signal: AbortSignal.timeout(30_000),
    });
    const { url } = JSON.parse(line);
    const gql = async (query, variables) => {
      const response = await fetch(url + "/graphql/r", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ query, variables }),
        signal: AbortSignal.timeout(30_000),
      });
      return response.json();
    };
    const create = async () =>
      (
        await gql(
          "mutation($type:String!){createEmptyDocument(documentType:$type){id}}",
          { type: cases.model },
        )
      ).data.createEmptyDocument.id;
    const execute = (id, row) =>
      gql(
        "mutation($id:String!,$actions:[ActionInput!]!){execute(documentIdOrSlug:$id,actions:$actions){id}}",
        { id, actions: [action(row)] },
      );
    const history = async (id) =>
      (
        await gql(
          'query($id:String!){documentOperations(filter:{documentIdOrSlug:$id,scopes:["global"]}){items{error hash}}}',
          { id },
        )
      ).data.documentOperations.items;
    const [id, other] = [await create(), await create()];
    for (const row of cases.rows) await execute(id, row);
    check(await history(id), "Rust server");
    for (const [type, cause] of [
      ["OVERFLOW", /BigInt/],
      ["EXIT", /exited/],
    ]) {
      const failed = await execute(id, { type, input: {} });
      assert.match(JSON.stringify(failed.errors), cause);
      const next = await execute(other, { type: "BUMP", input: {} });
      assert.equal(next.errors, undefined, JSON.stringify(next.errors));
    }
    assert.equal((await history(id)).length, cases.rows.length);
    assert.equal((await fetch(url + "/ready")).status, 200);
  } finally {
    lines.close();
    // A signal on Windows would leave the model process in this folder.
    if (!(await requestStop(server.pid))) server.kill();
    await stopped;
  }
  console.log("A Rust server stores the same rows and outlives a stopped host");
} finally {
  await rm(dir, { recursive: true, force: true });
}
