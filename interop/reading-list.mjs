// Rebuild the Academy's code-first project across the two published
// exercise states in a disposable consumer. The source checkout is read-only.
import { cp, mkdir, mkdtemp, rm } from "node:fs/promises";
import { resolve, join } from "node:path";
import { pathToFileURL } from "node:url";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import assert from "node:assert/strict";
import { startConnect } from "./server.ts";
import { until } from "./mesh-peer.mjs";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { readFileSync } from "node:fs";
import { unzipSync } from "fflate";
import { hashDocumentStateForScope } from "document-model";
const driveModel = loadRustModel(
  readFileSync(
    "target/wasm32-unknown-unknown/release/examples/reactor_drive_model.wasm",
  ),
);
const source = process.env.PH_TS_SOURCE;
assert.ok(source, "set PH_TS_SOURCE to a TypeScript checkout");
const fixtures = resolve(source, "apps/academy/evals");
const cwd = await mkdtemp(resolve("target/reading-list-"));
const ph = resolve("target/debug/ph-rs");
const command = async (...args) =>
  JSON.parse(
    (await promisify(execFile)(ph, args, { cwd, timeout: 60_000 })).stdout,
  );
const options = ["--data-dir", "data", "--no-examples"];
const run = (bundle, ...args) =>
  command(...options, "--package", bundle + "/powerhouse.json", ...args);
const build = (src, name) =>
  command("package", "import", src, name, "--name", "@sample/reading-list");
const book = { id: "one", title: "Rendezvous", author: "A. Lee" };
const model = "project/reading-list";
try {
  const setup = join(cwd, "project");
  await mkdir(setup);
  await cp(
    join(fixtures, "states/reading-list/files/document-models/reading-list/v1"),
    join(setup, "v1"),
    { recursive: true },
  );
  const previous = await build("project/v1", "first");
  assert.equal(previous.models.length, 1);
  const drive = (
    await run(
      "first",
      "document",
      "create",
      "powerhouse/reactor-drive",
      "Library",
    )
  ).header.id;
  const doc = (
    await run("first", "document", "create", model, "Books", "--drive", drive)
  ).header.id;
  await run(
    "first",
    "document",
    "apply",
    doc,
    "ADD_BOOK",
    JSON.stringify(book),
  );
  assert.deepEqual(
    (await run("first", "document", "get", doc)).state.global.books,
    [book],
  );
  console.log(
    "PASS  Academy reading list v1 stored and reopened by the Rust CLI",
  );
  await cp(
    join(
      fixtures,
      "tasks/add-a-version/solution/files/document-models/reading-list",
    ),
    setup,
    { recursive: true },
  );
  const updated = await build("project", "latest");
  assert.equal(updated.models.length, 2);
  const before = await run("latest", "document", "get", doc);
  assert.equal(before.state.document.version, 1);
  const after = await run("latest", "document", "upgrade", doc, "2");
  assert.equal(after.state.document.version, 2);
  const books = [{ ...book, year: 0 }];
  assert.deepEqual(after.state.global.books, books);
  // Read clients return a snapshot with no operation tail. The exported
  // archive also retains the migrated base for full replay.
  assert.deepEqual(after.initialState.global.books, books);
  assert.deepEqual(after.operations.global, []);
  await run("latest", "document", "export", doc, "books.zip");
  const archive = unzipSync(readFileSync(join(cwd, "books.zip")));
  const json = (name) => JSON.parse(new TextDecoder().decode(archive[name]));
  assert.deepEqual(json("state.json").global.books, []);
  assert.deepEqual(json("current-state.json").global.books, books);
  assert.equal(json("operations.json").global[0].action.type, "ADD_BOOK");
  // The old code can still read the document, but it cannot change it.
  const old = await run("first", "document", "get", doc);
  assert.deepEqual(old.state.global.books, books);
  const two = { id: "two", title: "Pines", author: "C. Zhou", year: 2024 };
  await assert.rejects(
    run("first", "document", "apply", doc, "ADD_BOOK", JSON.stringify(two)),
    /ModelUnavailable/,
  );
  books.push(two);
  await run(
    "latest",
    "document",
    "apply",
    doc,
    "ADD_BOOK",
    JSON.stringify(two),
  );
  const recorded = await run("latest", "document", "get", doc);
  assert.equal((await run("latest", "doctor")).verifiedDocuments, 2);
  console.log(
    "PASS  v2 migration preserved v1 edits, kept old code read only and verified fresh replay",
  );
  const { ReadingListV1, ReadingListV2, readingListUpgradeManifest } =
    await import(pathToFileURL(join(cwd, "latest/server-0.mjs")));
  const sb = spawn(
    resolve("target/debug/ph-switchboard"),
    [...options, "--port", "0", "--package", "latest/powerhouse.json"],
    { cwd, stdio: ["ignore", "pipe", "inherit"] },
  );
  const done = once(sb, "exit");
  const lines = createInterface({ input: sb.stdout });
  let peer;
  try {
    const [line] = await once(lines, "line", {
      signal: AbortSignal.timeout(25_000),
    });
    const url = JSON.parse(line).url + "/graphql/r";
    peer = await startConnect(
      url,
      drive,
      [driveModel, ReadingListV1, ReadingListV2],
      undefined,
      [readingListUpgradeManifest],
    );
    await until(async () => {
      const snapshot = await peer.read.get(doc);
      assert.equal(snapshot.state.document.version, 2);
      assert.deepEqual(snapshot.state.global.books, books);
      assert.deepEqual(
        snapshot.initialState.global.books,
        recorded.initialState.global.books,
      );
      assert.deepEqual(snapshot.operations.global, recorded.operations.global);
    }, "TS replay of historical upgrade");
    const three = {
      id: "three",
      title: "Seasons",
      author: "D. Bell",
      year: 2012,
    };
    await (
      await peer.write.execute(doc, "main", [
        ReadingListV2.actions.addBook(three),
      ])
    ).readable;
    books.push(three);
    const hash = hashDocumentStateForScope(await peer.read.get(doc));
    await until(async () => {
      const res = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          query:
            'query($id:String!){document(idOrSlug:$id){document{state operations(filter:{scopes:["global"]}){items{hash}}}}}',
          variables: { id: doc },
        }),
      });
      const body = await res.json();
      assert.equal(body.errors, undefined);
      const snapshot = body.data.document.document;
      assert.deepEqual(snapshot.state.global.books, books);
      assert.equal(snapshot.operations.items.at(-1).hash, hash);
    }, "v2 native and JS hash");
  } finally {
    await peer?.close();
    lines.close();
    sb.kill();
    await done;
  }
  assert.deepEqual(
    (await run("latest", "document", "get", doc)).state.global.books,
    books,
  );
  assert.equal((await run("latest", "doctor")).verifiedDocuments, 2);
  console.log(
    "PASS  TypeScript peer replayed the family and wrote v2 to Rust, matching the hash across a cold restart",
  );
} finally {
  await rm(cwd, { recursive: true, force: true });
}
