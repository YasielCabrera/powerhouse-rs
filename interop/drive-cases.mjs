// TypeScript and Rust peers end with the same drives. `--record` writes what a
// real TypeScript Reactor stores and lists for drive-cases.json. Without it,
// the script checks that record, imports the TypeScript archive in Rust,
// synchronizes both drive types and merges edits that were made at the same time.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import {
  createZip,
  hashDocumentStateForScope,
} from "@powerhousedao/shared/document-model";
import { driveDocumentModelModule } from "@powerhousedao/shared/document-drive";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { rust, until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";

const LEGACY = "powerhouse/document-drive";
const REACTOR = "powerhouse/reactor-drive";
const FILE = "lab/sprint";
const models = [driveDocumentModelModule, reactorDriveDocumentModelModule];
const path = new URL("./drive-cases.json", import.meta.url);
const cases = JSON.parse(await readFile(path, "utf8"));
const record = process.argv.includes("--record");
const plain = (value) => JSON.parse(JSON.stringify(value));
// Equal timestamps are ordered by the random action id, so never make two.
let clock = 0;
const action = ({ type, input, scope }) => ({
  id: randomUUID(),
  timestampUtcMs: new Date(
    (clock = Math.max(clock + 1, Date.now())),
  ).toISOString(),
  scope,
  type,
  input,
});

/** Run actions as one job, after every timestamp that is already in use. */
async function execute(ts, id, ...actions) {
  while (Date.now() <= clock + 1) await delay(1);
  await (
    await ts.write.execute(id, "main", actions.map(action))
  ).readable;
}
async function history(ts, id) {
  return Object.fromEntries(
    Object.entries(await ts.module.reactor.getOperations(id)).map(
      ([scope, page]) => [scope, page.results],
    ),
  );
}
const edge = (drive, id, parent) => ({
  sourceId: drive,
  targetId: id,
  relationshipType: "drive/child",
  metadata: { kind: "file", parentFolderId: parent, documentType: FILE },
});
/** Turn a step of a Reactor Drive history into what a TypeScript client sends. */
async function step(ts, drive, ids, value) {
  const link = (type, id, parent = null) => ({
    scope: "document",
    type,
    input: edge(drive, ids[id], parent),
  });
  if (value.type) {
    await execute(ts, drive, { scope: "document", ...value });
  } else if (value.file) {
    await delay(2);
    const draft = await ts.read.newDocument(FILE, { name: value.name });
    draft.header.name = value.name;
    await (
      await ts.write.create(draft)
    ).readable;
    ids[value.file] = draft.header.id;
    await execute(
      ts,
      drive,
      link("ADD_RELATIONSHIP", value.file, value.parent),
    );
  } else if (value.rename) {
    await delay(2);
    await (
      await ts.write.rename(ids[value.rename], value.name)
    ).readable;
  } else if (value.move) {
    await execute(
      ts,
      drive,
      link("REMOVE_RELATIONSHIP", value.move),
      link("ADD_RELATIONSHIP", value.move, value.parent),
    );
  } else {
    const id = value.unlink ?? value.remove;
    await execute(ts, drive, link("REMOVE_RELATIONSHIP", id));
    if (value.remove) await (await ts.write.deleteDocument(ids[id])).readable;
  }
}
const row = ({ id, name, kind, parentFolder }) => ({
  id,
  name,
  kind,
  parentFolder,
});
const list = async (ts, drive, ids = {}) => {
  const alias = Object.fromEntries(Object.entries(ids).map(([k, v]) => [v, k]));
  return plain((await ts.driveNodes.listAll(drive)).map(row)).map((node) => ({
    ...node,
    id: alias[node.id] ?? node.id,
  }));
};

async function documentDrive(ts) {
  const created = await ts.write.drives.create({
    global: { name: cases.documentDrive.name, icon: null },
  });
  const drive = (await created.document()).header.id;
  const rows = [];
  for (const value of cases.documentDrive.rows) {
    const scope = value.scope ?? "global";
    await execute(ts, drive, { ...value, scope });
    const { error, hash } = (await history(ts, drive))[scope].at(-1);
    rows.push({ error: error ?? null, hash });
  }
  const document = await ts.read.get(drive);
  const { global, local } = plain(document.state);
  const order = (await (await ts.write.createEmpty(LEGACY)).document()).header
    .id;
  await execute(
    ts,
    order,
    ...cases.documentDrive.ids.added.map((id) => ({
      scope: "global",
      type: "ADD_FOLDER",
      input: { id, name: "Docs", parentFolder: null },
    })),
  );
  const sorted = (await ts.read.get(order)).state.global.nodes.map((n) => n.id);
  return {
    drive,
    observed: { rows, global, local, sorted },
    document: { ...document, operations: await history(ts, drive) },
  };
}
async function reactorDrive(ts, steps) {
  const drive = (await (await ts.write.createEmpty(REACTOR)).document()).header
    .id;
  const ids = {};
  const listings = [];
  for (const value of steps) {
    await step(ts, drive, ids, value);
    listings.push(await list(ts, drive, ids));
  }
  const operations = Object.values(await history(ts, drive)).flat();
  assert.deepEqual(
    operations.filter((op) => op.error),
    [],
    "a Reactor Drive refuses nothing",
  );
  return { drive, ids, listings };
}

const text = (value) => JSON.stringify(value, null, 2) + "\n";
/** Every row with its result. The document scope has no state to hash. */
const results = (rows) =>
  rows
    .map(({ id, scope, type, error, hash }) => ({
      id,
      type,
      error: error || null,
      hash: scope === "document" ? null : hash,
    }))
    .toSorted((a, b) => (a.id < b.id ? -1 : 1));

async function sameRows(ts, node, id) {
  const expected = Object.values(await history(ts, id))
    .flat()
    .map((op) => ({ ...op, scope: op.action.scope, type: op.action.type }));
  assert.deepEqual(results(await node.call("rows", { id })), results(expected));
}
/** Same nodes in the same folders. Numbers can differ, see the guide. */
const structure = (nodes) =>
  nodes
    .map((node) => ({ ...row(node), name: node.name.replace(/ \(\d+\)$/, "") }))
    .toSorted((a, b) => (a.id < b.id ? -1 : 1));

/** The Rust peer gets each finished drive and lists it by itself. */
async function synchronized(ts, node, legacy, drives) {
  await node.sync(randomUUID(), ts, legacy.drive);
  await sameRows(ts, node, legacy.drive);
  const { global, local } = await node.call("state", { id: legacy.drive });
  assert.deepEqual(
    { global, local },
    {
      global: legacy.observed.global,
      local: legacy.observed.local,
    },
  );
  for (const { name, drive } of drives) {
    await node.sync(randomUUID(), ts, drive);
    await sameRows(ts, node, drive);
    const rust = (await node.call("listing", { id: drive })).map(row);
    const expected = await list(ts, drive);
    // Rust leaves out a file that has no document on this peer.
    const known = [];
    for (const item of expected)
      if (item.kind === "folder" || (await node.get(item.id))) known.push(item);
    if (known.length < expected.length)
      assert.deepEqual(structure(rust), structure(known), name);
    else assert.deepEqual(rust, expected, name);
  }
}

/** The same random edits for every run. */
function random(seed) {
  let state = seed;
  return (count) => {
    state = (Math.imul(state, 1103515245) + 12345) & 0x7fffffff;
    return (state >> 8) % count;
  };
}
const NODES = ["a", "b", "c", "d", "e", "f"];
const NAMES = ["Docs", "Docs", "Plans", "Notes"];
function reactorEdit(pick) {
  const folderId = NODES[pick(NODES.length)];
  const parentFolderId = [null, "missing", ...NODES][pick(NODES.length + 2)];
  const name = NAMES[pick(NAMES.length)];
  const edits = [
    ["ADD_FOLDER", { folderId, name, parentFolderId }],
    ["ADD_FOLDER", { folderId, name, parentFolderId }],
    ["UPDATE_FOLDER", { folderId, name }],
    ["UPDATE_FOLDER", { folderId, parentFolderId }],
    ["REMOVE_FOLDER", { folderId }],
  ];
  const [type, input] = edits[pick(edits.length)];
  return { scope: "document", type, input };
}
function documentEdit(pick) {
  const id = NODES[pick(NODES.length)];
  const target = [null, "missing", ...NODES][pick(NODES.length + 2)];
  const name = NAMES[pick(NAMES.length)];
  const documentType = FILE;
  const edits = [
    ["ADD_FOLDER", { id, name, parentFolder: target }],
    ["ADD_FOLDER", { id, name, parentFolder: target }],
    ["ADD_FILE", { id, name, parentFolder: target, documentType }],
    ["UPDATE_NODE", { id, name }],
    ["MOVE_NODE", { srcFolder: id, targetParentFolder: target }],
    ["MOVE_NODE", { srcFolder: id, targetParentFolder: target }],
    [
      "COPY_NODE",
      { srcId: id, targetId: `${id}2`, targetParentFolder: target },
    ],
    ["DELETE_NODE", { id }],
  ];
  const [type, input] = edits[pick(edits.length)];
  return { scope: "global", type, input };
}
/** Both peers edit one drive without seeing each other, then exchange rows. */
async function concurrent(ts, node, drive, edit, seed) {
  const pick = random(seed);
  const channel = randomUUID();
  const exchange = () => node.sync(channel, ts, drive);
  await exchange();
  let refused = 0;
  for (let round = 0; round < 8; round++) {
    for (let n = 0; n < 5; n++) {
      const [mine, theirs] = [edit(pick), edit(pick)];
      await execute(ts, drive, mine);
      const { scope, type: kind, input } = theirs;
      // A refused row is stored with its error.
      await node.call("scope", { id: drive, scope, kind, input }).catch(() => {
        refused++;
      });
    }
    await exchange();
    await until(async () => {
      const ids = (rows) => new Set(rows.map((row) => row.id));
      assert.deepEqual(
        ids(Object.values(await history(ts, drive)).flat()),
        ids(await node.call("rows", { id: drive })),
      );
    }, "every row on both peers");
  }
  return refused;
}
async function twoPeers(ts, node) {
  for (const seed of [1, 2, 3]) {
    const drive = (await (await ts.write.createEmpty(REACTOR)).document())
      .header.id;
    assert.equal(await concurrent(ts, node, drive, reactorEdit, seed), 0);
    assert.deepEqual(
      structure(await node.call("listing", { id: drive })),
      structure(await list(ts, drive)),
      `Reactor Drive with seed ${seed}`,
    );
  }
  let refused = 0;
  for (const seed of [1, 2, 3]) {
    const drive = (await (await ts.write.createEmpty(LEGACY)).document()).header
      .id;
    refused += await concurrent(ts, node, drive, documentEdit, seed);
    const expected = await ts.read.get(drive);
    const actual = await node.get(drive);
    assert.deepEqual(actual.state, plain(expected.state.global));
    assert.equal(actual.hash, hashDocumentStateForScope(expected));
  }
  assert.ok(refused > 0, "the random edits include refused rows");
}

/** Rust opens the file that TypeScript exports, or says why it does not. */
async function archives(node, legacy, directory) {
  const load = async (document) => {
    const file = join(directory, "drive.phdd");
    await writeFile(file, await createZip(document));
    return node.call("import", { path: file });
  };
  const changed = structuredClone(legacy.document);
  changed.operations.global.at(-1).hash = "another state";
  await assert.rejects(load(changed), /HashMismatchError: the global state/);
  assert.equal(await load(legacy.document), legacy.drive);
  const { global, local } = await node.call("state", { id: legacy.drive });
  const { observed } = legacy;
  assert.deepEqual([global, local], [observed.global, observed.local]);
}

const directory = await mkdtemp(join(tmpdir(), "ph-drives-"));
const closing = [() => rm(directory, { recursive: true, force: true })];
const open = async (peer) => {
  const opened = await peer;
  closing.unshift(() => opened.close());
  return opened;
};
try {
  const ts = await open(startServer(models, REACTOR, undefined, [], true));
  const legacy = await documentDrive(ts);
  const drives = [];
  for (const { name, steps } of cases.reactorDrive)
    drives.push({ name, ...(await reactorDrive(ts, steps)) });
  const observed = structuredClone(cases);
  const { rows, global, local, sorted } = legacy.observed;
  observed.documentDrive.rows.forEach((value, i) => (value.expect = rows[i]));
  Object.assign(observed.documentDrive, { global, local });
  observed.documentDrive.ids.sorted = sorted;
  observed.reactorDrive.forEach(
    (value, i) => (value.listings = drives[i].listings),
  );
  if (record) {
    await writeFile(path, text(observed));
  } else {
    assert.equal(text(observed), text(cases), "the recorded TypeScript drives");
    await archives(await open(rust("--document-drive")), legacy, directory);
    console.log(
      "PASS  Rust imports a TypeScript drive and refuses one whose state differs",
    );
    const node = await open(rust("--document-drive"));
    await synchronized(ts, node, legacy, drives);
    console.log(
      "PASS  Rows, states and listings of both drive types are equal after synchronization",
    );
    await twoPeers(ts, node);
    console.log(
      "PASS  Two peers end with the same drives after concurrent edits",
    );
  }
} finally {
  for (const close of closing) await close();
}
