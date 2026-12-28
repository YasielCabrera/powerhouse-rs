// Documents of an earlier protocol do not open in Rust. Sync, the import of a
// file and the import of a store say so, and the copy script makes a drive that
// opens with the same contents and links.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { PGlite } from "@electric-sql/pglite";
import { ReactorBuilder, ReactorClientBuilder } from "@powerhousedao/reactor";
import { driveDocumentModelModule } from "@powerhousedao/shared/document-drive";
import { createZip } from "@powerhousedao/shared/document-model";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { initializeAuth } from "document-model";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { startServer } from "./server.ts";
import { Sprint } from "./sprint.ts";

const root = mkdtempSync(join(tmpdir(), "ph-earlier-protocol-"));
const folder = join(root, ".ph");
const store = join(folder, "reactor-storage");
const settings = join(root, "team.json");
const run = async (program, ...args) => {
  const { stdout } = await promisify(execFile)(program, args, {
    timeout: 60000,
    maxBuffer: 16 * 1024 * 1024,
  }).catch((error) => {
    throw Error(error.stderr || error.message);
  });
  return stdout;
};
const ph = async (data, ...args) =>
  JSON.parse(
    await run(
      "target/debug/ph-rs",
      ...["--switchboard-config", settings, "--data-dir", join(root, data)],
      ...args,
    ),
  );
const owner = "0x00000000000000000000000000000000000000aa";
const featureFlags = { documentDecisions: true, authEnforcement: true };
const allow = (id, principal, can) => ({
  ...{ id, effect: "allow", description: id, principal, capability: { can } },
});
const protect = initializeAuth({
  version: 1,
  grants: [
    allow("owner", { address: owner }, "execute"),
    allow("public", { anyone: true }, "read"),
  ],
});
const supported = /base-reducer 3 and signature 2/;
const nextStep = /Copy documents of an earlier protocol/;
const earlier = { "base-reducer": 2 };
const goal = (text) => Sprint.actions.setGoal({ goal: text });
const add = async (write, read, drive, name, parent, versions = earlier) => {
  const draft = await read.newDocument("lab/sprint", {
    signaturePolicy: "legacy",
    protocolVersions: versions,
  });
  draft.header.name = name;
  const handle = await write.drives.addFile(drive, draft, parent);
  return (await handle.document()).header.id;
};
const edit = async (write, id, ...actions) =>
  (await write.execute(id, "main", actions)).readable;

async function writeStore() {
  mkdirSync(store, { recursive: true });
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const db = new Kysely({ dialect: new PGliteDialect(new PGlite(store)) });
  const { read, write, reactorModule } = await new ReactorClientBuilder()
    .withReactorBuilder(
      new ReactorBuilder()
        .withDocumentModelSources([Sprint, driveDocumentModelModule])
        .withDriveContainerTypes(["powerhouse/document-drive"])
        .withExecutorConfig({ featureFlags })
        .withKysely(db),
    )
    .withSigner(
      new RenownCryptoSigner(keys, "Earlier server", {
        ...{ address: owner, networkId: "eip155", chainId: 1 },
      }),
    )
    .buildModule();
  const drive = await read.newDocument("powerhouse/document-drive", {
    initialState: { global: { name: "Archive", icon: "A", nodes: [] } },
    ...{ signaturePolicy: "legacy", protocolVersions: earlier, id: "archive" },
  });
  drive.header.name = "Archive";
  await (await write.create(drive)).document();
  const plans = await write.drives.addFolder("archive", "Plans");
  const old = await write.drives.addFolder("archive", "Old", plans.nodeId);
  const first = await add(write, read, "archive", "First", plans.nodeId);
  const second = await add(write, read, "archive", "Second", old.nodeId);
  await edit(
    write,
    ...[first, goal(second)],
    Sprint.actions.addTask({
      id: second,
      title: `See phd:${second} in archive`,
    }),
  );
  await edit(write, second, goal(`Back to phd:${first}`));
  await (
    await write.addRelationship(first, second, "reference", { page: 3 })
  ).readable;
  await (
    await write.addRelationship(second, first, "reference")
  ).readable;
  for (const id of ["archive", second]) await edit(write, id, protect);
  const loose = await read.newDocument("lab/sprint", {
    ...{ signaturePolicy: "legacy", protocolVersions: earlier },
  });
  loose.header.name = "Loose";
  await (await write.create(loose)).document();
  await edit(write, loose.header.id, goal("Outside every drive"));
  await (
    await write.addRelationship(loose.header.id, first, "reference")
  ).readable;
  const states = {};
  for (const id of [first, second])
    states[id] = (await read.get(id)).state.global;
  const versions = (await read.get(first)).header.protocolVersions;
  assert.equal(versions["base-reducer"], 2);
  await reactorModule.shutdown();
  return { first, second, states, loose: loose.header.id };
}

let hub;
try {
  writeFileSync(
    settings,
    JSON.stringify({
      node: {
        ...{ documentDrive: true, examples: true },
        protocol: { featureFlags },
      },
    }),
  );
  const original = await writeStore();
  const before = await ph("none", "import-server", "--from", folder, "--check");
  assert.equal(before.documents, 0);
  assert.deepEqual(before.newDrives, []);
  assert.deepEqual(before.skipped.map(({ name }) => name).sort(), [
    ...["Archive", "First", "Loose", "Second"],
  ]);
  for (const { reason } of before.skipped) {
    assert.match(reason, /base-reducer 2 and legacy signatures/);
    assert.match(reason, supported);
    assert.match(reason, nextStep);
  }

  const convert = async (...what) =>
    JSON.parse(
      await run(
        process.execPath,
        "scripts/copy-drive-to-protocol-3.mjs",
        ...["--store", store, ...what, "--package", "interop/sprint.ts"],
        ...["--key", join(root, "keys.json"), "--account", owner],
        ...["--feature-flags", JSON.stringify(featureFlags)],
      ),
    );
  const copy = await convert("--drive", "archive");
  const single = await convert("--document", original.loose);
  assert.deepEqual(copy.skipped, []);
  const to = Object.fromEntries(copy.documents.map((d) => [d.from, d.to]));
  const [first, second] = [to[original.first], to[original.second]];
  const report = await ph("new", "import-server", "--from", folder);
  assert.equal(report.documents, 4);
  assert.equal(report.skipped.length, 4);
  const get = async (id) =>
    (await ph("new", "document", "get", id)).state.global;
  const expected = JSON.parse(
    JSON.stringify([
      original.states[original.first],
      original.states[original.second],
    ])
      .replaceAll(original.first, first)
      .replaceAll(original.second, second),
  );
  assert.deepEqual([await get(first), await get(second)], expected);
  const loose = single.documents[0].to;
  assert.equal((await get(loose)).goal, "Outside every drive");
  const drive = await get(copy.drive.to);
  assert.deepEqual([drive.name, drive.icon], ["Archive", "A"]);
  const path = ({ name, parentFolder }) =>
    parentFolder
      ? path(drive.nodes.find(({ id }) => id === parentFolder)) + "/" + name
      : name;
  assert.deepEqual(drive.nodes.map((node) => [path(node), node.kind]).sort(), [
    ["Plans", "folder"],
    ["Plans/First", "file"],
    ["Plans/Old", "folder"],
    ["Plans/Old/Second", "file"],
  ]);
  for (const id of [copy.drive.to, second])
    assert.deepEqual(
      (await ph("new", "document", "get", id)).state.auth.grants,
      protect.input.grants,
    );
  assert.equal(
    (await ph("new", "document", "get", first)).state.auth.version,
    0,
  );
  // The guide gives the address of the original to the copy in this way.
  const address = JSON.stringify({ slug: "outside" });
  await ph("new", "document", "apply", loose, "SET_SLUG", address);
  assert.equal(
    (await ph("new", "document", "get", loose)).header.slug,
    "outside",
  );
  const history = await ph(
    "new",
    "document",
    "history",
    first,
    "--scope",
    "document",
  );
  const link = history
    .map((row) => (row.operation ?? row).action)
    .find(({ type }) => type === "ADD_RELATIONSHIP");
  assert.deepEqual(
    [link.input.targetId, link.input.relationshipType, link.input.metadata],
    [second, "reference", { page: 3 }],
  );
  console.log(
    "PASS the copy of a drive with version 2 documents opened in Rust with the same contents, folders, links and grants",
  );

  hub = await startServer();
  const held = await add(hub.write, hub.read, hub.driveId, "Held");
  // The peers agree on this reducer, so the server sends the document.
  const sent = await add(hub.write, hub.read, hub.driveId, "Sent", undefined, {
    "base-reducer": 3,
  });
  await edit(hub.write, sent, goal("Earlier signature"));
  const current = (await hub.create("lab/sprint")).header.id;
  const args = [hub.url, hub.driveId, "--channel", "move"];
  const { heldByServer } = await ph("peer", "sync", ...args);
  // The server also holds the one that this side refused.
  assert.deepEqual(
    heldByServer.map(({ documentId }) => documentId).sort(),
    [held, sent].sort(),
  );
  const { reason } = heldByServer.find((d) => d.documentId === held);
  assert.match(reason, /base-reducer 2[^]*supports \[3\]/);
  assert.match(reason, nextStep);
  const [channel] = await ph("peer", "channels");
  // One letter for the document, not one for each signature.
  const letters = channel.deadLetters.filter((l) => l.documentId === sent);
  assert.equal(letters.length, 1);
  const [letter] = letters;
  assert.equal(letter.errorType, "UNSUPPORTED_PROTOCOL");
  assert.match(letter.error, /base-reducer 3 and legacy signatures/);
  assert.match(letter.error, supported);
  assert.match(letter.error, nextStep);
  assert.equal(
    (await ph("peer", "document", "get", current)).header.id,
    current,
  );

  const file = join(root, "held.phd");
  const document = await hub.read.get(held);
  const { results } = await hub.read.getOperations(held);
  const operations = Object.groupBy(results, ({ action }) => action.scope);
  writeFileSync(file, await createZip({ ...document, operations }));
  await assert.rejects(ph("peer", "document", "import", file), (error) => {
    assert.match(error.message, /base-reducer 2 and legacy signatures/);
    assert.match(error.message, supported);
    assert.match(error.message, nextStep);
    return true;
  });
  console.log(
    "PASS sync, the import of a file and the import of a store name the protocol, the supported one and the next step",
  );
} finally {
  await hub?.close();
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
process.exit(0);
