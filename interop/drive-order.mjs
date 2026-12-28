// The tree that a copy gives to a Reactor Drive of an earlier TypeScript store
// is the one that TypeScript itself shows, also after changes whose time is
// earlier than what they change. Another computer can have a wrong clock.
import assert from "node:assert/strict";
import { PGlite } from "@electric-sql/pglite";
import {
  ConsistencyTracker,
  REACTOR_SCHEMA,
  ReactorBuilder,
  ReactorClientBuilder,
} from "@powerhousedao/reactor";
import {
  NodeProcessor,
  reactorDriveDocumentModelModule,
} from "@powerhousedao/reactor-drive";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { documentModelDocumentModelModule } from "document-model";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import {
  documentsOf,
  tables,
} from "../crates/ph-connect-worker/js/typescript-history.mjs";
import { folderAction, writeEarlierReactorDrive } from "./earlier-drive.mjs";
import { Sprint } from "./sprint.ts";

const id = "studio";
const user = {
  address: "0x00000000000000000000000000000000000000aa",
  networkId: "eip155",
  chainId: 1,
};
const minutes = (n) => new Date(Date.now() + n * 60_000).toISOString();

// TypeScript adds each change to the end of an old document. With the flag, or
// in a newer document, it puts a change before those with a later time, and
// writes these again.
for (const [version, documentDecisions] of [
  [1, false],
  [2, false],
  [1, true],
  [3, false],
]) {
  const database = new PGlite();
  const db = new Kysely({ dialect: new PGliteDialect(database) });
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const builder = new ReactorBuilder()
    .withKysely(db)
    .withDocumentModelSources([
      ...[Sprint, reactorDriveDocumentModelModule],
      documentModelDocumentModelModule,
    ])
    .withDriveContainerTypes(["powerhouse/reactor-drive"])
    .withReadModelFactory(async ({ operationIndex, writeCache }) => {
      const nodes = new NodeProcessor(
        ...[db, REACTOR_SCHEMA, operationIndex, writeCache],
        new ConsistencyTracker(),
      );
      await nodes.init();
      return nodes;
    });
  // The default is false.
  if (documentDecisions)
    builder.withExecutorConfig({ featureFlags: { documentDecisions } });
  const { read, write, reactorModule } = await new ReactorClientBuilder()
    .withReactorBuilder(builder)
    .withSigner(new RenownCryptoSigner(keys, "TypeScript", user))
    .buildModule();
  const { file, top } = await writeEarlierReactorDrive(read, write, id, {
    "base-reducer": version,
  });
  const at = async (n, type, input, scope) => {
    const action = folderAction(type, input, scope);
    action.timestampUtcMs = minutes(n);
    await (
      await write.execute(id, "main", [action])
    ).readable;
  };
  const folder = (folderId) => ({
    ...{ folderId, name: folderId },
    parentFolderId: null,
  });
  const [early, late] = [-5, 5];
  for (const name of ["named", "moved", "removed", "node"])
    await at(late, "ADD_FOLDER", folder(name));
  await at(early, "UPDATE_FOLDER", { folderId: "named", name: "Renamed" });
  await at(early, "UPDATE_FOLDER", {
    ...{ folderId: "moved", parentFolderId: "named" },
  });
  await at(early, "REMOVE_FOLDER", { folderId: "removed" });
  await at(early, "UPDATE_NODE", { id: "node", name: "Node" }, "global");

  const shown = await db
    .withSchema(REACTOR_SCHEMA)
    .selectFrom("DriveNode")
    .select(["id", "name", "parentFolder"])
    .where("driveId", "=", id)
    .execute();
  const models = ["lab/sprint", "powerhouse/reactor-drive"];
  const copied = await documentsOf(
    tables(database),
    models.map((id) => ({ id, version: 1 })),
  );
  const { drive, reason } = copied.find((document) => document.id === id);
  assert.ok(drive, reason);
  const tree = (nodes) =>
    nodes
      .map(({ id, name, parentFolder }) => [id, name, parentFolder ?? null])
      .sort(([a], [b]) => (a < b ? -1 : 1));
  assert.deepEqual(tree(drive.nodes), tree(shown));
  assert.ok(
    shown.length >= 7 &&
      [file, top].every((id) => tree(shown).flat().includes(id)),
  );
  if (version < 3 && !documentDecisions) {
    const found = shown.find((node) => node.id === "moved");
    assert.equal(found.parentFolder, "named");
    assert.ok(!shown.some((node) => node.id === "removed"));
  }
  await reactorModule.reactor.kill().completed;
}
console.log("A copied drive has the tree that TypeScript shows");
