// Fills the stores of a TypeScript server with the original packages, for the
// tests of `ph-rs import-server`.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import {
  findPurged,
  ReactorBuilder,
  ReactorClientBuilder,
  REACTOR_SCHEMA,
} from "@powerhousedao/reactor";
import { DocumentPermissionService } from "@powerhousedao/reactor-api";
import { AttachmentBuilder } from "@powerhousedao/reactor-attachments";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { ReactorGroupV1 } from "@powerhousedao/reactor-group/document-models";
import { driveDocumentModelModule } from "@powerhousedao/shared/document-drive";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import {
  documentModelDocumentModelModule,
  initializeAuth,
} from "document-model";
import { Kysely, sql } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { loadRustModels } from "../crates/ph-model-wasm/js/model.mjs";
import { inOrder, Memo } from "./earlier-desktop.mjs";
import { writeEarlierReactorDrive } from "./earlier-drive.mjs";
import { until } from "./mesh-peer.mjs";
import { Sprint } from "./sprint.ts";

const board = loadRustModels(
  readFileSync(
    "target/wasm32-unknown-unknown/release/examples/board_model.wasm",
  ),
);
export const featureFlags = {
  documentDecisions: true,
  authEnforcement: true,
  authGroups: true,
  authConditions: true,
  undoV3: true,
};
export const owner = "0x00000000000000000000000000000000000000aa";
export const reader = "0x00000000000000000000000000000000000000bb";
const user = { address: owner, networkId: "eip155", chainId: 1 };

const open = (path) =>
  new Kysely({ dialect: new PGliteDialect(new PGlite(path)) });

// The PGlite server keeps two databases in `folder`. The PostgreSQL server has
// one, and `database` opens it.
export async function writeServerStore({ folder, database, count = 0 }) {
  mkdirSync(folder, { recursive: true });
  const db = database ?? open(join(folder, "reactor-storage"));
  const reads = database ?? open(join(folder, "read-storage"));
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const module = await new ReactorClientBuilder()
    .withReactorBuilder(
      new ReactorBuilder()
        .withDocumentModelSources([
          ...[Sprint, Memo, ReactorGroupV1, ...board.documentModels],
          ...[driveDocumentModelModule, reactorDriveDocumentModelModule],
          documentModelDocumentModelModule,
        ])
        .withUpgradeManifests(board.upgradeManifests)
        .withDriveContainerTypes([
          "powerhouse/document-drive",
          "powerhouse/reactor-drive",
        ])
        .withExecutorConfig({ signatureVerification: "enforce", featureFlags })
        .withKysely(db),
    )
    .withSigner(new RenownCryptoSigner(keys, "TypeScript server", user))
    .buildModule();
  const { read, write } = module;
  const reactor = module.reactorModule;
  const change = async (id, ...actions) =>
    (await write.execute(id, "main", actions)).readable;
  const goal = (text) => Sprint.actions.setGoal({ goal: text });
  const add = async (drive, type, name, folder, options) => {
    const draft = await read.newDocument(type, options);
    draft.header.name = name;
    const handle = drive
      ? await write.drives.addFile(drive, draft, folder)
      : await write.create(draft);
    return (await handle.document()).header.id;
  };
  const attach = async (service, text) => {
    const bytes = Buffer.from(text);
    const upload = await service.reserve({
      fileName: text + ".txt",
      mimeType: "text/plain",
      sizeBytes: bytes.length,
      clientHash: createHash("sha256").update(bytes).digest("hex"),
    });
    return (await upload.send(new Blob([bytes]))).hash;
  };

  await reactor.processorManager.registerFactory("lab-reports", () => [
    {
      processor: { onOperations: async () => {}, onDisconnect: async () => {} },
      filter: {},
    },
  ]);
  // Packages keep their own tables beside the read models.
  await reads.schema.createSchema("lab_reports").execute();
  await reads.schema
    .withSchema("lab_reports")
    .createTable("report")
    .addColumn("id", "text")
    .execute();

  const ids = {};
  ids.group = await add(undefined, "powerhouse/reactor-group", "Approvers");
  await change(ids.group, ReactorGroupV1.actions.addMember({ address: owner }));
  ids.drive = (
    await (await write.createEmpty("powerhouse/document-drive")).document()
  ).header.id;
  const { nodeId } = await write.drives.addFolder(ids.drive, "Plans");
  ids.undone = await add(ids.drive, "lab/sprint", "Undone", nodeId);
  await change(ids.undone, goal("First"));
  await change(ids.undone, goal("Second"));
  await (
    await write.undo(ids.undone, "global")
  ).readable;
  ids.rejected = await add(ids.drive, "lab/sprint", "Rejected");
  await change(ids.rejected, Sprint.actions.completeTask({ id: "missing" }));
  ids.upgraded = await add(ids.drive, "lab/board", "Upgraded", undefined, {
    documentModelVersion: 1,
  });
  await (
    await write.upgradeDocument(ids.upgraded, 2)
  ).readable;
  ids.protected = await add(ids.drive, "lab/sprint", "Protected");
  const allow = (id, principal, can = "execute") => ({
    ...{ id, effect: "allow", description: id, principal },
    capability: { can },
  });
  await change(
    ids.protected,
    initializeAuth({
      version: 1,
      grants: [
        allow("owner", { address: owner }),
        allow("approvers", { group: ids.group }),
        allow("public", { anyone: true }, "read"),
      ],
    }),
  );
  await change(ids.protected, goal("Confidential"));

  // A document outside every drive, with a link to another one.
  ids.loose = await add(undefined, "lab/sprint", "Loose");
  await (
    await write.addRelationship(ids.loose, ids.undone, "reference", { page: 3 })
  ).readable;
  ids.deleted = await add(ids.drive, "lab/sprint", "Deleted");
  await (
    await write.deleteDocument(ids.deleted)
  ).readable;

  // A Reactor Drive keeps its files as relationships.
  ids.team = (
    await (await write.createEmpty("powerhouse/reactor-drive")).document()
  ).header.id;
  ids.child = await (async () => {
    const handle = await write.createEmpty("lab/sprint", {
      parentIdentifier: ids.team,
    });
    return (await handle.document()).header.id;
  })();

  // A drive with a chosen id has the earlier format, and its file does not.
  ids.office = "office";
  const office = await read.newDocument("powerhouse/document-drive", {
    initialState: { global: { name: "Office", icon: null, nodes: [] } },
    signaturePolicy: "legacy",
    id: ids.office,
  });
  office.header.name = "Office";
  await (await write.create(office)).document();
  ids.kept = await add(ids.office, "lab/sprint", "Kept");
  // The same for a Reactor Drive. Its folders and files are no part of a state.
  ids.studio = "studio";
  const tree = await writeEarlierReactorDrive(read, write, ids.studio);
  Object.assign(ids, { sketch: tree.file, brief: tree.top });
  // This one has a document that is not among its files.
  ids.bare = "bare";
  const bare = await read.newDocument("powerhouse/document-drive", {
    initialState: { global: { name: "Bare", icon: null, nodes: [] } },
    signaturePolicy: "legacy",
    id: ids.bare,
  });
  bare.header.name = "Bare";
  await (await write.create(bare)).document();
  ids.stray = await add(undefined, "lab/sprint", "Stray");
  await (
    await write.addRelationship(ids.bare, ids.stray, "child")
  ).readable;

  // The documents that Rust cannot hold.
  ids.memo = await add(ids.drive, "lab/memo", "Cash book");
  ids.design = await add(ids.drive, "powerhouse/document-model", "Invoice");
  ids.earlier = await add(ids.drive, "lab/sprint", "Earlier", undefined, {
    signaturePolicy: "legacy",
  });

  ids.erased = await add(ids.drive, "lab/sprint", "Erased");
  await (
    await write.deleteDocument(ids.erased)
  ).readable;
  await reactor.documentPurgeService.enqueuePurge([ids.erased], "fixture");
  await until(
    async () =>
      assert(
        (await findPurged(reactor.database, [ids.erased])).has(ids.erased),
      ),
    "purge",
  );

  const files = join(folder, "attachments");
  const built = await new AttachmentBuilder(reads, files).build();
  const hashes = {
    kept: await attach(built.service, "kept"),
    lost: await attach(built.service, "lost"),
    unused: await attach(built.service, "unused"),
  };
  built.destroy();
  const path = (hash) => join(files, hash.slice(0, 2), hash.slice(2, 4), hash);
  rmSync(path(hashes.lost));
  ids.attached = await add(ids.drive, "lab/sprint", "Attached");
  for (const hash of [hashes.kept, hashes.lost])
    await change(ids.attached, goal("See attachment://v1:" + hash));

  const permissions = new DocumentPermissionService(
    db.withSchema(REACTOR_SCHEMA),
  );
  await permissions.setDocumentProtection(ids.loose, true);
  await permissions.setDocumentOwner(ids.loose, owner);
  await permissions.grantPermission(ids.loose, reader, "READ", owner);
  await permissions.grantOperationPermission(
    ...[ids.loose, "SET_GOAL", reader, owner],
  );
  await permissions.grantPermission(ids.office, reader, "WRITE", owner);

  // An earlier release kept the grants beside the read models. These rows stay
  // when its server cannot copy them, and it does not read them.
  for (const statement of [
    `CREATE TABLE "DocumentPermission" ("documentId" text, "userAddress" text,
       permission text, "grantedBy" text, "createdAt" timestamp, "updatedAt" timestamp)`,
    `INSERT INTO "DocumentPermission" VALUES ('${ids.undone}','${reader}','ADMIN','${owner}',now(),now())`,
  ])
    await sql.raw(statement).execute(reads);

  // The hash of this group is wrong, so it stays behind. Then the edit of the
  // document that trusts its members is not valid either.
  ids.broken = await add(undefined, "powerhouse/reactor-group", "Broken");
  await change(
    ids.broken,
    ReactorGroupV1.actions.addMember({ address: owner }),
  );
  ids.dependent = await add(ids.drive, "lab/sprint", "Dependent");
  await change(
    ids.dependent,
    initializeAuth({
      version: 1,
      grants: [
        {
          ...allow("owner", { address: owner }),
          capability: { can: "execute", scope: "auth" },
        },
        allow("members", { group: ids.broken }),
      ],
    }),
  );
  await change(ids.dependent, goal("From a member"));
  await sql`UPDATE reactor."Operation" SET hash='wrong' WHERE "documentId"=${ids.broken}
    AND action->>'type'='ADD_MEMBER'`.execute(db);

  for (let i = 0; i < count; i++) {
    const id = await add(undefined, "lab/sprint", "Copy " + i);
    await change(id, goal("Goal " + i));
  }

  // Two remotes with everything that TypeScript keeps, and one of a drive that
  // does not move. The tokens must not reach the result of the import.
  const remotes = [
    {
      name: "partner",
      drive: ids.team,
      parameters: {
        url: "https://robot:hidden-password@partner.example/graphql?key=hidden-key",
        pollIntervalMs: 9000,
        retryBaseDelayMs: 300,
        requestTimeoutMs: 1000,
        headers: { authorization: "Bearer hidden-token" },
      },
      documents: [ids.child],
      scopes: ["global", "document"],
    },
    {
      name: "neighbor",
      drive: ids.team,
      parameters: { url: "http://neighbor.example/graphql", pollIntervalMs: 1 },
    },
    {
      name: "branch",
      drive: ids.earlier,
      parameters: { url: "https://partner.example/graphql" },
    },
  ];
  for (const { name, drive, parameters, documents, scopes } of remotes)
    await sql`INSERT INTO reactor.sync_remotes (name, collection_id, channel_type,
        channel_id, remote_name, channel_parameters, filter_document_ids,
        filter_scopes, filter_branch)
      VALUES (${name}, ${"drive.main." + drive}, 'gql', ${"channel-" + name}, ${name},
        ${JSON.stringify(parameters)}::jsonb,
        ${documents ? JSON.stringify(documents) : null}::jsonb,
        ${scopes ? JSON.stringify(scopes) : null}::jsonb, 'main')`.execute(db);

  const unsupported = new Set([
    ...[ids.memo, ids.design, ids.earlier, ids.office, ids.erased],
    ...[ids.studio, ids.bare],
    ...[ids.broken, ids.dependent],
  ]);
  const documents = [];
  for (const [name, id] of Object.entries(ids)) {
    if (unsupported.has(id)) continue;
    const { results } = await read.getOperations(id);
    const { state } =
      id === ids.deleted ? { state: undefined } : await read.get(id);
    documents.push({
      ...{ id, name, state: state?.global },
      history: inOrder(results),
    });
  }
  const sync = reactor.syncModule?.syncManager;
  if (sync) await sync.shutdown().completed;
  await reactor.shutdown();
  if (!database) await reads.destroy();
  return { ids, hashes, documents, folder: nodeId, tree };
}
