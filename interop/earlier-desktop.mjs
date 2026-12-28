// Fills the data folder of a TypeScript desktop app with the original Reactor
// packages, for the tests of the Rust app that replaces it.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdirSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { driveDocumentModelModule } from "@powerhousedao/shared/document-drive";
import { defineDocumentModel, materialize, ph } from "document-model";
import { writeEarlierReactorDrive } from "./earlier-drive.mjs";
import { startConnect, startServer } from "./server.ts";
import { Sprint } from "./sprint.ts";

// The Rust app does not have this model.
const memo = defineDocumentModel({
  id: "lab/memo",
  name: "Memo",
  version: 1,
  description: "A short text",
  extension: "memo",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("MemoState", {
        fields: { text: ph.String({ required: true }) },
      }),
      initialValue: { text: "" },
    },
    local: { schema: null, initialValue: {} },
  },
});
const editing = memo.module("editing", {
  operations: ({ global }) => ({
    setText: global({
      input: ph.input({ fields: { text: ph.String({ required: true }) } }),
      reduce(state, input) {
        state.text = input.text;
      },
    }),
  }),
});
export const Memo = materialize(memo.version({ modules: [editing] }));

// One operation in the form that both ports print.
export const signed = ({ id, index, hash, action }) => ({
  id,
  index,
  hash,
  action: action.id,
  timestampUtcMs: action.timestampUtcMs,
  key: action.context.signer.app.key,
  signature: [action.context.signer.signatures].flat(3).join(", "),
});
export const inOrder = (operations) =>
  operations.map(signed).sort((a, b) => (a.id < b.id ? -1 : 1));

export async function writeEarlierStore(folder, { unsupported = false } = {}) {
  const store = join(folder, ".ph", "reactor-storage");
  mkdirSync(store, { recursive: true });
  const hub = await startServer();
  try {
    const models = [
      ...[Memo, driveDocumentModelModule],
      reactorDriveDocumentModelModule,
    ];
    const app = await startConnect(
      ...[hub.url, hub.driveId, models],
      ...[undefined, undefined, undefined, store],
    );
    try {
      // The drive that the desktop host configures. It has a chosen id.
      const drive = await app.read.newDocument("powerhouse/document-drive", {
        initialState: { global: { name: "Office", icon: null, nodes: [] } },
        signaturePolicy: "legacy",
        id: "office",
      });
      drive.header.name = "Office";
      await (await app.write.create(drive)).document();
      const { nodeId } = await app.write.drives.addFolder("office", "Plans");
      const add = async (type, name) => {
        const draft = await app.read.newDocument(type);
        draft.header.name = name;
        const handle = await app.write.drives.addFile("office", draft, nodeId);
        return (await handle.document()).header.id;
      };
      const id = await add("lab/sprint", "Release plan");
      const actions = [
        Sprint.actions.addTask({ id: "1", title: "Pack" }),
        Sprint.actions.setGoal({ goal: "Ship it" }),
      ];
      await (
        await app.write.execute(id, "main", actions)
      ).readable;
      if (unsupported) await add("lab/memo", "Cash book");
      const tree = await writeEarlierReactorDrive(
        ...[app.read, app.write, "studio"],
      );
      const { state } = await app.read.get(id);
      const { results } = await app.read.getOperations(id);
      assert.equal(
        results.filter((op) => op.action.scope === "global").length,
        2,
      );
      return {
        id,
        state: state.global,
        history: inOrder(results),
        folder: nodeId,
        tree,
      };
    } finally {
      await app.close();
    }
  } finally {
    await hub.close();
  }
}

export const fingerprint = (folder) =>
  readdirSync(folder, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name))
    .sort()
    .map((path) => [
      path,
      createHash("sha256").update(readFileSync(path)).digest("hex"),
    ]);
