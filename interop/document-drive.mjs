import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { inspectDocumentModelDefinition } from "document-model";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { agree } from "./histories.ts";
import { startServer } from "./server.ts";
import { rust, snapshot, until } from "./mesh-peer.mjs";
const model = loadRustModel(
  readFileSync(
    "target/wasm32-unknown-unknown/release/examples/document_drive_model.wasm",
  ),
);
assert.equal(inspectDocumentModelDefinition(model).kind, "structured");
const id = model.definition.model.documentType;
const ts = await startServer([model], id);
let node;
try {
  node = await rust("--document-drive");
  const drive = ts.driveId;
  const sync = async () => {
    const receipt = await node.call("sync", {
      peer: {
        id: "explicit-shared",
        url: ts.url,
        drive,
        scopes: ["document", "global", "auth"],
      },
    });
    assert.equal(receipt.deadLetters, 0);
    assert.equal(receipt.pending, 0);
  };
  const act = async (...actions) =>
    await (
      await ts.write.execute(drive, "main", actions)
    ).readable;
  const m = model.actions;
  await act(
    m.addFolder({ id: "r", name: "Launch" }),
    m.addFolder({ id: "a", name: "Archive", parentFolder: "r" }),
  );
  await act(
    m.setSharingType({ type: "device" }),
    m.setAvailableOffline({ availableOffline: true }),
  );
  await sync();
  let native = await node.call("state", { id: drive });
  assert.equal(native.local.sharingType, "private");
  assert.equal(native.local.availableOffline, false);
  assert.deepEqual(
    native.global.nodes.map((n) => [n.id, n.parentFolder]),
    [
      ["a", "r"],
      ["r", null],
    ],
  );
  await node.apply(drive, "ADD_FILE", {
    id: "doc",
    name: "Schedule",
    documentType: "lab/sprint",
    parentFolder: "a",
  });
  await node.apply(drive, "COPY_NODE", {
    srcId: "doc",
    targetId: "copy",
    targetName: "Plan",
    targetParentFolder: "r",
  });
  const local = (kind, input) =>
    node.call("scope", { scope: "local", id: drive, kind, input });
  await local("ADD_LISTENER", {
    listener: {
      listenerId: "watch",
      block: true,
      system: false,
      filter: { documentType: ["lab/sprint"] },
      callInfo: { transmitterType: "Internal" },
    },
  });
  const settings = await local("ADD_TRIGGER", {
    trigger: {
      id: "periodic",
      type: "PullResponder",
      data: {
        listenerId: "watch",
        url: "https://example.invalid/",
        interval: "60",
      },
    },
  });
  assert.equal(settings.triggers[0].data.listenerId, "watch");
  await sync();
  const compare = async () => {
    const expected = await snapshot(ts, drive);
    const actual = await node.get(drive);
    assert.deepEqual(actual.state, expected.state);
    assert.equal(actual.hash, expected.hash);
    assert.deepEqual(
      actual.sharedOperations.toSorted(),
      expected.operations.toSorted(),
    );
    await agree(drive, ts, node);
  };
  await until(compare, "same code-first drive state");
  let onServer = (await ts.read.get(drive)).state;
  assert.equal(onServer.local.sharingType, "device");
  assert.deepEqual(onServer.local.listeners, []);
  assert.equal(
    onServer.global.nodes.find((n) => n.id === "copy").parentFolder,
    "r",
  );
  assert.deepEqual(
    (await node.call("dispatches")).map(([, x]) => x.body.type).sort(),
    ["COPY_CHILD_DOCUMENT", "CREATE_CHILD_DOCUMENT"],
  );
  console.log(
    "PASS  Drive node edits use native Rust and TypeScript-hosted Wasm. Each device retains its own settings under a scoped channel",
  );
  await act(
    m.updateFile({ id: "doc", name: "Release plan" }),
    m.moveNode({ srcFolder: "copy", targetParentFolder: null }),
  );
  await sync();
  await until(compare, "omitted and explicit null");
  native = await node.call("state", { id: drive });
  assert.equal(
    native.global.nodes.find((n) => n.id === "doc").parentFolder,
    "a",
  );
  assert.equal(
    native.global.nodes.find((n) => n.id === "copy").parentFolder,
    null,
  );
  const remaining = await local("REMOVE_LISTENER", { listenerId: "watch" });
  assert.deepEqual(remaining.listeners, []);
  assert.equal(remaining.triggers.length, 1, "TypeScript keeps the trigger");
  await node.apply(drive, "DELETE_NODE", { id: "a" });
  await sync();
  await until(compare, "recursive delete");
  assert.equal((await node.get(drive)).state.nodes.length, 2);
  await node.call("undo", { id: drive });
  await sync();
  await until(compare, "recursive delete undo");
  assert.equal((await node.get(drive)).state.nodes.length, 4);
  assert.equal((await node.call("dispatches")).length, 3);
  console.log(
    "PASS  Partial updates, moving to root, local listener removal, recursive removal and undo agree across peers without replaying child dispatches",
  );
} finally {
  await node?.close();
  await ts.close();
}
