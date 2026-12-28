// Run only the structured platform families supplied by Rust. The TypeScript
// runtime materializes their declarations and executes the Wasm reducers.
import { readFileSync } from "node:fs";
import assert from "node:assert/strict";
import { inspectDocumentModelDefinition } from "document-model";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { startServer, startConnect } from "./server.ts";
import { rust, until, equivalent } from "./mesh-peer.mjs";

const models = ["drive", "group"].map((name) => {
  const bytes = readFileSync(
    new URL(
      "../target/wasm32-unknown-unknown/release/examples/reactor_" +
        name +
        "_model.wasm",
      import.meta.url,
    ),
  );
  const model = loadRustModel(bytes);
  assert.equal(inspectDocumentModelDefinition(model).kind, "structured");
  return model;
});
const [Drive, Group] = models;
const driveType = Drive.definition.model.documentType;
const groupType = Group.definition.model.documentType;
const active = [];
const hold = async (promise) => {
  const peer = await promise;
  active.unshift(peer);
  return peer;
};
try {
  const ts = await hold(startServer(models, driveType));
  const drive = ts.driveId;
  const team = (await ts.create(groupType)).header.id;
  await (
    await ts.write.execute(drive, "main", [
      Drive.actions.setDriveName({ name: "Design" }),
    ])
  ).readable;
  await (
    await ts.write.execute(team, "main", [
      Group.actions.addMember({ address: "0xA1" }),
    ])
  ).readable;
  const host = await hold(rust());
  await host.sync("upstream", ts, drive);
  assert.equal((await equivalent(ts, host, drive)).state.name, "Design");
  assert.deepEqual((await equivalent(ts, host, team)).state.members, ["0xA1"]);
  await assert.rejects(
    host.apply(team, "ADD_MEMBER", { address: "0xa1" }),
    /Address is already a member: 0xa1/,
  );
  await host.apply(team, "ADD_MEMBER", { address: "0xb2" });
  await host.apply(drive, "SET_DRIVE_ICON", { icon: "✴" });
  await host.sync("upstream", ts, drive);
  await until(async () => {
    assert.deepEqual((await equivalent(ts, host, team)).state.members, [
      "0xA1",
      "0xb2",
    ]);
    assert.equal((await equivalent(ts, host, drive)).state.icon, "✴");
  }, "native to Wasm");
  console.log(
    "PASS  Standalone Rust drive and group models materialize in TypeScript and exchange signed edits with native Rust",
  );

  const connect = await hold(startConnect(host.url, drive, models));
  await until(
    async () => equivalent(connect, host, team),
    "Connect reads group",
  );
  await (
    await connect.write.execute(team, "main", [
      Group.actions.removeMember({ address: "0xB2" }),
    ])
  ).readable;
  await until(
    async () =>
      assert.deepEqual((await equivalent(connect, host, team)).state.members, [
        "0xA1",
      ]),
    "Connect removes member",
  );
  const file = await host.call("file", {
    id: drive,
    type: "lab/sprint",
    name: "Design review",
  });
  await until(
    async () =>
      assert.equal((await connect.read.get(file)).header.name, "Design review"),
    "drive/child",
  );
  await host.sync("upstream", ts, drive);
  await until(
    async () =>
      assert.equal((await ts.read.get(file)).header.name, "Design review"),
    "new file reaches hub",
  );
  console.log(
    "PASS  Group membership update from TS Connect, native file and drive/child relationship reach the TS hub",
  );

  const root = await host.call("mkdir", { id: drive, name: "Product" });
  const folder = await host.call("mkdir", {
    id: drive,
    parent: root,
    name: "2026",
  });
  const leaf = await host.call("file", {
    id: drive,
    folder,
    type: "lab/sprint",
    name: "Quarterly report",
  });
  const replica = await hold(rust());
  await replica.sync("primary", host, drive);
  const list = await replica.call("listing", { id: drive });
  assert.equal(list.find((v) => v.id === leaf).parentFolder, folder);
  assert.equal(list.find((v) => v.id === folder).parentFolder, root);
  await until(
    async () =>
      assert.equal(
        (await connect.read.get(leaf)).header.name,
        "Quarterly report",
      ),
    "nested file in Connect",
  );
  await host.sync("upstream", ts, drive);
  await until(
    async () =>
      assert.equal((await ts.read.get(leaf)).header.name, "Quarterly report"),
    "nested file on hub",
  );
  await equivalent(ts, host, drive);
  console.log(
    "PASS  Nested folder inventory on Rust, identical effective drive rows on TypeScript, nested document readable on Connect",
  );
} finally {
  const failures = [];
  for (const peer of active)
    try {
      await peer.close();
    } catch (e) {
      failures.push(e);
    }
  if (failures.length) throw new AggregateError(failures, "platform shutdown");
}
