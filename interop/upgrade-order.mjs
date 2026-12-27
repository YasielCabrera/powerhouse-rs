// An upgrade of a model between changes of the permissions, and two upgrades of
// one document. A Rust peer and a TypeScript peer refuse the same operations
// and have the same state.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { RenownCryptoSigner } from "@renown/sdk/node";
import { hashDocumentStateForScope } from "document-model";
import {
  actionSignerIdentity,
  deriveOperationId,
  initializeAuth,
  removeGrant,
  setGrant,
} from "@powerhousedao/shared/document-model";
import { loadRustModels } from "../crates/ph-model-wasm/js/model.mjs";
import { agree } from "./histories.ts";
import { rust, until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";

const load = (name) =>
  loadRustModels(
    readFileSync(
      "target/wasm32-unknown-unknown/release/examples/" + name + "_model.wasm",
    ),
  );
const board = load("board");
const drive = load("reactor_drive");
const KIND = "lab/board";
const newKeys = () =>
  new RenownCryptoBuilder().withKeyPairStorage(new MemoryKeyStorage()).build();
const [keys, guestKeys] = await Promise.all([newKeys(), newKeys()]);
const guest = new RenownCryptoSigner(guestKeys, "Guest", {
  address: "0xguest",
  networkId: "eip155",
  chainId: 1,
});
const native = await rust("--board");
const ts = await startServer(
  [...board.documentModels, ...drive.documentModels],
  "powerhouse/reactor-drive",
  {
    keys,
    address: "0xowner",
    token: async () => undefined,
    trusted: { key: native.did, address: native.address },
    trustEveryone: true,
  },
  board.upgradeManifests,
);

const byKey = (did) => ({
  match: { eq: [{ attr: "subject.key" }, { lit: did }] },
});
const grant = (id, principal, capability) => ({
  id,
  effect: "allow",
  description: id,
  principal,
  capability,
});
const GUEST = grant("guest", byKey(guestKeys.did), {
  can: "execute",
  scope: "global",
});
const policy = initializeAuth({
  version: 1,
  grants: [
    grant("read", { anyone: true }, { can: "read" }),
    grant("owner", byKey(keys.did), { can: "execute" }),
    // A policy must name an account that can change it.
    grant("account", { address: "0xowner" }, { can: "execute", scope: "auth" }),
    grant("native", byKey(native.did), { can: "execute" }),
    GUEST,
  ],
});
const action = (type, scope, input) => ({
  id: crypto.randomUUID(),
  type,
  scope,
  input,
});
const rename = (title) => action("RENAME_BOARD", "global", { title });

/** A document of the first version. Each action has a time after it. */
class Case {
  static async open() {
    const made = await ts.write.createEmpty(KIND, {
      parentIdentifier: ts.driveId,
      documentModelVersion: 1,
    });
    const self = new Case();
    self.id = (await made.document()).header.id;
    self.start = Date.now() + 10;
    return self;
  }
  at(time, action) {
    const timestampUtcMs = new Date(this.start + time * 10).toISOString();
    return { ...action, timestampUtcMs };
  }
  async own(time, action) {
    const actions = [this.at(time, action)];
    await (
      await ts.write.execute(this.id, "main", actions)
    ).readable;
  }
  /** An operation of the guest as another peer sends it. */
  async guest(time, action) {
    const { id, at } = this;
    const unsigned = at.call(this, time, action);
    const target = { documentId: id, branch: "main", scope: action.scope };
    const signature = await guest.signAction(unsigned, target);
    const signed = {
      ...unsigned,
      context: {
        signer: { ...actionSignerIdentity(guest), signatures: [signature] },
      },
    };
    const operation = {
      id: deriveOperationId(id, action.scope, "main", action.id),
      index: 0,
      skip: 0,
      hash: "",
      timestampUtcMs: signed.timestampUtcMs,
      action: signed,
    };
    const job = await ts.reactor.load(id, "main", [operation]);
    await until(async () => {
      const { status } = await ts.reactor.getJobStatus(job.id);
      assert.equal(status, "READ_READY");
    }, "an operation of the guest");
  }
  async upgrade(revision, version = 2) {
    const { document } = (await this.read()).state;
    revision ??= Object.fromEntries(
      Object.entries(await this.operations()).map(([scope, rows]) => [
        scope,
        rows.length,
      ]),
    );
    return action("UPGRADE_DOCUMENT", "document", {
      documentId: this.id,
      model: KIND,
      fromVersion: document.version ?? 1,
      toVersion: version,
      revision,
    });
  }
  read() {
    return ts.read.get(this.id);
  }
  async operations() {
    const streams = await ts.reactor.getOperations(this.id);
    return Object.fromEntries(
      Object.entries(streams).map(([scope, page]) => [scope, page.results]),
    );
  }
  sync() {
    return native.sync("office", ts, ts.driveId);
  }
  /** Both peers must agree. Returns the titles and types that they refused. */
  async refused(version) {
    // A moved operation has a second row, and the last one counts.
    const verdicts = (rows) =>
      Object.fromEntries(rows.map((row) => [row.id, Boolean(row.denied)]));
    const rows = Object.values(await this.operations()).flat();
    const document = await this.read();
    const state = await native.call("state", { id: this.id });
    assert.deepEqual(state.global, document.state.global);
    assert.equal(
      (await native.get(this.id)).hash,
      hashDocumentStateForScope(document),
    );
    assert.equal(document.state.document.version, version);
    assert.equal(state.document.version, version);
    const own = verdicts(
      rows.map((row) => ({ id: row.id, denied: row.deniedReason })),
    );
    const theirs = verdicts(await native.call("rows", { id: this.id }));
    assert.deepEqual(theirs, own);
    await agree(this.id, ts, native);
    const actions = new Map(rows.map((row) => [row.id, row.action]));
    return Object.keys(own)
      .filter((id) => own[id])
      .map((id) => actions.get(id).input.title ?? actions.get(id).type)
      .toSorted();
  }
}

try {
  // The upgrade names two operations of each scope. The late edit gets the
  // third place, and it is from before the removal.
  const late = await Case.open();
  await late.own(1, policy);
  await late.own(2, rename("one"));
  await late.own(3, rename("two"));
  await late.sync();
  await late.own(7, removeGrant({ id: "guest" }));
  await late.own(10, await late.upgrade());
  await late.sync();
  await late.guest(5, rename("late"));
  await late.sync();
  await late.guest(12, rename("after"));
  await late.sync();
  assert.deepEqual(await late.refused(2), ["after"]);
  await late.own(13, setGrant({ grant: GUEST }));
  await late.guest(14, rename("again"));
  await late.sync();
  assert.deepEqual(await late.refused(2), ["after"]);
  assert.equal((await late.read()).state.global.title, "again");
  console.log("PASS  An upgrade does not change the order of the permissions");

  const refused = await Case.open();
  await refused.own(1, policy);
  await refused.own(2, rename("one"));
  await refused.sync();
  await refused.guest(5, await refused.upgrade({ global: 1e9, auth: 1 }));
  await refused.own(7, removeGrant({ id: "guest" }));
  await refused.sync();
  await refused.guest(6, rename("before"));
  await refused.guest(9, rename("after"));
  await refused.sync();
  assert.deepEqual(await refused.refused(1), ["UPGRADE_DOCUMENT", "after"]);
  assert.equal((await refused.read()).state.global.title, "before");
  console.log("PASS  A refused upgrade changes no decision");

  // Both peers upgrade before they sync, and then both edit.
  const twice = await Case.open();
  await twice.own(1, rename("one"));
  await twice.sync();
  await twice.own(2, await twice.upgrade());
  await native.call("upgrade", { id: twice.id, version: 2 });
  await twice.own(3, rename("office"));
  await native.apply(twice.id, "ADD_ITEM", {
    item: { id: "a", title: "Item", status: "PLANNED", dueAt: null },
  });
  await twice.sync();
  await until(() => twice.refused(2), "both upgrades on both peers");
  const both = (await twice.read()).state.global;
  assert.deepEqual([both.title, both.items.length], ["office", 1]);
  await native.apply(twice.id, "RENAME_BOARD", { title: "native" });
  await twice.sync();
  await until(async () => {
    assert.equal((await twice.read()).state.global.title, "native");
    await twice.refused(2);
  }, "an edit after both upgrades");
  console.log("PASS  Two upgrades of one document do not stop its sync");
} finally {
  await native.close();
  await ts.close();
}
