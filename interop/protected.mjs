// Signed Renown session against a Rust Switchboard. No user accounts,
// credentials, remote services or existing stores participate in the test.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { buildAndSignCredential, verifyCredentialSignature } from "@renown/sdk";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import {
  initializeAuth,
  removeGrant,
  setGrant,
} from "@powerhousedao/shared/document-model";
import { agree } from "./histories.ts";
import { startConnect, startServer } from "./server.ts";
import { Sprint } from "./sprint.ts";
import { rust, until } from "./mesh-peer.mjs";

const models = ["drive", "group"].map((name) =>
  loadRustModel(
    readFileSync(
      new URL(
        "../target/wasm32-unknown-unknown/release/examples/reactor_" +
          name +
          "_model.wasm",
        import.meta.url,
      ),
    ),
  ),
);
const wallet = privateKeyToAccount(generatePrivateKey());
const address = wallet.address;
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const credential = await buildAndSignCredential({
  signTypedData: (args) => wallet.signTypedData(args),
  address,
  chainId: 1,
  app: "Drive member",
  appId: keys.did,
});
const owner = privateKeyToAccount(generatePrivateKey());
const host = await rust({
  address: owner.address,
  async proofs({ owner: did, chain, network }) {
    assert.equal(chain, 1);
    assert.equal(network, "eip155");
    const proof = await buildAndSignCredential({
      signTypedData: (args) => owner.signTypedData(args),
      address: owner.address,
      chainId: 1,
      app: "Switchboard",
      appId: did,
    });
    assert(await verifyCredentialSignature(proof));
    return [proof, credential];
  },
});
const token = async (url) => {
  assert.equal(url, host.url);
  return keys.getBearerToken(address, { expiresIn: 300 });
};
const read = async (id, auth) => {
  const headers = { "content-type": "application/json" };
  if (auth) headers.authorization = "Bearer " + (await token(host.url));
  const query =
    "query($id:String!){document(idOrSlug:$id){document{id state}}}";
  const res = await fetch(host.url, {
    method: "POST",
    headers,
    body: JSON.stringify({ query, variables: { id } }),
  });
  return { status: res.status, body: await res.text() };
};
const byKey = (did) => ({
  match: { eq: [{ attr: "subject.key" }, { lit: did }] },
});
const grant = (id, principal, can, limit = {}) => ({
  id,
  effect: "allow",
  description: id,
  principal,
  capability: { can, ...limit },
});
const base = [
  grant("owner", { address: host.address }, "read"),
  grant("writer", byKey(host.did), "execute"),
];
const auth = (id, kind, input) => host.call("auth", { id, kind, input });
const protect = (id, grants = []) =>
  auth(id, "INITIALIZE_AUTH", { version: 1, grants: [...base, ...grants] });
let client, hub;
try {
  const drive = await host.create("powerhouse/reactor-drive", "Team");
  const group = await host.create("powerhouse/reactor-group", "Approvers");
  await host.apply(group, "ADD_MEMBER", { address });
  await protect(group);
  const file = await host.call("file", {
    id: drive,
    type: "lab/sprint",
    name: "Proposal",
  });
  const change = (goal) => host.apply(file, "SET_GOAL", { goal });
  await change("Draft in review");
  const readTeam = grant("team", { group }, "read");
  const writeTeam = grant("review", byKey(keys.did), "execute", {
    scope: "global",
    operation: ["SET_GOAL"],
  });
  await protect(file, [readTeam, writeTeam]);
  const restricted = async () =>
    assert.doesNotMatch(
      (await read(file, true)).body,
      /Draft in review|New confidential edit|Review complete/,
    );
  assert.doesNotMatch((await read(file, false)).body, /Draft in review/);
  await restricted();
  const claims = await host.call("enroll", { credential });
  assert.match((await read(file, true)).body, /Draft in review/);
  console.log(
    "PASS  Signed account binding required for protected reads and group membership",
  );
  // What Connect and the TypeScript CLI ask the SDK for, without an audience.
  // `getBearerToken` without options creates a token without an end time.
  for (const [options, status] of [
    [{ expiresIn: 10 }, 200],
    [{ expiresIn: 600 }, 200],
    [{ expiresIn: 7 * 24 * 60 * 60 }, 200],
    [{ expiresIn: 30 * 24 * 60 * 60 }, 401],
    [undefined, 401],
  ]) {
    const response = await fetch(host.url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization:
          "Bearer " + (await keys.getBearerToken(address, options)),
      },
      body: JSON.stringify({ query: "{__typename}" }),
    });
    assert.equal(response.status, status, JSON.stringify(options));
  }
  console.log("PASS  Tokens of stock clients work, and endless tokens do not");
  client = await startConnect(host.url, drive, models, {
    keys,
    address,
    token,
    trusted: { key: host.did, address: owner.address },
  });
  const doc = () => client.read.get(file);
  const goal = async () => (await doc()).state.global.goal;
  await until(
    async () => assert.equal(await goal(), "Draft in review"),
    "protected initial backfill",
  );
  await until(async () => {
    const groupDoc = await client.read.get(group);
    assert.equal(
      groupDoc.state.global.members[0].toLowerCase(),
      address.toLowerCase(),
    );
    const log = await client.module.reactor.getOperations(file);
    assert.equal(log.auth.results[0].action.type, "INITIALIZE_AUTH");
    assert.equal(await goal(), "Draft in review");
  }, "separate auth evidence");
  console.log(
    "PASS  TypeScript Connect receives a protected file and its separately routed group evidence",
  );
  const edit = await client.write.execute(file, "main", [
    Sprint.actions.setGoal({ goal: "Review complete" }),
  ]);
  await edit.readable;
  assert.equal(await goal(), "Review complete");
  await until(
    async () =>
      assert.equal((await host.get(file)).state.goal, "Review complete"),
    "signed member change",
  );
  console.log(
    "PASS  Role-limited TypeScript action replays under the same grant in native Rust",
  );
  await auth(file, "REMOVE_GRANT", { id: "review" });
  await host.apply(group, "REMOVE_MEMBER", { address });
  await change("New confidential edit");
  await restricted();
  const authorized = await host.call("file", {
    id: drive,
    type: "lab/sprint",
    name: "Public checkpoint",
  });
  await until(
    async () =>
      assert.equal(
        (await client.read.get(authorized)).header.name,
        "Public checkpoint",
      ),
    "independent channel progress",
  );
  await delay(150);
  const log = await client.module.reactor.getOperations(file);
  assert.doesNotMatch(JSON.stringify(log), /New confidential edit/);
  console.log(
    "PASS  After revocation other rows keep flowing and the private edit never reaches the peer log",
  );
  await host.apply(group, "ADD_MEMBER", { address });
  await until(
    async () => assert.equal(await goal(), "New confidential edit"),
    "group re-grant",
  );
  assert.equal(
    (await client.module.reactor.getOperations(file)).global.results.filter(
      (op) => op.action.input.goal === "New confidential edit",
    ).length,
    1,
  );
  const privateId = await host.call("file", {
    id: drive,
    type: "lab/sprint",
    name: "Before publication",
    protected: true,
  });
  await host.apply(privateId, "SET_GOAL", { goal: "Shared content" });
  assert.doesNotMatch((await read(privateId, true)).body, /Shared content/);
  await auth(privateId, "SET_GRANT", { grant: writeTeam });
  await until(async () => {
    const doc = await client.read.get(privateId);
    assert.equal(doc.state.global.goal, "Shared content");
    assert.equal(doc.state.auth.creator, host.did);
    assert.equal(doc.state.auth.version, 1);
  }, "protected at genesis and shared for one operation");
  const first = (await client.module.reactor.getOperations(privateId)).document
    .results;
  const seed = first.find((op) => op.action.type === "UPGRADE_DOCUMENT");
  assert.equal(seed.action.input.initialState.auth.creator, host.did);
  assert.equal(seed.action.input.initialState.local, undefined);
  const memberWrite = await client.write.execute(privateId, "main", [
    Sprint.actions.setGoal({ goal: "Returned from TypeScript" }),
  ]);
  await memberWrite.readable;
  await until(
    async () =>
      assert.equal(
        (await host.get(privateId)).state.goal,
        "Returned from TypeScript",
      ),
    "protected at genesis round trip",
  );
  console.log(
    "PASS  Private Rust creation syncs with a scoped TypeScript editor and preserves its signed creator",
  );
  await client.close();
  client = null;
  assert.equal(await host.call("revoke", { claims }), true);
  await restricted();
  console.log(
    "PASS  Re-grant backfills exactly once and session revocation denies future reads",
  );
  // Reverse the roles. A TS authority approves the Rust app's proof, and
  // the policy scopes an address to reading plus exactly one operation.
  hub = await startServer(models, "powerhouse/reactor-drive", {
    keys,
    address,
    token,
    trusted: { key: host.did, address: owner.address },
  });
  const task = (await hub.create("lab/sprint")).header.id;
  const push = async (action) => {
    const result = await hub.write.execute(task, "main", [action]);
    await result.readable;
  };
  const reviewer = grant("reviewer", { address: owner.address }, "read");
  const approve = grant("change", byKey(host.did), "execute", {
    scope: "global",
    operation: ["SET_GOAL"],
  });
  await push(
    initializeAuth({
      version: 1,
      grants: [
        grant("author", { address }, "read"),
        grant("admin", { address }, "execute", { scope: "auth" }),
        grant("write", byKey(keys.did), "execute", { scope: "global" }),
        reviewer,
        approve,
      ],
    }),
  );
  assert.equal((await hub.read.get(task)).state.auth.version, 1);
  await push(Sprint.actions.setGoal({ goal: "Authored in TypeScript" }));
  const pull = async () =>
    host.call("sync", {
      peer: {
        id: "member",
        url: hub.url,
        drive: hub.driveId,
        authenticated: true,
      },
    });
  assert.equal((await pull()).deadLetters, 0);
  assert.equal((await host.get(task)).state.goal, "Authored in TypeScript");
  assert.equal((await host.call("state", { id: task })).auth.version, 1);
  await host.apply(task, "SET_GOAL", { goal: "Member review" });
  await pull();
  await until(
    async () =>
      assert.equal(
        (await hub.read.get(task)).state.global.goal,
        "Member review",
      ),
    "trusted Rust signature",
  );
  console.log(
    "PASS  TypeScript authority identifies the Rust peer, serves protected history, and accepts its scoped write",
  );
  await push(removeGrant({ id: "reviewer" }));
  const gate = () =>
    hub.syncServingGate.scopePredicateById(
      task,
      { address: host.address, key: host.did },
      "main",
    );
  assert.equal((await gate())("global"), true);
  assert.equal((await gate())("local"), false);
  await push(Sprint.actions.setGoal({ goal: "Public to reviewers" }));
  await pull();
  assert.equal((await host.get(task)).state.goal, "Public to reviewers");
  console.log(
    "PASS  Both peers infer scoped read access while a matching execute grant remains",
  );
  await push(removeGrant({ id: "change" }));
  assert.equal((await gate())("global"), false);
  await push(Sprint.actions.setGoal({ goal: "Restricted draft" }));
  await pull();
  assert.equal(
    await host.call("hasGoal", { id: task, goal: "Restricted draft" }),
    false,
  );
  await push(setGrant({ grant: reviewer }));
  await until(async () => {
    const exchange = await pull();
    assert.equal(exchange.deadLetters, 0);
    assert.equal((await host.get(task)).state.goal, "Restricted draft");
  }, "TypeScript re-grant");
  await agree(task, hub, host);
  console.log(
    "PASS  Protected TypeScript server withholds a new edit then backfills it to Rust",
  );
} catch (error) {
  console.error(
    "channels",
    JSON.stringify(await host.call("channels")).slice(0, 1400),
  );
  throw error;
} finally {
  await hub?.close();
  await client?.close();
  await host.close();
}
