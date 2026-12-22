// Read the same collection through two real GraphQL-over-SSE servers.
// Each mutation is committed independently under that server's identity.
import assert from "node:assert/strict";
import { createClient } from "graphql-sse";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { mkdir, writeFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { startServer } from "./server.ts";
import { rust, until } from "./mesh-peer.mjs";

async function request(peer, query) {
  const response = await fetch(peer.url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query }),
    signal: AbortSignal.timeout(10000),
  });
  const value = await response.json();
  assert.equal(value.errors, undefined, JSON.stringify(value.errors));
  assert.ok(response.ok);
  return value.data;
}

function edit(peer, field) {
  return request(peer, `mutation { ${field} }`);
}

async function isDeleted(peer, id) {
  // The history of a deleted document stays readable on both servers.
  const { documentOperations } = await request(
    peer,
    `{ documentOperations(filter:{documentIdOrSlug:"${id}",actionTypes:["DELETE_DOCUMENT"]}) { items { id } }}`,
  );
  return documentOperations.items.length > 0;
}

async function cascade(peer) {
  const ids = {};
  for (const key of [
    "root",
    "outside",
    "onlyChild",
    "placement",
    "shared",
    "referenced",
  ]) {
    ids[key] = (
      await edit(peer, 'createEmptyDocument(documentType:"lab/sprint"){id}')
    ).createEmptyDocument.id;
  }
  for (const [src, dest, kind] of [
    ["root", "onlyChild", "child"],
    ["root", "placement", "drive/child"],
    ["root", "shared", "child"],
    ["outside", "shared", "child"],
    ["root", "referenced", "child"],
    ["outside", "referenced", "references"],
  ]) {
    await edit(
      peer,
      `addRelationship(sourceIdOrSlug:"${ids[src]}",targetIdOrSlug:"${ids[dest]}",relationshipType:"${kind}"){id}`,
    );
  }
  await edit(peer, `deleteDocument(idOrSlug:"${ids.root}",propagate:CASCADE)`);
  const state = {};
  for (const [name, id] of Object.entries(ids)) {
    if (await isDeleted(peer, id)) {
      state[name] = "deleted";
      continue;
    }
    const { edges } = await request(
      peer,
      `{ edges:documentIncomingRelationshipEdges(targetIdOrSlug:"${id}"){items{sourceId relationshipType}} }`,
    );
    state[name] = edges.items
      .map(
        ({ sourceId, relationshipType }) =>
          Object.keys(ids).find((name) => ids[name] === sourceId) +
          ":" +
          relationshipType,
      )
      .sort();
  }
  return state;
}

function changes(peer, filter) {
  const ready = Promise.withResolvers();
  const events = [];
  let failure;
  const client = createClient({
    url: peer.url + "/stream",
    retryAttempts: 0,
    on: { connected: () => ready.resolve() },
  });
  const cancel = client.subscribe(
    {
      query: `subscription { documentChanges${filter} { type documents { id name } context {parentId childId} } }`,
    },
    {
      next(response) {
        if (response.errors) failure = Error(JSON.stringify(response.errors));
        else events.push(response.data.documentChanges);
      },
      error(e) {
        failure = e;
        ready.reject(e);
      },
      complete() {},
    },
  );
  return {
    events,
    ready: ready.promise,
    check() {
      if (failure) throw failure;
    },
    close() {
      cancel();
      client.dispose();
    },
  };
}

const other = await rust("--lab");
const peers = [other];
const subscriptions = [];
try {
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const server = await startServer([], undefined, {
    keys,
    address: "0x0000000000000000000000000000000000000011",
    token: async () => undefined,
    trusted: { address: other.address, key: other.did },
  });
  peers.unshift(server);
  const parent = (await server.create("lab/sprint")).header.id;
  const child = (await server.create("lab/sprint")).header.id;
  await other.sync("base", server, server.driveId);
  const filters = [
    "",
    '(search:{type:"lab/sprint"})',
    `(search:{parentId:"${parent}"})`,
  ];
  for (const peer of peers) {
    subscriptions.push(filters.map((filter) => changes(peer, filter)));
  }
  const connected = Promise.all(subscriptions.flat().map((s) => s.ready));
  const timeout = AbortSignal.timeout(15000);
  await Promise.race([
    connected,
    new Promise((_, reject) =>
      timeout.addEventListener(
        "abort",
        () => reject(Error("SSE did not connect")),
        { once: true },
      ),
    ),
  ]);
  await delay(100);
  const edge = `(sourceIdOrSlug:"${parent}",targetIdOrSlug:"${child}",relationshipType:"references"){id}`;
  const steps = [
    [
      `renameDocument(documentIdOrSlug:"${child}",name:"Day one"){id}`,
      "UPDATED",
      1,
    ],
    ["addRelationship" + edge, "CHILD_ADDED", 2],
    ["removeRelationship" + edge, "CHILD_REMOVED", 2],
    [`deleteDocument(idOrSlug:"${child}",propagate:ORPHAN)`, "DELETED", 0],
    [
      `renameDocument(documentIdOrSlug:"${parent}",name:"End"){id}`,
      "UPDATED",
      1,
    ],
  ];
  const lengths = [0, 0, 0];
  for (const [command, type, filtered] of steps) {
    await Promise.all(peers.map((peer) => edit(peer, command)));
    lengths[0] += type === "DELETED" ? 2 : 1;
    if (filtered) lengths[filtered]++;
    await until(async () => {
      for (const results of subscriptions) {
        for (const [i, s] of results.entries()) {
          s.check();
          assert.equal(s.events.length, lengths[i], JSON.stringify(s.events));
        }
        if (type !== "DELETED")
          assert.equal(results[0].events.at(-1).type, type);
      }
    }, type);
  }
  const logs = subscriptions.map((group) => group.map((s) => s.events));
  assert.deepEqual(logs[0], logs[1]);
  assert.deepEqual(logs[0][0][1], {
    type: "CHILD_ADDED",
    documents: [],
    context: { parentId: parent, childId: child },
  });
  assert.deepEqual(logs[0][0][3], {
    type: "DELETED",
    documents: [],
    context: { parentId: null, childId: child },
  });
  assert.deepEqual(logs[0][0][4], {
    type: "CHILD_REMOVED",
    documents: [],
    context: { parentId: server.driveId, childId: child },
  });
  assert.equal(logs[0][0][5].type, "UPDATED");
  await mkdir("target/conformance", { recursive: true });
  await writeFile(
    "target/conformance/document-changes.json",
    JSON.stringify({ typescript: logs[0], rust: logs[1] }, null, 2) + "\n",
  );
  console.log(
    "PASS  TypeScript and Rust event order, document and edge filters, delete context and delivery over six live SSE subscriptions",
  );
  for (const sub of subscriptions.splice(0).flat()) sub.close();
  const [reference, candidate] = await Promise.all(peers.map(cascade));
  assert.deepEqual(candidate, reference);
  assert.deepEqual(reference, {
    root: "deleted",
    outside: [],
    onlyChild: "deleted",
    placement: ["root:drive/child"],
    shared: ["outside:child", "root:child"],
    referenced: ["outside:references", "root:child"],
  });
  console.log(
    "PASS  Cascade deletes exclusive children and preserves shared, referenced and drive-only placements with their incoming edges",
  );
} finally {
  for (const sub of subscriptions.flat()) sub.close();
  await Promise.all(peers.map((p) => p.close()));
}
