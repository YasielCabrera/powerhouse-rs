// A search for a type lists the document that changed last on this server
// first. A change that arrives late counts from its arrival, on both sides,
// whatever time its author wrote.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { PGlite } from "@electric-sql/pglite";
import { ReactorBuilder, ReactorClientBuilder } from "@powerhousedao/reactor";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { equivalent, rust, until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";
import { Sprint } from "./sprint.ts";

const TYPE = "lab/sprint";
const goal = (text, time = Date.now()) => ({
  ...Sprint.actions.setGoal({ goal: text }),
  timestampUtcMs: new Date(time).toISOString(),
});

/** One page of the documents of the type, over GraphQL. */
async function page(url, limit = 100, cursor = "") {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: `query($paging: PagingInput) {
        findDocuments(search: { type: "${TYPE}" }, paging: $paging) {
          items { id lastModifiedAtUtcIso } cursor hasNextPage
        }
      }`,
      variables: { paging: { limit, cursor } },
    }),
  });
  const { data, errors } = await response.json();
  assert.equal(errors, undefined, JSON.stringify(errors));
  return data.findDocuments;
}
/** Each time of an index has only milliseconds. */
const pause = () => delay(5);

const ts = await startServer();
const native = await rust();
try {
  const servers = { TypeScript: ts.url, Rust: native.url };
  const names = new Map();
  const list = async (url, ...rest) => {
    const { items, ...more } = await page(url, ...rest);
    return { ...more, items, names: items.map(({ id }) => names.get(id)) };
  };
  const both = async (expected, label) => {
    for (const [side, url] of Object.entries(servers)) {
      const { names } = await list(url);
      assert.deepEqual(names, expected, `${side}: ${label}`);
    }
    console.log(`PASS  ${label}: ${expected.join(" ")}`);
  };
  const exchange = (id) =>
    until(async () => {
      await native.sync("office", ts, ts.driveId);
      await equivalent(ts, native, id);
    }, "an exchange");
  const ids = {};
  const made = {};
  for (const name of ["A", "B", "C"]) {
    const { header } = await ts.create(TYPE);
    names.set((ids[name] = header.id), name);
    made[name] = Date.now();
    await exchange(header.id);
    await delay(50);
  }
  await both(["C", "B", "A"], "after the creation");

  // Rust writes an edit that is older than the documents B and C.
  await native.call("apply", {
    id: ids.A,
    kind: "SET_GOAL",
    input: { goal: "late in TypeScript" },
    time: new Date(made.A + 10).toISOString(),
  });
  await exchange(ids.A);
  await both(["A", "C", "B"], "an old edit arrives in TypeScript");
  await pause();
  await (
    await ts.write.execute(ids.B, "main", [goal("late in Rust", made.B + 10)])
  ).readable;
  await exchange(ids.B);
  await both(["B", "A", "C"], "an old edit arrives in Rust");
  // The documents still have the time of the author.
  for (const url of Object.values(servers)) {
    const { items } = await list(url);
    const times = Object.fromEntries(
      items.map((item) => [names.get(item.id), item.lastModifiedAtUtcIso]),
    );
    assert.ok(times.B < times.C, JSON.stringify(times));
    assert.ok(times.A < times.B, JSON.stringify(times));
  }

  // The last document changes between two pages, and moves to the front.
  const first = {};
  for (const [side, url] of Object.entries(servers))
    first[side] = await list(url, 1);
  await pause();
  await native.apply(ids.C, "SET_GOAL", { goal: "between two pages" });
  await exchange(ids.C);
  const seen = {};
  for (const [side, url] of Object.entries(servers)) {
    seen[side] = [...first[side].names];
    let { cursor, hasNextPage } = first[side];
    while (hasNextPage) {
      const next = await list(url, 1, cursor);
      seen[side].push(...next.names);
      ({ cursor, hasNextPage } = next);
    }
  }
  // The cursor is a number of rows. So B comes twice, and C only at the front.
  assert.deepEqual(seen.TypeScript, ["B", "B", "A"]);
  assert.deepEqual(seen.Rust, seen.TypeScript);
  console.log("PASS  A change between two pages:", JSON.stringify(seen));
  await both(["C", "B", "A"], "after it");
} finally {
  await native.close();
  await ts.close();
}

// TypeScript makes its index again from the operations, so it has the order in
// which they were written. The times of the authors have no effect.
const database = new PGlite();
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const open = async () => {
  const db = new Kysely({ dialect: new PGliteDialect(database) });
  const signer = new RenownCryptoSigner(keys, "TypeScript");
  return new ReactorClientBuilder()
    .withReactorBuilder(
      new ReactorBuilder().withKysely(db).withDocumentModelSources([Sprint]),
    )
    .withSigner(signer)
    .buildModule();
};
const order = async ({ read }) =>
  (await read.find({ type: TYPE })).results.map(({ header }) => header.id);
let peer = await open();
const made = [];
for (let n = 0; n < 3; n++) {
  const { header } = await (await peer.write.createEmpty(TYPE)).document();
  made.push(header.id);
  await pause();
}
const [a, b, c] = made;
const old = goal("old", Date.now() - 3);
await (
  await peer.write.execute(a, "main", [old])
).readable;
assert.deepEqual(await order(peer), [a, c, b]);
await peer.reactorModule.shutdown();
if (database.closed) throw Error("the database closed");
const { rows } = await database.query(
  `SELECT table_schema AS schema, table_name AS name
   FROM information_schema.tables
   WHERE table_name IN ('DocumentSnapshot', 'SlugMapping', 'ViewState')`,
);
assert.equal(rows.length, 3);
for (const { schema, name } of rows)
  await database.exec(`DELETE FROM "${schema}"."${name}"`);
peer = await open();
assert.deepEqual(await order(peer), [a, c, b]);
console.log("PASS  TypeScript has the same order after a new index");
await peer.reactorModule.shutdown();
