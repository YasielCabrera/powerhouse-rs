// The start of an object with 20,000 protected documents.
//   node crates/ph-worker/js/build.mjs
//   node crates/ph-worker/tests/large.mjs
import assert from "node:assert/strict";
import { globSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { check, drive, finish, renown } from "./harness.mjs";

const coded = (id) => Buffer.from(id).toString("base64url");

/** Adds copies of these documents to the database of the object, until there
 * are this many of each. The server must not run. */
function multiply(host, ids, count) {
  const files = globSync("**/*.sqlite", { cwd: host.disk });
  const tables = `SELECT 1 FROM sqlite_schema WHERE name = 'ph_store_kv'`;
  for (const file of files) {
    const database = new DatabaseSync(join(host.disk, file));
    try {
      if (!database.prepare(tables).get()) continue;
      // An ID of the same form and length.
      const other = (id, n) => n.toString(16).padStart(8, "0") + id.slice(8);
      const known = ids.flatMap((id) => [id, coded(id)]);
      const pattern = new RegExp(known.join("|"), "g");
      database.function("copied", (text, n) =>
        text?.replace(pattern, (found) => {
          const id = ids.find((id) => id === found || coded(id) === found);
          return id === found ? other(id, n) : coded(other(id, n));
        }),
      );
      database.function("about", (text) => (text.search(pattern) < 0 ? 0 : 1));
      const { head } = database
        .prepare("SELECT head FROM ph_store_clock")
        .get();
      const numbers = `WITH RECURSIVE numbers(n) AS
        (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < ${count - 1})`;
      database.exec(`BEGIN;
        CREATE TEMP TABLE own AS
          SELECT * FROM ph_store_kv WHERE about(entry_key);
        ${numbers} INSERT INTO ph_store_kv
          SELECT namespace, copied(entry_key, n), revision, copied(payload, n)
          FROM numbers, own;
        ${numbers} INSERT INTO ph_store_events
          SELECT ordinal + n * ${head}, copied(document_id, n), branch, scope,
            stream_index, printf('%08x', n) || substr(operation_id, 9),
            copied(payload, n), source_peer
          FROM numbers, (SELECT * FROM ph_store_events ORDER BY ordinal);
        UPDATE ph_store_clock SET head = ${head * count};
        COMMIT;`);
      return database.prepare("SELECT count(*) AS n FROM ph_store_kv").get().n;
    } finally {
      database.close();
    }
  }
  throw Error("The object has no database");
}

const mb = (bytes) => (bytes / 2 ** 20).toFixed(1) + " MB";
const FIND = `{ findDocuments(search: { type: "lab/sprint" }, paging: { limit: 10 }) {
  items { id }
} }`;

await renown(async (url, _, authorization, { second }) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: {
      policy: "DOCUMENT_PERMISSIONS",
      protectedByDefault: true,
      admins: [second.address],
    },
  };
  await check("20,000 protected documents", settings, async (host) => {
    host.headers = { authorization };
    const parent = await drive(host);
    const id = await host.create({ parent });
    /** The first query of an object, and what it needed. */
    const first = async () => {
      const began = performance.now();
      const { findDocuments } = await host.query(FIND);
      const time = performance.now() - began;
      const { read, memory } = await host.usage();
      return { found: findDocuments.items.length, time, read, memory };
    };
    await host.restart();
    const few = await first();
    assert.equal(few.found, 1);

    await host.server.stop();
    const records = multiply(host, [parent, id], 10_000);
    await host.start();
    const many = await first();
    assert.equal(many.found, 10);
    // The bound that a caller notices, with much room for a slow computer.
    assert(many.time < 1000, `${many.time} ms`);
    assert(many.memory < 40 * 2 ** 20, mb(many.memory));
    // With the first pages of the background work, which follows the answer.
    assert(many.read < 10_000, `${many.read} rows`);

    // Nobody but the owner and the administrator sees one of them.
    host.headers = {};
    const { findDocuments } = await host.query(FIND);
    assert.deepEqual(findDocuments.items, []);
    const all = [few, many].map(
      ({ time, read, memory }) =>
        `${time.toFixed(0)} ms, ${read} rows, ${mb(memory)}`,
    );
    return `${all[1]}, with ${records} records. With 2 documents: ${all[0]}`;
  });
});
finish();
