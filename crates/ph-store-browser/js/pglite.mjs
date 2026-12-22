// One namespace maps to a dedicated database. The legacy Connect database
// is never opened. Only this worker has a reference to the writer object.
import { PGlite } from "@electric-sql/pglite";
import { live } from "@electric-sql/pglite/live";
const active = new Map();
let next = 0;
const schema = `
 CREATE TABLE IF NOT EXISTS ph_owner (
   id boolean PRIMARY KEY CHECK(id), schema_version integer NOT NULL,
   generation bigint NOT NULL, head bigint NOT NULL, owner text NOT NULL
 );
 INSERT INTO ph_owner VALUES (true,1,0,0,'') ON CONFLICT DO NOTHING;
 CREATE TABLE IF NOT EXISTS ph_records(
   namespace text NOT NULL, key text NOT NULL, body text NOT NULL,
   PRIMARY KEY(namespace,key)
 );
 CREATE TABLE IF NOT EXISTS ph_events(
   ordinal bigint PRIMARY KEY, document_id text NOT NULL, body text NOT NULL
 );
 CREATE INDEX IF NOT EXISTS ph_events_document ON ph_events(document_id,ordinal);
 CREATE TABLE IF NOT EXISTS ph_purged(document_id text PRIMARY KEY);
 CREATE TABLE IF NOT EXISTS ph_settings(key text PRIMARY KEY, body text NOT NULL);
 CREATE TABLE IF NOT EXISTS ph_binary(
   hash text PRIMARY KEY, header jsonb NOT NULL, content bytea NOT NULL,
   CHECK (header->>'hash'=hash AND octet_length(content)=(header->>'sizeBytes')::bigint)
 );
`;
const version = 1;
function assert(ok, message) {
  if (!ok) throw new Error(message);
}
globalThis.phJournal = async (handle, method, payload) => {
  const session = active.get(handle);
  assert(session, "StorageClosed");
  if (method === "load") return JSON.stringify(await session.load());
  assert(method === "commit", "UnknownJournalCommand");
  return session.commit(...JSON.parse(payload));
};

export async function openJournal({
  namespace = "default",
  directory,
  options = {},
  lock = true,
  db: provided,
} = {}) {
  assert(/^[A-Za-z0-9._-]{1,128}$/.test(namespace), "InvalidNamespace");
  const id = "ph-rust-v1-" + namespace;
  let release, lockComplete, db;
  if (lock) {
    assert(globalThis.navigator?.locks, "A browser with Web Locks is required");
    const held = Promise.withResolvers();
    const acquired = Promise.withResolvers();
    lockComplete = navigator.locks.request(
      id,
      { ifAvailable: true },
      async (token) => {
        if (!token) {
          acquired.reject(new Error("StorageOwned"));
          return;
        }
        acquired.resolve();
        await held.promise;
      },
    );
    lockComplete.catch(acquired.reject);
    await acquired.promise;
    release = held.resolve;
  }
  try {
    db =
      provided ??
      new PGlite(directory ?? "idb://" + id, {
        ...options,
        extensions: { live, ...options.extensions },
        relaxedDurability: false,
      });
    await db.waitReady;
    const session = await attachJournal(db);
    return {
      ...session,
      namespace,
      async close() {
        active.delete(session.handle);
        try {
          await db.close();
        } finally {
          release?.();
          await lockComplete;
        }
      },
    };
  } catch (error) {
    try {
      if (db && !provided) await db.close();
    } finally {
      release?.();
      await lockComplete;
    }
    throw error;
  }
}

export async function attachJournal(db) {
  const owner = crypto.randomUUID();
  // PGlite 0.3.15 suppresses the normal filesystem sync while its
  // transaction flag is set, including during COMMIT. A worker may be
  // terminated before the next query. Flush before publishing a receipt,
  // sending an operation, or handing the journal to another owner.
  const transaction = async (callback, writes = true) => {
    const result = await db.transaction(callback);
    if (writes) await db.syncToFs();
    return result;
  };
  await transaction(async (tx) => {
    await tx.exec(schema);
    const { rows } = await tx.query(
      "UPDATE ph_owner SET owner=$1 WHERE id AND schema_version=$2 RETURNING generation",
      [owner, version],
    );
    assert(rows.length === 1, "StorageSchemaMismatch");
  });
  const handle = ++next;
  const session = {
    db,
    handle,
    owner,
    transaction,
    detach() {
      active.delete(handle);
    },
    // The owner fully verifies bytes before insertion. Reads (including
    // metadata) must be made through its document authorization boundary.
    async binary({ method, hash, header, content, signal, validUntil }) {
      return transaction(
        async (tx) => {
          const check = () => {
            signal?.throwIfAborted();
            assert(
              !validUntil || Date.now() < validUntil * 1000,
              "SessionExpiredError",
            );
          };
          check();
          const held = await tx.query(
            "SELECT 1 FROM ph_owner WHERE id AND owner=$1 FOR UPDATE",
            [owner],
          );
          assert(held.rows.length === 1, "StorageFenceLost");
          if (method === "info") {
            const { rows } = await tx.query(
              "SELECT count(*)::int held,coalesce(sum(octet_length(content)),0)::text bytes FROM ph_binary",
            );
            return { held: rows[0].held, bytesHeld: Number(rows[0].bytes) };
          }
          if (method === "store") {
            check();
            await tx.query(
              "INSERT INTO ph_binary (hash,header,content) VALUES ($1,$2::jsonb,$3) ON CONFLICT DO NOTHING",
              [hash, JSON.stringify(header), content],
            );
          }
          if (method === "remove") {
            await tx.query("DELETE FROM ph_binary WHERE hash=$1", [hash]);
            check();
            return;
          }
          assert(
            ["store", "get", "stat"].includes(method),
            "UnknownBinaryCommand",
          );
          const { rows } = await tx.query(
            method === "get"
              ? "SELECT header,content FROM ph_binary WHERE hash=$1"
              : "SELECT header FROM ph_binary WHERE hash=$1",
            [hash],
          );
          check();
          return rows[0];
        },
        method === "store" || method === "remove",
      );
    },
    async settings(name, initial) {
      return transaction(async (tx) => {
        if (initial !== undefined)
          await tx.query(
            "INSERT INTO ph_settings VALUES ($1,$2) ON CONFLICT DO NOTHING",
            [name, initial],
          );
        return (
          await tx.query("SELECT body FROM ph_settings WHERE key=$1", [name])
        ).rows[0]?.body;
      }, initial !== undefined);
    },
    async load() {
      return db.transaction(async (tx) => {
        const meta = (
          await tx.query(
            "SELECT head::text, generation::text AS position, schema_version FROM ph_owner WHERE id AND owner=$1",
            [owner],
          )
        ).rows[0];
        assert(meta, "StorageOwnerLost");
        const records = await tx.query(
          "SELECT namespace,key,body FROM ph_records ORDER BY namespace,key",
          [],
          { rowMode: "array" },
        );
        const events = await tx.query(
          "SELECT ordinal::text,document_id,body FROM ph_events ORDER BY ph_events.ordinal",
          [],
          { rowMode: "array" },
        );
        const purged = await tx.query(
          "SELECT document_id FROM ph_purged ORDER BY document_id",
        );
        return {
          version: meta.schema_version,
          position: meta.position,
          data: {
            head: meta.head,
            records: records.rows,
            events: events.rows,
            purged: purged.rows.map((r) => r.document_id),
            validUntil: null,
          },
        };
      });
    },
    async commit(expected, delta) {
      return transaction(async (tx) => {
        const meta = (
          await tx.query(
            `UPDATE ph_owner SET head=$1, generation=generation+1
            WHERE id AND owner=$2 AND generation=$3 AND head<=$1
            AND ($4::bigint IS NULL OR $4::bigint>floor(extract(epoch FROM clock_timestamp())*1000))
            RETURNING generation::text AS position`,
            [delta.head, owner, expected, delta.validUntil],
          )
        ).rows[0];
        assert(meta, "StorageFenceLost");
        if (delta.records.length)
          await tx.query(
            `INSERT INTO ph_records
          SELECT r->>0,r->>1,r->>2 FROM json_array_elements($1::json) r
          ON CONFLICT(namespace,key) DO UPDATE SET body=excluded.body`,
            [JSON.stringify(delta.records)],
          );
        if (delta.events.length)
          await tx.query(
            `INSERT INTO ph_events
          SELECT (r->>0)::bigint,r->>1,r->>2 FROM json_array_elements($1::json) r`,
            [JSON.stringify(delta.events)],
          );
        for (const id of delta.purged) {
          await tx.query("DELETE FROM ph_events WHERE document_id=$1", [id]);
          await tx.query(
            "INSERT INTO ph_purged VALUES ($1) ON CONFLICT DO NOTHING",
            [id],
          );
        }
        return meta.position;
      });
    },
  };
  active.set(handle, session);
  return session;
}
