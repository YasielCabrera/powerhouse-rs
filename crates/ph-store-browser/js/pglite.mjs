// One namespace maps to a dedicated database. The legacy Connect database
// is never opened. Only this worker has a reference to the writer object.
import { PGlite } from "@electric-sql/pglite";
import { live } from "@electric-sql/pglite/live";
import { memoryBytes, openBytes, removeBytes } from "./bytes.mjs";
import {
  cleanupBytes,
  dropLostRows,
  ProfileFiles,
  removeDatabase,
  shareFlushes,
  shortenLog,
  shrink,
  vacuum,
} from "./files.mjs";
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
 CREATE TABLE IF NOT EXISTS ph_files(
   hash text PRIMARY KEY, header jsonb NOT NULL, CHECK (header->>'hash'=hash)
 );
`;
const version = 1;
// Every commit replaces the record of a document. An event goes only with its
// document.
const cleaned = "ph_records,ph_events";
const pageBytes = 16 * 1024 * 1024;
const pages = {
  records: {
    key: "namespace,key",
    position: "$1::text,$2::text",
    columns: "namespace,key",
  },
  events: {
    key: "ordinal",
    position: "$1::bigint",
    columns: "ordinal::text AS id,document_id",
  },
};
function assert(ok, message) {
  if (!ok) throw new Error(message);
}
globalThis.phJournal = async (handle, method, payload) => {
  const session = active.get(handle);
  assert(session, "StorageClosed");
  if (method === "load") return JSON.stringify(await session.load());
  if (method in pages)
    return JSON.stringify(await session.page(method, JSON.parse(payload)));
  assert(method === "commit", "UnknownJournalCommand");
  return session.commit(...JSON.parse(payload));
};

const profileId = (namespace) => {
  assert(/^[A-Za-z0-9._-]{1,128}$/.test(namespace), "InvalidNamespace");
  return "ph-rust-v1-" + namespace;
};

// Waits while another worker owns the profile. Returns the release.
async function own(id, { signal, onWait } = {}) {
  assert(globalThis.navigator?.locks, "A browser with Web Locks is required");
  const held = Promise.withResolvers();
  const acquired = Promise.withResolvers();
  const request = (options) =>
    navigator.locks.request(id, options, async (token) => {
      acquired.resolve(Boolean(token));
      if (token) await held.promise;
      return Boolean(token);
    });
  let complete = request({ ifAvailable: true });
  complete.catch(acquired.reject);
  if (!(await acquired.promise)) {
    const waited = Promise.withResolvers();
    const stop = onWait?.();
    complete = navigator.locks.request(id, { signal }, async () => {
      waited.resolve();
      await held.promise;
    });
    complete.catch(waited.reject);
    try {
      await waited.promise;
    } finally {
      stop?.();
    }
  }
  return async () => {
    held.resolve();
    await complete;
  };
}

// Removes a profile that no worker can open. It waits for its owner only
// until `signal` aborts. The first directory has the profile itself and goes
// last, so that Clear Storage finds the others again after a stop between them.
export async function eraseProfile({ namespace, directories, signal }) {
  const release = await own(profileId(namespace), { signal }).catch((cause) => {
    throw new Error("StorageOwned: another tab still uses the storage", {
      cause,
    });
  });
  try {
    await removeBytes(namespace);
    for (const directory of directories.toReversed())
      await removeDatabase(directory);
  } finally {
    await release();
  }
}

export const profileDirectory = (namespace) => "idb://" + profileId(namespace);

export async function openJournal({
  namespace = "default",
  directory = profileDirectory(namespace),
  options = {},
  lock = true,
  db: provided,
  bytes: files,
  signal,
  onWait,
  onFault = () => {},
} = {}) {
  const release = lock
    ? await own(profileId(namespace), { signal, onWait })
    : async () => {};
  let db, disk, fault;
  const fail = (error) => {
    if (fault) return;
    fault = error;
    onFault(error);
  };
  // PGlite writes once more when it closes. If that fails, it leaves the
  // connection to IndexedDB open, and nobody can delete or replace the files.
  const shut = () =>
    db.close().catch(async (error) => {
      await disk?.closeFs().catch(() => {});
      throw error;
    });
  try {
    disk =
      !provided && directory.startsWith("idb://")
        ? new ProfileFiles(directory.slice(6), fail)
        : undefined;
    db =
      provided ??
      new PGlite({
        ...options,
        ...(disk ? { fs: disk } : { dataDir: directory }),
        extensions: { live, ...options.extensions },
        relaxedDurability: false,
      });
    await db.waitReady;
    files ??=
      directory === "memory://" || !globalThis.indexedDB
        ? memoryBytes()
        : await openBytes(namespace);
    const session = await attachJournal(db, fail, files);
    await dropLostRows(db);
    await shortenLog(db);
    await shrink(db, "ph_records");
    await vacuum(db, cleaned);
    disk?.start();
    await db.syncToFs();
    await session.pairFiles();
    // The worker is ready before the end of this.
    const moved = session.moveFiles().catch((error) => {
      console.warn("Attached files stay in the database until later", error);
    });
    const close = async (erase) => {
      session.detach();
      await moved;
      try {
        // The host keeps the files of a database that it provided.
        if (erase && provided)
          await db.exec(
            "TRUNCATE ph_events,ph_records,ph_purged,ph_settings,ph_files; DROP TABLE IF EXISTS ph_binary",
          );
        files.close();
        await (erase ? shut().catch(() => {}) : shut());
        await erase?.();
      } finally {
        await release();
      }
    };
    return {
      ...session,
      moved,
      namespace,
      close: () => close(),
      // Closes the profile and removes it, with the other databases that
      // belong to it, before another worker can open it.
      erase: (others = []) =>
        close(async () => {
          await removeBytes(namespace);
          for (const item of [...others, directory]) await removeDatabase(item);
        }),
    };
  } catch (error) {
    try {
      files?.close();
      if (db && !provided) await shut();
    } catch {
      // Report why the profile did not open.
    } finally {
      await release();
    }
    throw error;
  }
}

export async function attachJournal(
  db,
  onFault = () => {},
  files = memoryBytes(),
) {
  const owner = crypto.randomUUID();
  let replaced = 0;
  shareFlushes(db);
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
  // Earlier releases kept the bytes in this table, together with the headers.
  let earlier = (
    await db.query("SELECT to_regclass('ph_binary') IS NOT NULL AS found")
  ).rows[0].found;
  const foundEarlier = async (tx, hash, columns) =>
    earlier
      ? (
          await tx.query(`SELECT ${columns} FROM ph_binary WHERE hash=$1`, [
            hash,
          ])
        ).rows[0]
      : undefined;
  const found = async (tx, hash, columns) => {
    const { rows } = await tx.query(
      "SELECT header FROM ph_files WHERE hash=$1",
      [hash],
    );
    return rows[0] ?? foundEarlier(tx, hash, columns);
  };
  const keep = (tx, hash, header) =>
    tx.query(
      "INSERT INTO ph_files VALUES ($1,$2::jsonb) ON CONFLICT DO NOTHING",
      [hash, JSON.stringify(header)],
    );
  // Another copy of the file repairs one that the browser cannot read.
  const read = (hash) =>
    files.get(hash).catch((error) => {
      console.warn("The browser cannot read an attached file", error);
    });
  // A file comes in while no other one goes, because both can have the same
  // content.
  let turn = Promise.resolve();
  const alone = (change) => {
    const done = turn.then(change);
    turn = done.catch(() => {});
    return done;
  };
  const owns = async (tx) => {
    const held = await tx.query(
      "SELECT 1 FROM ph_owner WHERE id AND owner=$1 FOR UPDATE",
      [owner],
    );
    assert(held.rows.length === 1, "StorageFenceLost");
  };
  let detached = false;
  const handle = ++next;
  const session = {
    db,
    handle,
    owner,
    transaction,
    detach() {
      detached = true;
      active.delete(handle);
    },
    // A worker can end between the bytes of a file and its header.
    async pairFiles() {
      const held = new Set(await files.keys());
      const { rows } = await db.query("SELECT hash FROM ph_files");
      const lost = rows.map(({ hash }) => hash).filter((h) => !held.delete(h));
      if (held.size) await files.remove([...held]);
      if (lost.length)
        await transaction((tx) =>
          tx.query("DELETE FROM ph_files WHERE hash=ANY($1::text[])", [lost]),
        );
    },
    // The table goes away when the bytes of all its rows are safe. After a
    // stop, the next worker continues with the rows that are left.
    async moveFiles() {
      // Without a database for the bytes they stay where they are.
      if (!earlier || files.volatile) return;
      const { rows } = await db.query(
        "SELECT hash FROM ph_binary WHERE hash NOT IN (SELECT hash FROM ph_files)",
      );
      for (const { hash } of rows) {
        if (detached) return;
        await alone(async () => {
          const { rows } = await db.query(
            "SELECT header,content FROM ph_binary WHERE hash=$1",
            [hash],
          );
          // An erasure can have removed it.
          if (!rows.length) return;
          await files.put(hash, rows[0].content);
          await transaction((tx) => keep(tx, hash, rows[0].header));
        });
      }
      await transaction(async (tx) => {
        await tx.exec("DROP TABLE ph_binary");
        earlier = false;
      });
      await vacuum(db, cleaned);
      await db.syncToFs();
    },
    // The owner fully verifies bytes before insertion. Reads (including
    // metadata) must be made through its document authorization boundary.
    // `permit` tells whether a file is still wanted when its turn comes. With
    // `settled`, a removal that runs ends before the answer.
    async binary({
      method,
      hash,
      header,
      content,
      signal,
      validUntil,
      permit,
      settled,
    }) {
      const check = () => {
        signal?.throwIfAborted();
        assert(
          !validUntil || Date.now() < validUntil * 1000,
          "SessionExpiredError",
        );
      };
      const owned = (use, writes = false) =>
        transaction(async (tx) => {
          check();
          await owns(tx);
          const result = await use(tx);
          check();
          return result;
        }, writes);
      if (method === "info") {
        const { rows } = await owned((tx) =>
          tx.query(
            `SELECT count(*)::int held,coalesce(sum((header->>'sizeBytes')::bigint),0)::text bytes
             FROM (SELECT hash,header FROM ph_files ${earlier ? "UNION SELECT hash,header FROM ph_binary" : ""}) files`,
          ),
        );
        return { held: rows[0].held, bytesHeld: Number(rows[0].bytes) };
      }
      if (method === "stat") {
        const look = () => owned((tx) => found(tx, hash, "header"));
        return settled ? alone(look) : look();
      }
      if (method === "get") {
        const file = await owned((tx) => found(tx, hash, "header,content"));
        if (!file || file.content) return file;
        const content = await read(hash);
        check();
        if (content) return { header: file.header, content };
        return owned((tx) => foundEarlier(tx, hash, "header,content"));
      }
      assert(method === "store", "UnknownBinaryCommand");
      assert(
        header.hash === hash && header.sizeBytes === content.byteLength,
        "InvalidAttachment",
      );
      return alone(async () => {
        await permit?.();
        const held = await owned((tx) => found(tx, hash, "header"));
        if (
          held &&
          ((await owned((tx) => foundEarlier(tx, hash, "header"))) ||
            (await read(hash)))
        )
          return held;
        await files.put(hash, content);
        return owned(async (tx) => {
          await keep(tx, hash, header);
          return found(tx, hash, "header");
        }, true);
      });
    },
    // Removes the files that `find` names. After a stop between a header and
    // its bytes, the next worker removes the bytes, see `pairFiles`.
    removeFiles: (find) =>
      alone(async () => {
        const hashes = await find();
        if (!hashes.length) return hashes;
        await transaction(async (tx) => {
          await owns(tx);
          for (const table of earlier
            ? ["ph_files", "ph_binary"]
            : ["ph_files"])
            await tx.query(`DELETE FROM ${table} WHERE hash=ANY($1::text[])`, [
              hashes,
            ]);
        });
        await files.remove(hashes);
        return hashes;
      }),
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
    // The records or the events after the last one that the reader has, in
    // pages. A text with all of them can be longer than a browser permits.
    async page(table, after) {
      const { key, position, columns } = pages[table];
      const { rows } = await db.query(
        `SELECT ${columns},body FROM (
           SELECT *,sum(octet_length(body)) OVER (ORDER BY ${key}) AS size FROM (
             SELECT * FROM ph_${table} ${after.length ? `WHERE (${key})>(${position})` : ""}
             ORDER BY ${key} LIMIT 5000) page) sized
         WHERE size-octet_length(body)<${pageBytes} ORDER BY ${key}`,
        after,
        { rowMode: "array" },
      );
      return rows;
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
        const purged = await tx.query(
          "SELECT document_id FROM ph_purged ORDER BY document_id",
        );
        return {
          version: meta.schema_version,
          position: meta.position,
          data: {
            head: meta.head,
            // The reader asks for their pages.
            records: [],
            events: [],
            purged: purged.rows.map((r) => r.document_id),
            validUntil: null,
          },
        };
      });
    },
    async commit(expected, delta) {
      try {
        const position = await write(expected, delta);
        for (const [, , body] of delta.records) replaced += body.length;
        if (replaced > cleanupBytes) {
          replaced = 0;
          await vacuum(db, cleaned);
        }
        return position;
      } catch (error) {
        // The reactor cannot know if the commit happened, so it needs a new
        // session. An expired account gets one in the same worker.
        if (!(delta.validUntil && Date.now() >= Number(delta.validUntil)))
          onFault(error);
        throw error;
      }
    },
  };
  function write(expected, delta) {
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
      if (delta.forgotten.length)
        await tx.query(
          `DELETE FROM ph_records USING json_array_elements($1::json) r
          WHERE namespace=r->>0 AND key=r->>1`,
          [JSON.stringify(delta.forgotten)],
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
  }
  active.set(handle, session);
  return session;
}
