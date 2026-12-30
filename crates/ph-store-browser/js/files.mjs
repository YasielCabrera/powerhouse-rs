// PGlite keeps each database file in memory, and in IndexedDB as one value.
// Chromium refuses a value above about 127 MiB, and every flush writes the
// whole file again. So a large file is stored here as many small values, and a
// flush writes only the ones that changed.
import { IdbFs } from "@electric-sql/pglite";

const MIB = 1024 * 1024;
/** A smaller file stays one value. The write-ahead log is larger. */
export const splitAbove = MIB / 4;
/** Each commit writes at least the parts of the log that it changes. */
export const partSize = MIB / 16;
// Each version of the IndexedDB database keeps out the releases that cannot
// read its files: 21 has every file in one value, and 22 has parts of 1 MiB.
const smallParts = 23;
// An earlier release stored each MiB of a file as one part, with the number of
// this MiB as its key. A small part has its place in the MiB after that. So all
// parts follow each other in their order, also while a file has both kinds.
const perMib = MIB / partSize;
const mibKey = (path, mib) => path + "\n" + String(mib).padStart(6, "0");
const mibOf = (index) => Math.floor(index / perMib);
const partKey = (path, index) =>
  mibKey(path, mibOf(index)) + "." + String(index % perMib).padStart(2, "0");
/** The keys of all parts, or of those from this one on. */
const partsOf = (path, from = 0) =>
  IDBKeyRange.bound(
    from % perMib ? partKey(path, from) : mibKey(path, mibOf(from)),
    path + "\n~",
  );

// Writes all changed files in one IndexedDB transaction, or none of them. With
// `onFault`, a failed write is the last one, and the owner has to open the
// database again. Without it, the next write also has the changes of this one.
export class ProfileFiles extends IdbFs {
  #open = false;
  // The files that the browser has in parts, by their path. Each one has its
  // node in the memory, the parts that changed since the last flush, and each
  // MiB that is still one part. After a flush that failed, nobody knows its
  // parts, so it is not `known`.
  #split = new Map();
  // When a file changed last.
  #time = 0;
  // The files that were written since the last flush. Without this set, files can
  // also be new, gone or renamed, and the next flush has to look at all of them.
  #written;
  // The files in the browser and their times. Nobody else writes them while the
  // worker has the profile, so it needs the slow list only when it opens the
  // profile and after a flush that failed.
  #stored;
  constructor(name, onFault) {
    super(name);
    this.onFault = onFault;
  }
  // PGlite 0.3.15 looks for its connection under another name and leaves it
  // open. Until the worker ends, nobody could then delete the database.
  async closeFs() {
    this.#connections["/pglite/" + this.dataDir]?.close();
    await super.closeFs();
  }
  async initialSyncFs() {
    const { FS } = this.pg.Module;
    await this.#connect();
    this.#track(FS.filesystems);
    this.#storeParts(FS);
    this.#keepList(FS);
    await super.initialSyncFs();
  }
  get #connections() {
    return this.pg.Module.FS.filesystems.IDBFS.dbs;
  }
  // PGlite opens only the first version. It also creates a new profile.
  async #connect() {
    const name = "/pglite/" + this.dataDir;
    const request = indexedDB.open(name);
    let isNew = false;
    request.onupgradeneeded = () => {
      isNew = true;
      request.transaction.abort();
    };
    const db = await answer(request).catch((error) => {
      if (!isNew) throw error;
    });
    if (!db) return;
    if (db.version > smallParts) {
      db.close();
      throw new Error("StorageSchemaMismatch: a later release wrote the files");
    }
    this.#connections[name] = db;
  }
  async #useSmallParts() {
    const name = "/pglite/" + this.dataDir;
    if (this.#connections[name].version === smallParts) return;
    this.#connections[name].close();
    const request = indexedDB.open(name, smallParts);
    this.#connections[name] = await answer(request);
  }
  // PGlite writes, extends and truncates a file only through these functions.
  // A flush finds a changed file by its time alone, and PGlite does not set that
  // of a file that became shorter. So each change here has a time of its own,
  // also if the clock stands still or goes back.
  // Another version of PGlite could write in a new way, which would lose changes
  // without an error. Run the profile `browser` before you update it.
  #track({ MEMFS, IDBFS }) {
    const { dir, file } = MEMFS.ops_table;
    const [folders, nodes, streams] = [dir.node, file.node, file.stream];
    // PostgreSQL also has files outside the database, which nobody stores.
    const add = (node) => {
      if (node.mount.type === IDBFS) this.#written?.add(node);
    };
    const touch = (node) => {
      add(node);
      this.#time = Math.max(this.#time + 1, Date.now());
      node.mtime = node.ctime = this.#time;
    };
    const { mknod } = folders;
    folders.mknod = (...args) => {
      const node = mknod(...args);
      touch(node);
      this.#written = undefined;
      return node;
    };
    for (const name of ["rename", "unlink", "rmdir"]) {
      const change = folders[name];
      folders[name] = (...args) => {
        this.#written = undefined;
        return change(...args);
      };
    }
    const changed = (node, from, to) => {
      touch(node);
      for (const file of this.#split.values())
        if (file.node === node)
          for (let i = Math.floor(from / partSize); i * partSize < to; i++)
            file.changed.add(i);
    };
    const { setattr } = nodes;
    nodes.setattr = (node, attr) => {
      const before = node.usedBytes;
      add(node);
      setattr(node, attr);
      if (attr.size !== undefined && node.usedBytes !== before)
        changed(node, Math.min(before, node.usedBytes), node.usedBytes);
    };
    const { write, allocate, msync } = streams;
    streams.write = (stream, buffer, offset, length, position, canOwn) => {
      const from = Math.min(position, stream.node.usedBytes);
      const size = write(stream, buffer, offset, length, position, canOwn);
      changed(stream.node, from, position + size);
      return size;
    };
    streams.allocate = (stream, offset, length) => {
      const from = stream.node.usedBytes;
      allocate(stream, offset, length);
      changed(stream.node, from, stream.node.usedBytes);
    };
    streams.msync = (stream, buffer, offset, length, flags) => {
      const result = msync(stream, buffer, offset, length, flags);
      changed(stream.node, offset, offset + length);
      return result;
    };
  }
  // With the list in memory, a flush also takes its copy of the files in one
  // step. No transaction can change them between the list and the copy.
  #keepList(FS) {
    const { IDBFS } = FS.filesystems;
    const { getLocalSet, getRemoteSet, reconcile } = IDBFS;
    IDBFS.getLocalSet = (mount, done) => {
      const written = this.#stored && this.#written;
      this.#written = new Set();
      if (!written) return getLocalSet(mount, done);
      const entries = { ...this.#stored };
      for (const node of written)
        // PostgreSQL can still write to a file that it deleted.
        if (node.parent.contents[node.name] === node)
          entries[FS.getPath(node)] = { timestamp: new Date(node.mtime) };
      done(null, { type: "local", entries });
    };
    IDBFS.getRemoteSet = (mount, done) => {
      if (!this.#stored) return getRemoteSet(mount, done);
      const db = IDBFS.dbs[mount.mountpoint];
      done(null, { type: "remote", db, entries: this.#stored });
    };
    IDBFS.reconcile = (from, to, done) => {
      this.#stored = undefined;
      reconcile(from, to, (error) => {
        if (!error) this.#stored = from.entries;
        done(error);
      });
    };
  }
  #storeParts(FS) {
    const { IDBFS } = FS.filesystems;
    const { loadLocalEntry, loadRemoteEntry } = IDBFS;
    const { storeLocalEntry, storeRemoteEntry, removeRemoteEntry } = IDBFS;
    const nodeOf = (path) => FS.lookupPath(path).node;

    IDBFS.loadLocalEntry = (path, done) => {
      let node;
      try {
        node = nodeOf(path);
      } catch (error) {
        return done(error);
      }
      const { contents } = node;
      loadLocalEntry(path, done);
      // It drops the spare memory of a file, and then the next write has to
      // copy the whole file.
      if (FS.isFile(node.mode)) node.contents = contents;
    };
    IDBFS.storeRemoteEntry = (files, path, entry, done) => {
      const written = (error) => {
        done(error);
        // Without this abort, a refused file leaves the other files of the
        // same flush on the disk, and they can belong to a later checkpoint.
        if (error)
          try {
            files.transaction.abort();
          } catch {}
      };
      const { contents, ...rest } = entry;
      const size = contents?.byteLength ?? 0;
      let file = this.#split.get(path);
      if (file && file.node !== nodeOf(path)) {
        try {
          files.delete(partsOf(path));
        } catch (error) {
          return written(error);
        }
        this.#split.delete(path);
        file = undefined;
      }
      if (!file && size <= splitAbove) {
        // The browser would store the spare memory of the file as well.
        if (contents && contents.buffer.byteLength > size)
          entry = { ...rest, contents: contents.slice() };
        return storeRemoteEntry(files, path, entry, written);
      }
      const count = Math.ceil(size / partSize);
      const whole = file?.whole ?? new Set();
      try {
        const changed = file?.known ? file.changed : new Set();
        const add = (from, to) => {
          for (let i = from; i < to; i++) changed.add(i);
        };
        if (!file?.known) {
          files.delete(partsOf(path));
          whole.clear();
          add(0, count);
        }
        // A MiB that was one part gets small ones with its first change. Nobody
        // notes a change if the file ends at a small part inside of it now.
        const mibs = new Set([...changed].map(mibOf));
        if (count % perMib) mibs.add(mibOf(count));
        for (const mib of mibs)
          if (whole.delete(mib)) {
            files.delete(mibKey(path, mib));
            add(mib * perMib, (mib + 1) * perMib);
          }
        for (const index of changed) {
          if (index >= count) continue;
          const from = index * partSize;
          const part = contents.slice(from, from + partSize);
          const request = files.put(part, partKey(path, index));
          request.onerror = (event) => {
            event.preventDefault();
            written(request.error);
          };
        }
        // A file can also become smaller.
        files.delete(partsOf(path, count));
      } catch (error) {
        return written(error);
      }
      this.#remember(path, nodeOf(path), whole);
      storeRemoteEntry(files, path, { ...rest, size }, written);
    };
    IDBFS.removeRemoteEntry = (files, path, done) => {
      try {
        if (this.#split.has(path)) {
          files.delete(partsOf(path));
          // Without the node, its memory is free. The parts can still be there
          // if this flush fails.
          this.#split.set(path, { changed: new Set(), known: false });
        }
        removeRemoteEntry(files, path, done);
      } catch (error) {
        done(error);
      }
    };
    IDBFS.loadRemoteEntry = (files, path, done) =>
      loadRemoteEntry(files, path, (error, entry) => {
        if (error || entry.size === undefined) return done(error, entry);
        const { size, ...rest } = entry;
        const failed = (cause) =>
          done(Error(`the database file ${path} is not complete`, { cause }));
        const keys = files.getAllKeys(partsOf(path));
        const parts = files.getAll(partsOf(path));
        parts.onerror = (event) => {
          event.preventDefault();
          failed(parts.error);
        };
        // The browser answers in the order of the requests.
        parts.onsuccess = () => {
          try {
            const contents = new Uint8Array(size);
            let end = 0;
            for (const part of parts.result) {
              contents.set(part, end);
              end += part.byteLength;
            }
            if (end !== size) throw Error(`${end} of ${size} bytes`);
            const whole = new Set();
            for (const key of keys.result) {
              const place = key.slice(path.length + 1);
              if (!place.includes(".")) whole.add(Number(place));
            }
            done(null, { ...rest, contents, whole });
          } catch (error) {
            failed(error);
          }
        };
      });
    IDBFS.storeLocalEntry = (path, { whole, ...entry }, done) => {
      this.#time = Math.max(this.#time, Number(entry.timestamp));
      storeLocalEntry(path, entry, (error) => {
        if (whole && !error) this.#remember(path, nodeOf(path), whole);
        done(error);
      });
    };
  }
  #remember(path, node, whole) {
    this.#split.set(path, { node, changed: new Set(), whole, known: true });
  }
  // PGlite also writes while it opens. A file that is too large must become
  // smaller first, so nothing is written until the caller is ready.
  start() {
    this.#open = true;
  }
  async syncToFs() {
    if (!this.#open) return;
    // After a failed flush the memory is ahead of the disk. Only a new owner
    // that reads the disk again can continue.
    if (this.fault) throw this.fault;
    if (this.#written?.size === 0) return;
    try {
      await this.#useSmallParts();
      await super.syncToFs();
    } catch (cause) {
      const reason = [cause?.name, cause?.message].filter(Boolean).join(": ");
      const failure = new Error("StorageWriteFailed: " + reason, { cause });
      for (const file of this.#split.values()) file.known = false;
      this.#written = undefined;
      if (this.onFault) {
        this.fault ??= failure;
        this.onFault(this.fault);
      }
      throw failure;
    }
  }
}

// PGlite returns at once from a flush while another one waits to start. So a
// transaction could give its receipt before its bytes were in the browser. Here
// each call waits for a flush that starts after it, and shares it with the other
// calls that wait.
export function shareFlushes(db) {
  const flush = db.syncToFs.bind(db);
  let last = Promise.resolve();
  let next;
  db.syncToFs = () => {
    next ??= last = last
      .catch(() => {})
      .then(() => {
        next = undefined;
        return flush();
      });
    return next;
  };
}

// PGlite has no autovacuum, so the old copy of each row that a change replaces
// stays in the file. An owner cleans its database when it opens it, and after
// each change of about this size.
export const cleanupBytes = 16 * MIB;
// VACUUM makes the space available again but keeps the file. Only a copy of the
// live rows makes a large file small. Without a name, this looks at each table.
export async function shrink(db, table = null) {
  const { rows } = await db.query(
    `SELECT item.oid::regclass::text AS name,
       (SELECT string_agg(format('coalesce(pg_column_size(%I),0)',attname),'+')
        FROM pg_attribute WHERE attrelid=item.oid AND attnum>0 AND NOT attisdropped) AS columns,
       size.bytes::float8 AS size
     FROM pg_class item, LATERAL (SELECT greatest(pg_relation_size(item.oid),
       coalesce(pg_relation_size(nullif(item.reltoastrelid,0)),0)) AS bytes) size
     WHERE item.relkind='r' AND item.relnamespace::regnamespace::text !~ '^(pg_|information_schema$)'
       AND ($1::text IS NULL OR item.oid=to_regclass($1)) AND size.bytes>$2`,
    [table, 32 * MIB],
  );
  for (const { name, columns, size } of rows) {
    // Each row has a header of 28 bytes.
    const live = await db.query(
      `SELECT coalesce(sum(28+${columns ?? 0}),0)::float8 AS bytes FROM ${name}`,
    );
    if (size > 2 * live.rows[0].bytes) await db.exec(`VACUUM FULL ${name}`);
  }
}
export async function vacuum(db, tables = "") {
  await db.exec("VACUUM " + tables);
  // The write-ahead log has a copy of everything that was written. PGlite keeps
  // it in memory and in the browser, and never makes a checkpoint by itself.
  await db.exec("CHECKPOINT");
}
// PostgreSQL keeps old files of its log for later writes. Here they would fill
// the memory: as much as the largest change since the last checkpoint. PGlite
// reads no settings from its files, so every session needs this. The recovery at
// a start comes before it. After a worker that ended without a checkpoint, it
// can keep as much as that worker had in its log, until later writes use it.
export async function shortenLog(db) {
  await db.exec("SET wal_recycle=off");
}
// The size of everything that was ever written to the log.
export async function logBytes(db) {
  const { rows } = await db.query(
    "SELECT (pg_current_wal_insert_lsn()-'0/0')::float8 AS bytes",
  );
  return rows[0].bytes;
}
// Earlier releases did not store that a table became shorter. The rows that were
// at its end came back, but no index names them.
export async function dropLostRows(db) {
  // A sample reads the table itself. Everything else here reads an index.
  const inTable = (table) => `${table} TABLESAMPLE SYSTEM (100)`;
  await db.transaction(async (tx) => {
    await tx.exec(
      "SET LOCAL enable_seqscan=off; SET LOCAL enable_tidscan=off; SET LOCAL enable_hashjoin=off",
    );
    const differs = async (table, key) => {
      const { rows } = await tx.query(
        `SELECT (SELECT count(*) FROM ${inTable(table)})<>
                (SELECT count(*) FROM (SELECT DISTINCT ${key} FROM ${table}) keys) AS lost`,
      );
      return rows[0].lost;
    };
    // They were deleted, so they go again. If such a release also copied the
    // table, two rows can have one key, and the later one is right.
    if (await differs("ph_records", "namespace,key"))
      await tx.exec(
        `WITH held AS MATERIALIZED (SELECT ctid AS place,namespace,key FROM ${inTable("ph_records")})
         DELETE FROM ph_records WHERE ctid=ANY(ARRAY(
           SELECT place FROM held WHERE place<>ALL(ARRAY(
             SELECT item.ctid FROM ph_records item
             WHERE item.namespace=held.namespace AND item.key=held.key))));
         DELETE FROM ph_records old USING ph_records item
         WHERE item.namespace=old.namespace AND item.key=old.key
           AND age(item.xmin)<age(old.xmin)`,
      );
    // An event goes only with its document. Any other difference is damage, and
    // then the profile must not open without the event.
    if (await differs("ph_events", "ordinal"))
      await tx.exec(
        `DELETE FROM ph_events WHERE ctid=ANY(ARRAY(
           SELECT ctid FROM ${inTable("ph_events")}
           WHERE document_id IN (SELECT document_id FROM ph_purged)))`,
      );
  });
}
function answer(request) {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}
const databaseName = (directory) => "/pglite/" + directory.slice(6);
// Gives the bytes of each file of a database to `visit`, or of each part of a
// file, until it returns true. A page of PostgreSQL is never in two parts.
// Changes nothing, so another worker can have it open.
export async function readFiles(directory, visit) {
  const request = indexedDB.open(databaseName(directory));
  // Somebody deleted it just now. Do not create it again.
  request.onupgradeneeded = () => request.transaction.abort();
  const db = await answer(request);
  // Another worker can delete it, or give it another version.
  db.onversionchange = () => db.close();
  try {
    const files = () => db.transaction("FILE_DATA").objectStore("FILE_DATA");
    for (const path of await answer(files().getAllKeys())) {
      const file = await answer(files().get(path));
      const bytes = path.includes("\n") ? file : file?.contents;
      if (bytes && (await visit(bytes))) return;
    }
  } finally {
    db.close();
  }
}
export async function removeDatabase(directory) {
  if (!directory.startsWith("idb://")) return;
  const request = indexedDB.deleteDatabase(databaseName(directory));
  await new Promise((resolve, reject) => {
    request.onsuccess = resolve;
    // The browser removes it as soon as the last connection closes, before
    // it opens the database again.
    request.onblocked = resolve;
    request.onerror = () => reject(request.error);
  });
}
