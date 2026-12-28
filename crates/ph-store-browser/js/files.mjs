// PGlite keeps each database file in memory, and in IndexedDB as one value.
// Chromium refuses a value above about 127 MiB, and every flush writes the
// whole file again. So a large file is stored here as many small values, and a
// flush writes only the ones that changed.
import { IdbFs } from "@electric-sql/pglite";

const MIB = 1024 * 1024;
/** A smaller file stays one value. */
export const splitAbove = 2 * MIB;
export const partSize = MIB;
// An earlier release opens version 21 of the IndexedDB database. It cannot read
// parts, so the first file in parts gives the database the next version.
const withParts = 22;
const partKey = (path, index) => path + "\n" + String(index).padStart(6, "0");
const partsOf = (path, from = 0) =>
  IDBKeyRange.bound(partKey(path, from), path + "\n~");

// Writes all changed files in one IndexedDB transaction, or none of them. With
// `onFault`, a failed write is the last one, and the owner has to open the
// database again. Without it, the next write also has the changes of this one.
export class ProfileFiles extends IdbFs {
  #open = false;
  // The files that the browser has in parts, by their path. Each one has its
  // node in the memory, and the parts that changed since the last flush. After
  // a flush that failed, nobody knows its parts, so it is not `known`.
  #split = new Map();
  #hasLargeFile = false;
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
    this.#track(FS.filesystems.MEMFS.ops_table.file);
    this.#storeParts(FS);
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
    if (db.version > withParts) {
      db.close();
      throw new Error("StorageSchemaMismatch: a later release wrote the files");
    }
    this.#connections[name] = db;
  }
  async #allowParts() {
    const name = "/pglite/" + this.dataDir;
    if (this.#connections[name].version === withParts) return;
    this.#connections[name].close();
    const request = indexedDB.open(name, withParts);
    this.#connections[name] = await answer(request);
  }
  // PGlite writes, extends and truncates a file only through these functions.
  #track({ node: nodes, stream: streams }) {
    const changed = (node, from, to) => {
      if (node.usedBytes > splitAbove) this.#hasLargeFile = true;
      for (const file of this.#split.values())
        if (file.node === node)
          for (let i = Math.floor(from / partSize); i * partSize < to; i++)
            file.changed.add(i);
    };
    const { setattr } = nodes;
    nodes.setattr = (node, attr) => {
      const before = node.usedBytes;
      setattr(node, attr);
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
      const all = () => Array.from({ length: count }, (_, index) => index);
      try {
        for (const index of file?.known ? file.changed : all()) {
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
      this.#remember(path, nodeOf(path));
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
        const request = files.getAll(partsOf(path));
        request.onerror = (event) => {
          event.preventDefault();
          failed(request.error);
        };
        request.onsuccess = () => {
          try {
            const contents = new Uint8Array(size);
            let end = 0;
            for (const part of request.result) {
              contents.set(part, end);
              end += part.byteLength;
            }
            if (end !== size) throw Error(`${end} of ${size} bytes`);
            done(null, { ...rest, contents, inParts: true });
          } catch (error) {
            failed(error);
          }
        };
      });
    IDBFS.storeLocalEntry = (path, { inParts, ...entry }, done) =>
      storeLocalEntry(path, entry, (error) => {
        if (inParts && !error) this.#remember(path, nodeOf(path));
        done(error);
      });
  }
  #remember(path, node) {
    this.#split.set(path, { node, changed: new Set(), known: true });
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
    try {
      if (this.#hasLargeFile) await this.#allowParts();
      await super.syncToFs();
    } catch (cause) {
      const reason = [cause?.name, cause?.message].filter(Boolean).join(": ");
      const failure = new Error("StorageWriteFailed: " + reason, { cause });
      for (const file of this.#split.values()) file.known = false;
      if (this.onFault) {
        this.fault ??= failure;
        this.onFault(this.fault);
      }
      throw failure;
    }
  }
}

// PGlite has no autovacuum. Every commit replaces the record of a document,
// so without this the old copies stay in the file until it reaches the limit.
const cleaned = "ph_records,ph_events";
export async function reclaim(db) {
  const { rows } = await db.query(
    `SELECT greatest(pg_relation_size(oid),
       coalesce(pg_relation_size(nullif(reltoastrelid,0)),0))::float8 AS size,
       (SELECT coalesce(sum(pg_column_size(body)),0) FROM ph_records)::float8 AS live
     FROM pg_class WHERE oid='ph_records'::regclass`,
  );
  const [{ size, live }] = rows;
  await shortenLog(db);
  // VACUUM makes the space available again but keeps the file. Only a copy
  // of the live rows makes a large file small.
  if (size > 32 * MIB && size > 2 * live)
    await db.exec("VACUUM FULL ph_records");
  await vacuum(db);
}
// PostgreSQL keeps old files of its log for later writes. Here they would fill
// the memory: as much as the largest change since the last checkpoint. PGlite
// reads no settings from its files, so every session needs this. The recovery at
// a start comes before it and can keep up to 80 MiB until later writes use them.
export async function shortenLog(db) {
  await db.exec("SET wal_recycle=off");
}
export async function vacuum(db) {
  await db.exec("VACUUM " + cleaned);
  // The write-ahead log has a copy of everything that was written. PGlite keeps
  // it in memory and in the browser, and never makes a checkpoint by itself.
  await db.exec("CHECKPOINT");
}

function answer(request) {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}
const databaseName = (directory) => "/pglite/" + directory.slice(6);
// Gives the bytes of each file of a database to `visit`, but not those of a
// file in parts. Changes nothing, so another worker can have it open.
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
      if (path.includes("\n")) continue;
      const file = await answer(files().get(path));
      if (file?.contents) visit(file.contents);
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
