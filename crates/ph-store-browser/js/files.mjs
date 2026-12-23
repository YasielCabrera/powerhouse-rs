// PGlite keeps each database file as one IndexedDB value, and Chromium
// refuses a value above about 127 MiB.
import { IdbFs } from "@electric-sql/pglite";

const MIB = 1024 * 1024;
export const fileLimit = 120 * MIB;
// Chromium 161 can crash when it refuses a value, as it does when no earlier
// request of the transaction has an answer. Such a file never reaches it. The
// value also has a few bytes around the contents.
const largestValue = () =>
  /Chrome\//.test(globalThis.navigator?.userAgent)
    ? 127 * MIB - 4096
    : Infinity;

// PGlite 0.3.15 looks for its connection under another name and leaves it open.
// Until the worker ends, nobody could then delete or replace the database.
export class BrowserFiles extends IdbFs {
  async closeFs() {
    this.pg.Module.FS.filesystems.IDBFS.dbs["/pglite/" + this.dataDir]?.close();
    await super.closeFs();
  }
}

// Writes all changed files in one IndexedDB transaction, or none of them.
export class ProfileFiles extends BrowserFiles {
  #open = false;
  constructor(name, onFault = () => {}) {
    super(name);
    this.onFault = onFault;
  }
  async initialSyncFs() {
    const store = this.pg.Module.FS.filesystems.IDBFS;
    const write = store.storeRemoteEntry;
    // Without this abort, a refused file leaves the other files of the same
    // flush on the disk, and they can belong to a later checkpoint.
    store.storeRemoteEntry = (files, path, entry, done) => {
      const written = (error) => {
        done(error);
        if (error)
          try {
            files.transaction.abort();
          } catch {}
      };
      let { contents } = entry;
      const size = contents?.byteLength ?? 0;
      if (size > largestValue())
        return written(
          Error(`the database file ${path} is too large: ${size} bytes`),
        );
      // A growing file has spare memory behind its contents, and the browser
      // would store that too.
      if (contents?.buffer.byteLength > largestValue())
        contents = contents.slice();
      write(files, path, { ...entry, contents }, written);
    };
    await super.initialSyncFs();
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
      await super.syncToFs();
    } catch (cause) {
      const reason = [cause?.name, cause?.message].filter(Boolean).join(": ");
      this.fault ??= new Error("StorageWriteFailed: " + reason, { cause });
      this.onFault(this.fault);
      throw this.fault;
    }
  }
}

// PGlite has no autovacuum. Every commit replaces the record of a document,
// so without this the old copies stay in the file until it reaches the limit.
const cleaned = "ph_records,ph_events,ph_binary";
export async function reclaim(db) {
  const { rows } = await db.query(
    `SELECT greatest(pg_relation_size(oid),
       coalesce(pg_relation_size(nullif(reltoastrelid,0)),0))::float8 AS size,
       (SELECT coalesce(sum(pg_column_size(body)),0) FROM ph_records)::float8 AS live
     FROM pg_class WHERE oid='ph_records'::regclass`,
  );
  const [{ size, live }] = rows;
  // VACUUM makes the space available again but keeps the file. Only a copy
  // of the live rows makes a large file small.
  if (size > 32 * MIB && size > 2 * live)
    await db.exec("VACUUM FULL ph_records");
  await vacuum(db);
}
export async function vacuum(db) {
  await db.exec("VACUUM " + cleaned);
  // Releases the write-ahead log, which is also kept in memory.
  await db.exec("CHECKPOINT");
}

const databaseName = (directory) => "/pglite/" + directory.slice(6);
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
