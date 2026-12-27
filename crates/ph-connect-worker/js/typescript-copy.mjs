// Copies the documents of a TypeScript browser store. A site loads this file
// only when a user has such a store. The store itself is never opened for
// writing: its files go into memory, and the database runs on that copy.
import { PGlite } from "@electric-sql/pglite";
import {
  branchesOf,
  documentsOf,
  effective,
  groupsFirst,
  plan,
  tables,
} from "./typescript-history.mjs";

const text = new TextEncoder();

async function readFiles(name) {
  const request = indexedDB.open(name);
  const db = await new Promise((resolve, reject) => {
    // Nothing may create the old store here.
    request.onupgradeneeded = () => request.transaction.abort();
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
  db.onversionchange = () => db.close();
  try {
    if (!db.objectStoreNames.contains("FILE_DATA")) return new Map();
    const store = db.transaction("FILE_DATA").objectStore("FILE_DATA");
    const result = (item) =>
      new Promise((resolve, reject) => {
        item.onsuccess = () => resolve(item.result);
        item.onerror = () => reject(item.error);
      });
    const paths = await result(store.getAllKeys());
    const files = await Promise.all(
      paths.map((path) => result(store.get(path))),
    );
    return new Map(paths.map((path, i) => [path, files[i]]));
  } finally {
    db.close();
  }
}

// The archive format that every PGlite version can start from.
function archive(files) {
  const parts = [];
  for (const [path, { contents }] of files) {
    const data = contents ? new Uint8Array(contents) : undefined;
    const header = new Uint8Array(512);
    const put = (value, at) => header.set(text.encode(value), at);
    const octal = (value, length) =>
      value.toString(8).padStart(length - 1, "0") + "\0";
    if (path.length > 100) throw Error("Unexpected file in the old store");
    put(path, 0);
    put(octal(data ? 0o600 : 0o700, 8), 100);
    put(octal(0, 8), 108);
    put(octal(0, 8), 116);
    put(octal(data?.length ?? 0, 12), 124);
    put(octal(0, 12), 136);
    put(" ".repeat(8), 148);
    put(data ? "0" : "5", 156);
    put("ustar\x0000", 257);
    const sum = header.reduce((total, byte) => total + byte, 0);
    put(sum.toString(8).padStart(6, "0") + "\0 ", 148);
    parts.push(header);
    if (data)
      parts.push(data, new Uint8Array((512 - (data.length % 512)) % 512));
  }
  return new Blob([...parts, new Uint8Array(1024)]);
}

const versions = {
  16: async () =>
    (await import(new URL("./pglite-16.js", import.meta.url).href)).PGlite,
  17: async () => PGlite,
};

export async function openStore(name) {
  const files = new Map();
  // A path starts with the name of the database.
  for (const [path, file] of await readFiles(name))
    if (path.startsWith(name + "/")) files.set(path.slice(name.length), file);
  const marker = files.get("/PG_VERSION");
  if (!marker) return { query: async () => [], close: async () => {} };
  const version = new TextDecoder()
    .decode(new Uint8Array(marker.contents))
    .trim();
  if (!Object.hasOwn(versions, version))
    throw Error(
      `StoreVersionError: the old store uses PostgreSQL ${version}, and this site can read ${Object.keys(versions).join(" and ")}`,
    );
  const Database = await versions[version]();
  const db = new Database({ loadDataDir: archive(files) });
  await db.waitReady;
  return tables(db);
}

const label = ({ name, type, reason }) => ({ name, type, reason });
const named = (documents) => documents.map(({ name }) => name);

export async function inventory(store, models) {
  const all = (await documentsOf(store, models)).filter((d) => !d.deleted);
  const documents = all.filter((d) => !d.reason);
  return {
    documents: named(documents),
    drives: named(documents.filter((d) => d.drive)),
    skipped: all.filter((d) => d.reason).map(label),
    files: named(documents.filter((d) => d.files)),
  };
}

async function copyDocument(store, { id, type }, call) {
  for (const [branch, scopes] of await branchesOf(store, id)) {
    const stored = async () =>
      new Map(
        (await call("internal.history", [id, branch])).map((row) => [
          row.id,
          row.hash,
        ]),
      );
    const before = await stored();
    const jobs = plan({ id, type }, branch, scopes, before);
    if (!jobs.length) continue;
    await call("write.loadBatch", [{ jobs }]);
    const after = await stored();
    const rows = [...scopes.values()].flatMap(effective);
    if (rows.some((row) => !after.has(row.opId)))
      throw Error("The new store refused a part of its history.");
    // A document that was edited in both versions has a merged state. An
    // earlier version left some hashes empty.
    if (
      after.size === rows.length &&
      rows.some((row) => ![row.hash, ""].includes(after.get(row.opId)))
    )
      return false;
  }
  return true;
}

async function connections(store, remotes, connect) {
  const rows = await store.query(
    "sync_remotes",
    `SELECT * FROM reactor.sync_remotes ORDER BY created_at, name`,
  );
  const target = (collection, url) => JSON.stringify([collection, url]);
  const known = new Set(
    remotes.map(({ meta: { collectionId, channelConfig } }) =>
      target(
        `drive.${collectionId.branch}.${collectionId.driveId}`,
        channelConfig.parameters.url,
      ),
    ),
  );
  const refused = [];
  for (const row of rows) {
    const { url } = row.channel_parameters ?? {};
    // A connection between two tabs has no address.
    if (row.channel_type !== "gql" || !URL.canParse(url)) continue;
    const key = target(row.collection_id, new URL(url).href);
    if (known.has(key)) continue;
    known.add(key);
    try {
      await connect(
        row.name,
        row.collection_id,
        { type: "gql", parameters: { url } },
        {
          documentId: row.filter_document_ids ?? [],
          scope: row.filter_scopes ?? [],
          branch: row.filter_branch,
        },
      );
    } catch (error) {
      refused.push({ url, reason: error.message });
    }
  }
  return refused;
}

export async function copy(store, context) {
  const { models, call, remotes, connect, progress, stopped } = context;
  const all = await documentsOf(store, models);
  const documents = groupsFirst(all.filter((d) => !d.reason));
  const copied = [];
  const changed = [];
  const skipped = all.filter((d) => d.reason && !d.deleted).map(label);
  const attempt = async (document, work) => {
    try {
      const same = await work();
      if (!document.deleted) copied.push(document);
      if (!same) changed.push(document);
    } catch (error) {
      if (stopped()) throw error;
      skipped.push(label({ ...document, reason: error.message }));
    }
  };
  for (const [i, document] of documents.entries()) {
    progress(i, documents.length);
    if (!document.drive)
      await attempt(document, () => copyDocument(store, document, call));
  }
  // A new drive can list only the documents that are there.
  for (const document of documents)
    if (document.drive)
      await attempt(document, () =>
        call("internal.rebuildDrive", [document.drive]),
      );
  return {
    documents: named(copied),
    drives: named(copied.filter((d) => d.drive)),
    changed: named(changed),
    skipped,
    files: named(copied.filter((d) => d.files)),
    disconnected: await connections(store, remotes, connect),
  };
}
