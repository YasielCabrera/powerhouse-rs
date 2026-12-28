// The bytes of attached files, one record for each hash. PGlite keeps all of
// its database in memory, so it has only the header of a file.
const TABLE = "bytes";
// A file must not take the last space, because then no edit can be stored.
const RESERVE = 32 * 1024 * 1024;
const databaseName = (namespace) => "ph-files-v1-" + namespace;
const answer = (request) =>
  new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });

const full = (cause) =>
  new Error(
    "AttachmentStorageFull: this browser has no space for another attached file. Free disk space, or remove the documents and the files of this site with Clear Storage",
    { cause },
  );

export async function openBytes(namespace) {
  const opening = indexedDB.open(databaseName(namespace), 1);
  opening.onupgradeneeded = () => opening.result.createObjectStore(TABLE);
  const db = await answer(opening);
  const read = () => db.transaction(TABLE).objectStore(TABLE);
  // Returns when the bytes are on the disk, because their header follows.
  const write = (change) =>
    new Promise((resolve, reject) => {
      const writing = db.transaction(TABLE, "readwrite", {
        durability: "strict",
      });
      writing.oncomplete = () => resolve();
      writing.onabort = () => reject(writing.error);
      change(writing.objectStore(TABLE));
    });
  return {
    keys: () => answer(read().getAllKeys()),
    get: (hash) => answer(read().get(hash)),
    async put(hash, content) {
      // The browser would store the whole buffer of a view.
      if (content.buffer.byteLength !== content.byteLength)
        content = content.slice();
      const { quota, usage } = (await navigator.storage?.estimate?.()) ?? {};
      if (quota - usage < content.byteLength + RESERVE) throw full();
      try {
        await write((table) => table.put(content, hash));
      } catch (cause) {
        throw cause?.name === "QuotaExceededError" ? full(cause) : cause;
      }
    },
    remove: (hashes) =>
      write((table) => {
        for (const hash of hashes) table.delete(hash);
      }),
    close: () => db.close(),
  };
}

/** For a profile that stays only in memory. */
export function memoryBytes() {
  const files = new Map();
  return {
    volatile: true,
    keys: async () => [...files.keys()],
    get: async (hash) => files.get(hash),
    put: async (hash, content) => void files.set(hash, content),
    remove: async (hashes) => hashes.forEach((hash) => files.delete(hash)),
    close() {},
  };
}

export async function removeBytes(namespace) {
  if (!globalThis.indexedDB) return;
  const request = indexedDB.deleteDatabase(databaseName(namespace));
  await new Promise((resolve, reject) => {
    request.onsuccess = resolve;
    // The browser removes it as soon as the last connection closes.
    request.onblocked = resolve;
    request.onerror = () => reject(request.error);
  });
}
