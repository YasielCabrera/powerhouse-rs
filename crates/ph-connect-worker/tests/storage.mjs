// The files that a browser profile keeps in IndexedDB.
const request = `(r) =>
  new Promise((resolve, reject) => {
    r.onsuccess = () => resolve(r.result);
    r.onerror = () => reject(r.error);
  })`;
const name = (namespace) => "/pglite/ph-rust-v1-" + namespace;
const run = (page, work, namespace) =>
  page.evaluate(`(${work})(${request}, ${JSON.stringify(name(namespace))})`);

/** The size of the largest file, of the largest value and of all values. */
export const largest = (page, namespace) =>
  run(
    page,
    async (request, name) => {
      const db = await request(indexedDB.open(name));
      try {
        const files = db.transaction("FILE_DATA").objectStore("FILE_DATA");
        const largest = { file: 0, value: 0, total: 0 };
        // One value at a time, because a profile can be larger than the memory.
        for (const key of await request(files.getAllKeys())) {
          const entry = await request(files.get(key));
          const { byteLength = 0 } = entry.contents ?? entry;
          largest.value = Math.max(largest.value, byteLength);
          largest.total += byteLength;
          largest.file = Math.max(largest.file, entry.size ?? byteLength);
        }
        return largest;
      } finally {
        db.close();
      }
    },
    namespace,
  );

/** Whether a release before the files had parts can open the profile. */
export const opensInEarlierRelease = (page, namespace) =>
  run(
    page,
    async (request, name) => {
      const db = await request(indexedDB.open(name, 21)).catch((error) => {
        if (error.name !== "VersionError") throw error;
      });
      db?.close();
      return Boolean(db);
    },
    namespace,
  );

/** Store the profile as an earlier release did, with one value for each file. */
export const asEarlierRelease = (page, namespace) =>
  run(
    page,
    async (request, name) => {
      const db = await request(indexedDB.open(name));
      const files = db.transaction("FILE_DATA").objectStore("FILE_DATA");
      const [keys, values] = await Promise.all([
        request(files.getAllKeys()),
        request(files.getAll()),
      ]);
      db.close();
      const whole = new Map();
      keys.forEach((key, i) => {
        const [path, part] = key.split("\n");
        const { size, ...entry } = values[i];
        if (part === undefined)
          whole.set(
            key,
            size === undefined
              ? entry
              : { ...entry, contents: new Uint8Array(size), end: 0 },
          );
        else {
          const file = whole.get(path);
          file.contents.set(values[i], file.end);
          file.end += values[i].byteLength;
        }
      });
      await request(indexedDB.deleteDatabase(name));
      const opening = indexedDB.open(name, 21);
      opening.onupgradeneeded = () =>
        opening.result
          .createObjectStore("FILE_DATA")
          .createIndex("timestamp", "timestamp");
      const old = await request(opening);
      const writing = old.transaction("FILE_DATA", "readwrite");
      const store = writing.objectStore("FILE_DATA");
      for (const [path, { end, ...entry }] of whole) store.put(entry, path);
      await new Promise((resolve, reject) => {
        writing.oncomplete = resolve;
        writing.onabort = () => reject(writing.error);
      });
      old.close();
    },
    namespace,
  );

/** The hashes of the attached files whose bytes are here, if any are. */
export const storedFiles = (page, namespace) =>
  page.evaluate(
    `(async (request, name) => {
      const all = await indexedDB.databases();
      if (!all.some((database) => database.name === name)) return;
      const db = await request(indexedDB.open(name));
      try {
        const files = db.transaction("bytes").objectStore("bytes");
        return await request(files.getAllKeys());
      } finally {
        db.close();
      }
    })(${request}, ${JSON.stringify("ph-files-v1-" + namespace)})`,
  );
