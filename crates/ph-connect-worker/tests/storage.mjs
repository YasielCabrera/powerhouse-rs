// The size of the files that a browser profile keeps in IndexedDB.
export function largestValue(page, namespace) {
  return page.evaluate(async (namespace) => {
    const name = "/pglite/ph-rust-v1-" + namespace;
    const request = (r) =>
      new Promise((resolve, reject) => {
        r.onsuccess = () => resolve(r.result);
        r.onerror = () => reject(r.error);
      });
    const db = await request(indexedDB.open(name));
    try {
      const files = db.transaction("FILE_DATA").objectStore("FILE_DATA");
      let largest = 0;
      // One file at a time, because a profile can be larger than the memory.
      for (const key of await request(files.getAllKeys())) {
        const { contents } = await request(files.get(key));
        largest = Math.max(largest, contents?.byteLength ?? 0);
      }
      return largest;
    } finally {
      db.close();
    }
  }, namespace);
}
