// The drives that a guest added and that need an account. A sign-in opens a
// store of its own, which does not know the drives of the guest. So this list
// is outside both stores, and the next account of the site takes it.
const DATABASE = "ph-rust-v1-waiting";
const TABLE = "drives";

const done = (request) =>
  new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });

// One transaction reads the list of this site and writes what `change` returns.
async function update(namespace, change) {
  const opening = indexedDB.open(DATABASE, 1);
  opening.onupgradeneeded = () => opening.result.createObjectStore(TABLE);
  const db = await done(opening);
  try {
    const table = db.transaction(TABLE, "readwrite").objectStore(TABLE);
    const drives = (await done(table.get(namespace))) ?? [];
    const next = change(drives);
    if (next.length) await done(table.put(next, namespace));
    else await done(table.delete(namespace));
    return drives;
  } finally {
    db.close();
  }
}

export const keep = (namespace, drive) =>
  update(namespace, (drives) => [
    ...drives.filter(({ name }) => name !== drive.name),
    drive,
  ]);
export const drop = (namespace, names) =>
  update(namespace, (drives) =>
    drives.filter(({ name }) => !names.includes(name)),
  );
export const list = (namespace) => update(namespace, (drives) => drives);
export const clear = (namespace) => update(namespace, () => []);
