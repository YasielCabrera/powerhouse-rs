// Small lists that belong to a whole site and not to one of its stores.
export const done = (request) =>
  new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });

/** One transaction for `change`, which gets the table. */
export async function update(database, name, change) {
  const opening = indexedDB.open(database, 1);
  opening.onupgradeneeded = () => opening.result.createObjectStore(name);
  const db = await done(opening);
  try {
    return await change(db.transaction(name, "readwrite").objectStore(name));
  } finally {
    db.close();
  }
}
