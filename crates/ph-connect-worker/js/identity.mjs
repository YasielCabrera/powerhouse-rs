// The origin retains a non-extractable wrapping key and an encrypted PKCS#8
// record. Decryption is local to the owning worker. Applications can supply
// their own key provider instead of this browser profile.
function request(r) {
  return new Promise((resolve, reject) => {
    r.onsuccess = () => resolve(r.result);
    r.onerror = () => reject(r.error);
    r.onblocked = () => reject(new Error("Key storage upgrade blocked"));
  });
}
export async function appKey(namespace, desktopKey) {
  // The page signer and the Reactor can open an empty profile concurrently.
  // Serialize the read/create operation across tabs and worker contexts.
  return navigator.locks.request("ph-rust-app-key:" + namespace, () =>
    openKey(namespace, desktopKey),
  );
}
async function openKey(namespace, desktopKey) {
  const create = indexedDB.open("ph-rust-v1-keys", 1);
  create.onupgradeneeded = () => create.result.createObjectStore("profiles");
  const db = await request(create);
  db.onversionchange = () => db.close();
  try {
    const read = () =>
      request(
        db.transaction("profiles").objectStore("profiles").get(namespace),
      );
    let record = await read();
    const additionalData = new TextEncoder().encode(namespace);
    if (!record) {
      const key =
        desktopKey ??
        (await crypto.subtle.generateKey(
          { name: "AES-GCM", length: 256 },
          false,
          ["wrapKey", "decrypt"],
        ));
      const pair = await crypto.subtle.generateKey(
        { name: "ECDSA", namedCurve: "P-256" },
        true,
        ["sign", "verify"],
      );
      const iv = crypto.getRandomValues(new Uint8Array(12));
      const sealed = await crypto.subtle.wrapKey(
        "pkcs8",
        pair.privateKey,
        key,
        { name: "AES-GCM", iv, additionalData },
      );
      const tx = db.transaction("profiles", "readwrite", {
        durability: "strict",
      });
      const finished = new Promise((resolve, reject) => {
        tx.oncomplete = resolve;
        tx.onabort = () => reject(tx.error);
      });
      // A macOS WebView can stall when structured-cloning a CryptoKey.
      // Keep only ciphertext in this origin's database in a native profile.
      tx.objectStore("profiles").add(
        desktopKey ? { iv, sealed, native: true } : { iv, key, sealed },
        namespace,
      );
      await finished;
      record = await read();
    }
    if (!!record.native !== !!desktopKey)
      throw Error("Unexpected profile key source");
    const bytes = await crypto.subtle.decrypt(
      { name: "AES-GCM", iv: record.iv, additionalData },
      desktopKey ?? record.key,
      record.sealed,
    );
    return new Uint8Array(bytes);
  } finally {
    db.close();
  }
}
