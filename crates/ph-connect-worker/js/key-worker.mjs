import { appKey } from "./identity.mjs";

let provider;
let desktopKey;
async function wrappingKey(bytes) {
  try {
    if (!(bytes instanceof Uint8Array) || bytes.length !== 32)
      throw Error("Invalid desktop wrapping key");
    return await crypto.subtle.importKey("raw", bytes, "AES-GCM", false, [
      "wrapKey",
      "decrypt",
    ]);
  } finally {
    bytes?.fill(0);
  }
}
self.onmessage = ({ data, ports }) => {
  if (!provider && !desktopKey && data.type === "desktop-profile") {
    desktopKey = wrappingKey(data.bytes);
    return;
  }
  if (!provider && data.type === "signer" && ports[0]) {
    provider = ports[0];
    signer(data.namespace, provider).catch((error) =>
      provider.postMessage({ error: error.message }),
    );
    return;
  }
  if (data.type === "close") {
    provider?.postMessage({ type: "close" });
    provider?.close();
    self.close();
    return;
  }
  if (
    provider ||
    data.type !== "profile" ||
    !ports[0] ||
    typeof data.namespace !== "string"
  )
    return;
  const namespace = data.namespace;
  provider = ports[0];
  provider.onmessage = async ({ data, ports }) => {
    const reply = ports[0];
    if (!reply || data.type !== "load") return;
    let bytes;
    try {
      if (data.namespace !== namespace)
        throw new Error("Profile namespace mismatch");
      bytes = await appKey(namespace, await desktopKey);
      reply.postMessage({ key: bytes }, [bytes.buffer]);
    } catch (error) {
      if (bytes?.byteLength) bytes.fill(0);
      reply.postMessage({ error: String(error.message) });
    } finally {
      reply.close();
    }
  };
};

// The tab can request a signature with Connect's application key. Only
// the public coordinates and ES256 signatures travel back to the window.
async function signer(namespace, port) {
  if (!/^[A-Za-z0-9._-]{1,128}$/.test(namespace ?? ""))
    throw Error("Invalid signer namespace");
  const bytes = await appKey(namespace, await desktopKey);
  try {
    const ec = { name: "ECDSA", namedCurve: "P-256" };
    const key = await crypto.subtle.importKey("pkcs8", bytes, ec, true, [
      "sign",
    ]);
    const { x, y } = await crypto.subtle.exportKey("jwk", key);
    const signing = await crypto.subtle.importKey("pkcs8", bytes, ec, false, [
      "sign",
    ]);
    port.onmessage = async ({ data, ports: [reply] }) => {
      if (!reply) return;
      try {
        if (!(data instanceof ArrayBuffer))
          throw Error("Invalid signing request");
        const signature = await crypto.subtle.sign(
          { name: "ECDSA", hash: "SHA-256" },
          signing,
          data,
        );
        reply.postMessage({ signature }, [signature]);
      } catch (error) {
        reply.postMessage({ error: error.message });
      } finally {
        reply.close();
      }
    };
    port.postMessage({
      publicKey: {
        kty: "EC",
        crv: "P-256",
        x,
        y,
        key_ops: ["verify"],
        ext: true,
      },
    });
  } finally {
    bytes.fill(0);
  }
}
