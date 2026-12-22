// WKWebView loads the isolated editor from local HTML. Some platform
// versions expose getRandomValues but omit secure-context APIs. Inject only
// the calls used by the SDK and editors. Never grant access to private keys.
import { sha256, sha384, sha512 } from "@noble/hashes/sha2.js";
import { v4 } from "uuid";

async function digest(algorithm, source) {
  const api = globalThis.crypto?.subtle;
  if (api) return api.digest(algorithm, source);
  const name = typeof algorithm === "string" ? algorithm : algorithm.name;
  const hash = new Map([
    ["SHA-256", sha256],
    ["SHA-384", sha384],
    ["SHA-512", sha512],
  ]).get(name.toUpperCase());
  if (!hash) throw new DOMException("Unsupported digest", "NotSupportedError");
  const bytes = ArrayBuffer.isView(source)
    ? new Uint8Array(source.buffer, source.byteOffset, source.byteLength)
    : new Uint8Array(source);
  return hash(bytes).buffer;
}

function randomId() {
  return v4({ random: globalThis.crypto.getRandomValues(new Uint8Array(16)) });
}

export {
  digest as "globalThis.crypto.subtle.digest",
  digest as "crypto.subtle.digest",
  randomId as "crypto.randomUUID",
  randomId as "globalThis.crypto.randomUUID",
};
