// The parts of `node:crypto` that a model can use in QuickJS. The engine has
// the function `digest`. An import of another name stops the bundler.
import { Buffer, lenient } from "./buffer.mjs";
import { guarded, missing } from "./missing.mjs";

class Hash {
  #algorithm;
  #parts = [];
  constructor(algorithm) {
    this.#algorithm = String(algorithm).toLowerCase().replace("-", "");
    if (!digest(this.#algorithm, [])) missing(`the hash ${algorithm}`);
  }
  copy() {
    if (!this.#parts) throw new Error("Digest already called");
    const other = new Hash(this.#algorithm);
    other.#parts = [...this.#parts];
    return other;
  }
  update(data, encoding) {
    if (!this.#parts) throw new Error("Digest already called");
    if (typeof data !== "string" && !ArrayBuffer.isView(data))
      throw new TypeError(
        'The "data" argument must be of type string or an instance of Buffer, TypedArray, or DataView.',
      );
    if (
      typeof data === "string" &&
      /^hex$/i.test(encoding) &&
      data.length % 2
    ) {
      const error = new TypeError(
        `The argument 'encoding' is invalid for data of length ${data.length}. Received '${encoding}'`,
      );
      error.code = "ERR_INVALID_ARG_VALUE";
      throw error;
    }
    this.#parts.push(
      typeof data === "string"
        ? Uint8Array.from(lenient(encoding).read(data))
        : new Uint8Array(data.buffer, data.byteOffset, data.byteLength).slice(),
    );
    return this;
  }
  digest(encoding) {
    if (!this.#parts) throw new Error("Digest already called");
    const bytes = Array.from(Buffer.concat(this.#parts));
    this.#parts = undefined;
    const result = Buffer.from(digest(this.#algorithm, bytes));
    return encoding && encoding !== "buffer"
      ? result.toString(encoding)
      : result;
  }
}

export const createHash = (algorithm) => new Hash(algorithm);
export const hash = (algorithm, data, encoding = "hex") =>
  createHash(algorithm).update(data).digest(encoding);
export const randomUUID = () => crypto.randomUUID();
export const randomBytes = (size) => crypto.getRandomValues(Buffer.alloc(size));
export const getRandomValues = (view) => crypto.getRandomValues(view);
export const webcrypto = crypto;
export default guarded(
  { createHash, hash, randomUUID, randomBytes, getRandomValues, webcrypto },
  "node:crypto",
);
