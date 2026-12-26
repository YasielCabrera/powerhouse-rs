// The parts of `Buffer` that a model can use in QuickJS: it turns text into
// bytes and back, and compares and joins them.
import { guarded, missing } from "./missing.mjs";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
const BASE64 =
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const VALUES = new Map([...BASE64].map((letter, value) => [letter, value]))
  .set("-", 62)
  .set("_", 63);

function fromBase64(text) {
  const bytes = [];
  let [bits, count] = [0, 0];
  for (const letter of text) {
    if (letter === "=") break;
    const value = VALUES.get(letter);
    // Node also reads past other characters.
    if (value === undefined) continue;
    bits = (bits << 6) | value;
    count += 6;
    if (count >= 8) bytes.push((bits >> (count -= 8)) & 255);
  }
  return bytes;
}
function toBase64(bytes) {
  let text = "";
  for (let at = 0; at < bytes.length; at += 3) {
    const [a, b = 0, c = 0] = bytes.subarray(at, at + 3);
    const bits = (a << 16) | (b << 8) | c;
    for (let part = 0; part < 4; part++)
      text +=
        at + part > bytes.length ? "=" : BASE64[(bits >> (18 - 6 * part)) & 63];
  }
  return text;
}
function fromHex(text) {
  const bytes = [];
  for (let at = 0; at + 1 < text.length; at += 2) {
    const pair = text.slice(at, at + 2);
    if (!/^[0-9a-f]{2}$/i.test(pair)) break;
    bytes.push(parseInt(pair, 16));
  }
  return bytes;
}
const units = (text) =>
  Array.from({ length: text.length }, (_, at) => text.charCodeAt(at));
const letters = (bytes) => {
  let text = "";
  for (const byte of bytes) text += String.fromCharCode(byte);
  return text;
};

const utf8 = {
  read: (text) => encoder.encode(text),
  write: (bytes) => decoder.decode(bytes),
};
const latin1 = { read: units, write: letters };
const utf16 = {
  read: (text) => units(text).flatMap((unit) => [unit & 255, unit >> 8]),
  write: (bytes) => {
    let text = "";
    for (let at = 0; at + 1 < bytes.length; at += 2)
      text += String.fromCharCode(bytes[at] | (bytes[at + 1] << 8));
    return text;
  },
};
const ENCODINGS = {
  __proto__: null,
  utf8,
  "utf-8": utf8,
  latin1,
  binary: latin1,
  ascii: {
    read: units,
    write: (bytes) => letters(bytes.map((byte) => byte & 127)),
  },
  hex: {
    read: fromHex,
    write: (bytes) =>
      Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join(""),
  },
  base64: { read: fromBase64, write: toBase64 },
  base64url: {
    read: fromBase64,
    write: (bytes) =>
      toBase64(bytes)
        .replaceAll("+", "-")
        .replaceAll("/", "_")
        .replace(/=+$/, ""),
  },
  utf16le: utf16,
  "utf-16le": utf16,
  ucs2: utf16,
  "ucs-2": utf16,
};
const known = (name) => ENCODINGS[String(name).toLowerCase()];
/** Some functions of Node take another name as UTF-8. */
export const lenient = (name) => known(name) ?? utf8;
function encoding(name = "utf8") {
  const found = known(name);
  if (found) return found;
  const error = new TypeError("Unknown encoding: " + name);
  error.code = "ERR_UNKNOWN_ENCODING";
  throw error;
}
const isBytes = (value) =>
  ArrayBuffer.isView(value) || value instanceof ArrayBuffer;

export class Buffer extends Uint8Array {
  // A slice of Node shares the memory, and `map` of a subclass keeps the class.
  static from(value, second, length) {
    if (typeof value === "string") {
      const name = typeof second === "string" && second ? second : "utf8";
      return Buffer.from(encoding(name).read(value));
    }
    if (value instanceof ArrayBuffer) return new Buffer(value, second, length);
    if (value?.type === "Buffer" && Array.isArray(value.data))
      return Buffer.from(value.data);
    if (value === null || typeof value !== "object")
      throw new TypeError(
        "The first argument must be of type string or an instance of Buffer, ArrayBuffer, or Array or an Array-like Object.",
      );
    const buffer = new Buffer(value.length);
    buffer.set(value);
    return buffer;
  }
  static alloc(size, fill, name) {
    const buffer = new Buffer(size);
    return fill === undefined ? buffer : buffer.fill(fill, 0, size, name);
  }
  static allocUnsafe(size) {
    return new Buffer(size);
  }
  static isBuffer(value) {
    return value instanceof Buffer;
  }
  static isEncoding(name) {
    return known(name) !== undefined;
  }
  static byteLength(value, name) {
    if (isBytes(value)) return value.byteLength;
    const text = String(value);
    const found = lenient(name);
    // Node computes these two from the length, also for a text that is wrong.
    if (found === ENCODINGS.hex) return text.length >>> 1;
    if (found === ENCODINGS.base64 || found === ENCODINGS.base64url)
      return (text.replace(/(.)==?$|^=$/s, "$1").length * 3) >>> 2;
    return found.read(text).length;
  }
  static concat(parts, size) {
    const total = parts.reduce((sum, part) => sum + part.length, 0);
    const buffer = new Buffer(size ?? total);
    let at = 0;
    for (const part of parts) {
      if (at >= buffer.length) break;
      buffer.set(part.subarray(0, buffer.length - at), at);
      at += part.length;
    }
    return buffer;
  }
  static compare(one, other) {
    const length = Math.min(one.length, other.length);
    for (let at = 0; at < length; at++)
      if (one[at] !== other[at]) return one[at] < other[at] ? -1 : 1;
    return Math.sign(one.length - other.length);
  }
  slice(start, end) {
    return this.subarray(start, end);
  }
  fill(value, start, end, name) {
    if (typeof start === "string") [start, end, name] = [0, undefined, start];
    else if (typeof end === "string") [end, name] = [undefined, end];
    if (typeof value !== "string" && !isBytes(value))
      return super.fill(value, start, end);
    const bytes =
      typeof value === "string" ? encoding(name).read(value || "\0") : value;
    if (!bytes.length) {
      const error = new TypeError(
        `The argument 'value' is invalid. Received '${value}'`,
      );
      error.code = "ERR_INVALID_ARG_VALUE";
      throw error;
    }
    const to = Math.min(end ?? this.length, this.length);
    for (let at = start ?? 0, from = 0; at < to; at++, from++)
      this[at] = bytes[from % bytes.length];
    return this;
  }
  write(text, at, size, name) {
    if (typeof at === "string") [at, size, name] = [0, undefined, at];
    else if (typeof size === "string") [size, name] = [undefined, size];
    const found = encoding(name);
    const bytes = found.read(text);
    const start = at ?? 0;
    let length = Math.min(bytes.length, size ?? Infinity, this.length - start);
    // Node writes no part of a character.
    if (found === utf8)
      while (length < bytes.length && (bytes[length] & 0xc0) === 0x80) length--;
    if (found === utf16) length -= length % 2;
    this.set(bytes.slice(0, length), start);
    return length;
  }
  copy(target, at = 0, start = 0, end = this.length) {
    if (start < 0 || start > this.length) {
      const error = new RangeError(
        `The value of "sourceStart" is out of range. It must be >= 0 && <= ${this.length}. Received ${start}`,
      );
      error.code = "ERR_OUT_OF_RANGE";
      throw error;
    }
    const part = this.subarray(start, end).subarray(0, target.length - at);
    target.set(part, at);
    return part.length;
  }
  #find(value, from, name, step) {
    if (typeof from === "string") [from, name] = [undefined, from];
    const last = step < 0 ? this.length : 0;
    let at =
      from === undefined || Number.isNaN(+from) ? last : Math.trunc(from);
    const bytes =
      typeof value === "string"
        ? encoding(name).read(value)
        : typeof value === "number"
          ? [value & 255]
          : value;
    if (at < 0) at += this.length;
    if (at < 0) {
      if (step < 0 && bytes.length) return -1;
      at = 0;
    }
    if (!bytes.length) return Math.min(at, this.length);
    if (step < 0) at = Math.min(at, this.length - bytes.length);
    // UTF-16 has only whole characters. Node before 24.24 began a search
    // forward one character earlier.
    if (typeof value === "string" && encoding(name) === utf16) {
      at += step * (at % 2);
      step *= 2;
    }
    for (; at >= 0 && at + bytes.length <= this.length; at += step) {
      let same = 0;
      while (same < bytes.length && this[at + same] === bytes[same]) same++;
      if (same === bytes.length) return at;
    }
    return -1;
  }
  indexOf(value, from, name) {
    return this.#find(value, from, name, 1);
  }
  lastIndexOf(value, from, name) {
    return this.#find(value, from, name, -1);
  }
  includes(value, from, name) {
    return this.indexOf(value, from, name) !== -1;
  }
  equals(other) {
    return Buffer.compare(this, other) === 0;
  }
  compare(other) {
    return Buffer.compare(this, other);
  }
  toString(name, start = 0, end = this.length) {
    const part = this.subarray(Math.max(start, 0), Math.max(end, 0));
    return part.length ? encoding(name).write(new Uint8Array(part)) : "";
  }
  toJSON() {
    return { type: "Buffer", data: Array.from(this) };
  }
}

// The other functions of Node. As a part of `Uint8Array` some would do another
// thing, and the rest would be an error that belongs to the reducer.
const numbers = ["Int", "Uint", "UInt", "BigInt", "BigUint", "BigUInt"];
const others = [
  ...numbers.flatMap((kind) => ["", 8, 16, 32, 64].map((size) => kind + size)),
  "Float",
  "Double",
].flatMap((kind) => ["", "LE", "BE"].map((end) => kind + end));
for (const name of [
  ...others.flatMap((kind) => ["read" + kind, "write" + kind]),
  ...["swap16", "swap32", "swap64", "inspect", "toLocaleString"],
])
  Object.defineProperty(Buffer.prototype, name, {
    value: () => missing(`${name} of Buffer`),
  });
for (const name of ["copyBytesFrom", "allocUnsafeSlow"])
  Buffer[name] = () => missing(`Buffer.${name}`);

export default guarded({ Buffer }, "node:buffer");
