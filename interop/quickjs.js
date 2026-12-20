// Globals used by the bundled code-first runtime. The definition inspector
// takes a snapshot of a JSON value. Reject unsupported types on that boundary.
globalThis.structuredClone = function clone(value) {
  if (
    value === null ||
    ["string", "boolean", "number", "undefined"].includes(typeof value)
  ) {
    return value;
  }
  if (Array.isArray(value)) return value.map(clone);
  if (
    typeof value !== "object" ||
    ![Object.prototype, null].includes(Object.getPrototypeOf(value))
  ) {
    throw new TypeError("Expected a plain definition value");
  }
  return Object.fromEntries(
    Object.entries(value).map(([k, v]) => [k, clone(v)]),
  );
};

globalThis.TextEncoder = class {
  encode(text = "") {
    return Uint8Array.from(utf8(String(text)));
  }
};
globalThis.crypto = {
  randomUUID: uuid,
  getRandomValues(view) {
    if (view.byteLength > 65536) throw new RangeError("too many random bytes");
    new Uint8Array(view.buffer, view.byteOffset, view.byteLength).set(
      randomBytes(view.byteLength),
    );
    return view;
  },
};
