// Minimal browser primitives used by the code-first runtime during setup.
globalThis.structuredClone = function clone(value) {
  if (
    value === null ||
    ["string", "boolean", "number", "undefined"].includes(typeof value)
  )
    return value;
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
    return Uint8Array.from(utf8(String(text).toWellFormed()));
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
const discard = () => {};
globalThis.console = Object.freeze({
  log: discard,
  info: discard,
  warn: discard,
  error: discard,
  debug: discard,
});
// The answer of a model may depend only on its input. So its clocks stand
// still, at the time that the host sets before each call.
{
  let now = 0;
  const System = Date;
  globalThis.PowerhouseClock = (time) => {
    now = time;
  };
  globalThis.Date = new Proxy(System, {
    apply: () => new System(now).toString(),
    construct: (target, args, called) =>
      Reflect.construct(target, args.length ? args : [now], called),
  });
  System.now = () => now;
  System.prototype.constructor = globalThis.Date;
  globalThis.performance = {
    now: () => 0,
    get timeOrigin() {
      return now;
    },
  };
}
globalThis.TextDecoder ??= class {
  constructor(label = "utf-8", { fatal = false, ignoreBOM = false } = {}) {
    if (!/^utf-?8$/i.test(label))
      throw new RangeError("This engine only decodes UTF-8, and not " + label);
    Object.assign(this, { encoding: "utf-8", fatal, ignoreBOM });
  }
  decode(view = new Uint8Array()) {
    const bytes = ArrayBuffer.isView(view)
      ? new Uint8Array(view.buffer, view.byteOffset, view.byteLength)
      : new Uint8Array(view);
    const text = fromUtf8(Array.from(bytes));
    if (this.fatal && utf8(text).some((byte, at) => byte !== bytes[at]))
      throw Object.assign(
        new TypeError("The encoded data was not valid for encoding utf-8"),
        { code: "ERR_ENCODING_INVALID_ENCODED_DATA" },
      );
    return this.ignoreBOM ? text : text.replace(/^\ufeff/, "");
  }
};
