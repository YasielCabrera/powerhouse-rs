// Input coercion and checks applied before a piece runs. The rules follow
// the Activepieces engine: an unset prop takes its default, each value goes
// through its type's processor and the result must match the declaration.
import { isIP, BlockList } from "node:net";
import dns from "node:dns";
import dgram from "node:dgram";
import tls from "node:tls";

const isRecord = (v) =>
  v !== null && typeof v === "object" && !Array.isArray(v);
const parsed = (text, fallback) => {
  try {
    return JSON.parse(text);
  } catch {
    return fallback;
  }
};
const plainText = (prop, v) => {
  const text = typeof v === "object" ? JSON.stringify(v) : String(v);
  return text || prop.required ? text : undefined;
};
const multiple = (_, v) => {
  if (Array.isArray(v)) return v;
  if (typeof v === "string" && !v.trim()) return undefined;
  const list = typeof v === "string" ? parsed(v) : undefined;
  return Array.isArray(list) ? list : [v];
};
// A date without an offset is UTC. The pattern is the one the Activepieces
// engine parses with, so partial dates and plain digits read the same.
const DATE =
  /^(\d{4})[-/]?(\d{1,2})?[-/]?(\d{0,2})[Tt\s]*(\d{1,2})?:?(\d{1,2})?:?(\d{1,2})?[.:]?(\d+)?$/;
function dateTime(_, v) {
  if (!v) return undefined;
  const parts = typeof v === "string" ? DATE.exec(v) : null;
  const [year, month, day, hour, minute, second, fraction] =
    parts?.slice(1) ?? [];
  const date = parts
    ? new Date(
        Date.UTC(
          year,
          (month ?? 1) - 1,
          day || 1,
          hour ?? 0,
          minute ?? 0,
          second ?? 0,
          (fraction ?? "0").slice(0, 3),
        ),
      )
    : new Date(v);
  return Number.isNaN(date.getTime()) ? undefined : date.toISOString();
}
const processors = {
  JSON: (_, v) => (typeof v === "object" ? v : parsed(v)),
  OBJECT: (_, v) => {
    const value = typeof v === "string" ? parsed(v) : v;
    return isRecord(value) ? value : undefined;
  },
  NUMBER: (_, v) => (v === "" ? undefined : Number(v)),
  SHORT_TEXT: plainText,
  LONG_TEXT: plainText,
  SECRET_TEXT: plainText,
  DATE_TIME: dateTime,
  MULTI_SELECT_DROPDOWN: multiple,
  STATIC_MULTI_SELECT_DROPDOWN: multiple,
  CHECKBOX: (_, v) => {
    if (typeof v === "boolean") return v;
    if (typeof v === "string" && !v.trim()) return undefined;
    const value = typeof v === "string" ? parsed(v) : v;
    return typeof value === "boolean" ? value : v;
  },
};

// An object of columns becomes a list of rows.
function rows(value) {
  if (!isRecord(value)) return value;
  const columns = Object.entries(value);
  const count = Math.max(
    0,
    ...columns.map(([, v]) => (Array.isArray(v) ? v.length : 1)),
  );
  return Array.from({ length: count }, (_, i) =>
    Object.fromEntries(
      columns.map(([k, v]) => [k, Array.isArray(v) ? v[i] : v]),
    ),
  );
}
function withDefaults(props, values) {
  const out = { ...values };
  for (const [name, prop] of Object.entries(props)) {
    if (!isRecord(prop)) continue;
    if (!(name in out)) {
      if (prop.defaultValue !== undefined) out[name] = prop.defaultValue;
    } else if (prop.type === "ARRAY" && prop.properties) {
      const list = rows(out[name]);
      if (Array.isArray(list))
        out[name] = list.map((row) =>
          isRecord(row) ? withDefaults(prop.properties, row) : row,
        );
    }
  }
  return out;
}
async function coerce(prop, value) {
  if (value === undefined || value === null) return value;
  if (prop.type === "FILE") return pieceFile(prop, value);
  if (prop.type === "ARRAY") {
    if (!prop.properties) return value;
    const list = rows(value);
    return Array.isArray(list)
      ? Promise.all(
          list.map((row) =>
            isRecord(row) ? coerceProps(prop.properties, row) : row,
          ),
        )
      : value;
  }
  return processors[prop.type]?.(prop, value) ?? passthrough(prop, value);
}
// A processor that found nothing usable drops the value, so the check below
// can name it. Types without a processor hand the value on.
const passthrough = (prop, value) =>
  processors[prop.type] ? undefined : value;
async function coerceProps(props, values) {
  const out = { ...values };
  for (const [name, prop] of Object.entries(props ?? {})) {
    if (!(name in out) || !isRecord(prop)) continue;
    const value = await coerce(prop, out[name]);
    if (value === undefined) delete out[name];
    else out[name] = value;
  }
  return out;
}
const expected = {
  SHORT_TEXT: ["string", (v) => typeof v === "string"],
  LONG_TEXT: ["string", (v) => typeof v === "string"],
  RICH_TEXT: ["string", (v) => typeof v === "string"],
  NUMBER: ["number", (v) => typeof v === "number" && !Number.isNaN(v)],
  CHECKBOX: ["boolean", (v) => typeof v === "boolean"],
  DATE_TIME: [
    "Invalid datetime format. Expected ISO format (e.g. 2024-03-14T12:00:00.000Z)",
    (v) => typeof v === "string",
  ],
  ARRAY: ["array", Array.isArray],
  MULTI_SELECT_DROPDOWN: ["array", Array.isArray],
  STATIC_MULTI_SELECT_DROPDOWN: ["array", Array.isArray],
  OBJECT: ["object", isRecord],
  JSON: ["JSON", (v) => typeof v === "object" && v !== null],
  FILE: ["file url or base64 with mimeType", isRecord],
};
function problems(props, values, original, path = "") {
  const found = [];
  for (const [name, prop] of Object.entries(props ?? {})) {
    if (!isRecord(prop)) continue;
    const value = values[name];
    const source = original[name];
    const label = path
      ? `${path}.${name}`
      : `${prop.displayName ?? name} (${name})`;
    if (prop.type === "ARRAY" && prop.properties && Array.isArray(value)) {
      const given = rows(source);
      value.forEach((row, i) => {
        if (isRecord(row))
          found.push(
            ...problems(
              prop.properties,
              row,
              isRecord(given?.[i]) ? given[i] : row,
              `${path ? label : name}[${i}]`,
            ),
          );
      });
      continue;
    }
    const unreadable =
      ["JSON", "OBJECT"].includes(prop.type) &&
      value === undefined &&
      source !== undefined &&
      source !== null &&
      source !== "";
    if (!unreadable && !prop.required && (value ?? null) === null) continue;
    const rule = expected[prop.type];
    if (rule && !rule[1](value)) {
      const text = isRecord(source) ? JSON.stringify(source) : String(source);
      found.push(
        `${label}: ${rule[0].includes("Expected") ? rule[0] : `Expected ${rule[0]}`}, received: ${text.length > 60 ? text.slice(0, 57) + "..." : text}`,
      );
    }
  }
  return found;
}
async function prepareProps(owner, props, values) {
  if (!props || !isRecord(values)) return values ?? {};
  const original = withDefaults(props, values);
  const out = await coerceProps(props, original);
  const errors = problems(props, out, original);
  if (errors.length)
    throw Object.assign(
      new Error(`Invalid input for ${owner}: ${errors.join("; ")}`),
      { name: "PropsValidationError" },
    );
  return out;
}

// Files. Attachment references are read through the host. Only it knows
// which ones this run may open.
const FILE_LIMIT = 8 * 1024 * 1024;
const fileLimit = () => local.getStore()?.piece?.maxFileBytes ?? FILE_LIMIT;
function withinLimit(size) {
  if (size > fileLimit())
    throw Object.assign(
      new Error(`File of ${size} bytes exceeds the ${fileLimit()} byte limit`),
      { name: "FileTooLargeError" },
    );
}
async function collect(stream) {
  const chunks = [];
  let size = 0;
  for await (const chunk of stream) {
    const data = Buffer.from(chunk);
    withinLimit((size += data.length));
    chunks.push(data);
  }
  return Buffer.concat(chunks);
}
const EXTENSIONS = {
  "image/png": "png",
  "image/jpeg": "jpg",
  "image/gif": "gif",
  "image/webp": "webp",
  "image/svg+xml": "svg",
  "application/pdf": "pdf",
  "application/json": "json",
  "text/plain": "txt",
  "text/csv": "csv",
};
const MIME_TYPES = Object.fromEntries(
  Object.entries(EXTENSIONS).map(([mime, extension]) => [extension, mime]),
);
function describeFile(data, given, mime) {
  const known = EXTENSIONS[mime?.split(";")[0].trim().toLowerCase()];
  const filename = given || `file${known ? "." + known : ""}`;
  const dot = filename.lastIndexOf(".");
  const extension =
    dot > 0 && dot < filename.length - 1 ? filename.slice(dot + 1) : known;
  return { filename, ...(extension ? { extension } : {}), data };
}
function fetchedName(url, reply) {
  const header = reply.headers.get("content-disposition") ?? "";
  const encoded = /filename\*=(?:UTF-8'')?([^;]+)/i.exec(header)?.[1];
  const plain = /filename="?([^";]+)"?/i.exec(header)?.[1];
  const last = new URL(url).pathname.split("/").filter(Boolean).pop();
  try {
    return decodeURIComponent(
      (encoded ?? plain ?? last ?? "").trim().replace(/^"|"$/g, ""),
    );
  } catch {
    return plain?.trim();
  }
}
async function openFile(text) {
  const uri = /^data:([^;,]*)((?:;[^;,]*)*),([\s\S]*)$/.exec(text);
  if (uri) {
    const [, mime, params, payload] = uri;
    const data = /;base64/i.test(params)
      ? Buffer.from(payload, "base64")
      : Buffer.from(decodeURIComponent(payload));
    const name = /;name=([^;]+)/i.exec(params)?.[1];
    return describeFile(data, name && decodeURIComponent(name), mime);
  }
  if (/^attachment:\/\//i.test(text)) {
    const file = await call("piece.file.read", { ref: text });
    return describeFile(
      Buffer.from(file.data, "base64"),
      file.fileName,
      file.mimeType,
    );
  }
  if (!/^https?:\/\//i.test(text)) return undefined;
  const signal = AbortSignal.any([
    local.getStore().controller.signal,
    AbortSignal.timeout(30_000),
  ]);
  const reply = await fetch(text, { signal });
  if (!reply.ok)
    throw Object.assign(
      new Error(`Could not fetch file "${text}": HTTP ${reply.status}`),
      { name: "FileFetchError" },
    );
  return describeFile(
    await collect(reply.body ?? []),
    fetchedName(text, reply),
    reply.headers.get("content-type") ?? undefined,
  );
}
async function pieceFile(prop, value) {
  let file;
  if (typeof value === "string") {
    if (!value.trim()) return undefined;
    file = await openFile(value.trim());
  } else if (isRecord(value) && typeof value.filename === "string") {
    const data = Buffer.isBuffer(value.data)
      ? value.data
      : typeof value.base64 === "string"
        ? Buffer.from(value.base64, "base64")
        : undefined;
    file = data && { ...value, ...describeFile(data, value.filename) };
  }
  // Text that names no file counts as no file.
  if (!file) return typeof value === "string" ? null : value;
  withinLimit(file.data.length);
  if (prop.streaming === true)
    return {
      filename: file.filename,
      extension: file.extension,
      size: file.data.length,
      body: Readable.from([file.data]),
    };
  // Encoded on first use, so a piece reading only data keeps one copy.
  let encoded;
  return Object.defineProperty(file, "base64", {
    enumerable: true,
    get: () => (encoded ??= file.data.toString("base64")),
  });
}
// Files named inside a dynamic prop, whose fields the workflow stores. The
// other fields arrive as they were stored, as in the TypeScript runtime.
async function openFiles(schema, values) {
  if (!isRecord(values)) return values;
  const out = { ...values };
  const fields = Array.isArray(schema)
    ? schema.map((prop) => [prop?.name, prop])
    : Object.entries(schema ?? {});
  for (const [name, prop] of fields) {
    const value = out[name];
    if (value === undefined || value === null) continue;
    if (prop?.type === "FILE")
      out[name] = (await pieceFile(prop, value)) ?? value;
    else if (prop?.type === "ARRAY" && prop.properties && Array.isArray(value))
      out[name] = await Promise.all(
        value.map((row) => openFiles(prop.properties, row)),
      );
  }
  return out;
}
async function openDynamicFiles(values, schemas) {
  const out = { ...values };
  for (const [name, schema] of Object.entries(schemas ?? {}))
    if (name in out) out[name] = await openFiles(schema, out[name]);
  return out;
}
const pieceFiles = {
  async write({ fileName, data }) {
    const bytes =
      data instanceof Readable ? await collect(data) : Buffer.from(data);
    withinLimit(bytes.length);
    const extension = fileName?.split(".").pop()?.toLowerCase();
    return call("piece.file.write", {
      fileName: fileName || "file",
      mimeType: MIME_TYPES[extension] ?? "application/octet-stream",
      data: bytes.toString("base64"),
    });
  },
  async upload(file) {
    const ref = await pieceFiles.write(file);
    return { id: ref, url: ref };
  },
};

// Workflow input can name any URL. Refuse addresses inside the deployment
// unless the operator lists them. A name is checked after it resolves, on the
// connection that uses it, so a second lookup can't answer differently.
const internal = new BlockList();
for (const [address, bits] of [
  ["0.0.0.0", 8],
  ["10.0.0.0", 8],
  ["100.64.0.0", 10],
  ["127.0.0.0", 8],
  ["169.254.0.0", 16],
  ["172.16.0.0", 12],
  ["192.0.0.0", 24],
  ["192.0.2.0", 24],
  ["192.88.99.0", 24],
  ["192.168.0.0", 16],
  ["198.18.0.0", 15],
  ["198.51.100.0", 24],
  ["203.0.113.0", 24],
  ["224.0.0.0", 3],
])
  internal.addSubnet(address, bits, "ipv4");
// Global unicast IPv6 is 2000::/3. Everything outside it is refused below,
// along with ranges that embed or tunnel an IPv4 address.
const unicast = new BlockList();
unicast.addSubnet("2000::", 3, "ipv6");
for (const [address, bits] of [
  ["2001::", 23],
  ["2001:db8::", 32],
  ["2002::", 16],
  ["3fff::", 20],
])
  internal.addSubnet(address, bits, "ipv6");
function guardNetwork(allowed) {
  const extra = new BlockList();
  for (const entry of allowed) {
    const [address, bits] = entry.split("/");
    const family = isIP(address);
    if (!family) throw new Error(`Invalid address ${entry} in allowAddresses`);
    extra.addSubnet(
      address,
      Number(bits ?? (family === 6 ? 128 : 32)),
      "ipv" + family,
    );
  }
  const permitted = (address) => {
    const mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/i.exec(address)?.[1];
    const ip = mapped ?? address.split("%")[0];
    const family = isIP(ip);
    if (!family) return false;
    if (extra.check(ip, "ipv" + family)) return true;
    return (
      !internal.check(ip, "ipv" + family) &&
      (family === 4 || unicast.check(ip, "ipv6"))
    );
  };
  const denied = (host, why) =>
    Object.assign(new Error(`Egress denied: ${why}`), {
      name: "EgressDeniedError",
      code: "EGRESS_DENIED",
      host,
    });
  const lookup = dns.lookup;
  const connect = Socket.prototype.connect;
  const seal = (target, name, value) =>
    Object.defineProperty(target, name, {
      value,
      writable: false,
      configurable: false,
    });
  seal(Socket.prototype, "connect", function (...args) {
    const list = Array.isArray(args[0]) ? args[0] : args;
    const callback = list.findLast((v) => typeof v === "function");
    const options = isRecord(list[0])
      ? { ...list[0] }
      : typeof list[0] === "string" && Number.isNaN(Number(list[0]))
        ? { path: list[0] }
        : {
            port: list[0],
            ...(typeof list[1] === "string" ? { host: list[1] } : {}),
          };
    const host = options.host ?? "localhost";
    const refuse = (why) => {
      process.nextTick(() => this.destroy(denied(host, why)));
      return this;
    };
    if (options.path) return refuse("local sockets are not permitted");
    if (isIP(host)) {
      if (!permitted(host)) return refuse(`address ${host} is not permitted`);
    } else {
      options.host = host;
      options.lookup = (name, settings, done) =>
        lookup(name, { ...settings, all: true }, (error, found) => {
          if (error) return done(error);
          const usable = found.filter((entry) => permitted(entry.address));
          if (!usable.length)
            return done(
              denied(
                host,
                `host "${host}" resolves to an address that is not permitted`,
              ),
            );
          if (settings.all) done(null, usable);
          else done(null, usable[0].address, usable[0].family);
        });
    }
    return connect.call(this, options, callback);
  });
  // One piece must not switch certificate checks off for the others.
  const secure = tls.connect;
  seal(tls, "connect", (...args) => {
    delete process.env.NODE_TLS_REJECT_UNAUTHORIZED;
    return secure(...args);
  });
  seal(dgram.Socket.prototype, "send", function () {
    throw denied("", "UDP is not permitted");
  });
}
