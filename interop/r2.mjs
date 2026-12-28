// A bucket on this computer for workerd, which has the R2 binding but not the
// storage behind it. It speaks the protocol of the binding: a JSON order in a
// header, or in front of the body, and the same form for the answer.
import { createHash, randomUUID } from "node:crypto";
import {
  createReadStream,
  createWriteStream,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";

/** More than the JSON of any order. */
const HEAD = 1024 * 1024;

class Refusal extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}
const missing = () => new Refusal(404, 10007, "The object does not exist.");

/** The order of a request, and the bytes after it. */
async function read(request) {
  const text = request.headers["cf-r2-request"];
  if (text) return [JSON.parse(text), Readable.from([])];
  const size = Number(request.headers["cf-r2-metadata-size"]);
  if (!(size <= HEAD)) throw new Refusal(400, 10001, "No order.");
  const body = request[Symbol.asyncIterator]();
  let start = Buffer.alloc(0);
  while (start.length < size) {
    const { done, value } = await body.next();
    if (done) throw new Refusal(400, 10001, "The order has no end.");
    start = Buffer.concat([start, value]);
  }
  async function* rest() {
    if (start.length > size) yield start.subarray(size);
    yield* { [Symbol.asyncIterator]: () => body };
  }
  return [JSON.parse(start.subarray(0, size)), rest()];
}

/** The objects of one bucket as files of a folder. */
class Objects {
  constructor(folder) {
    this.folder = folder;
    this.parts = join(folder, "parts");
    this.objects = join(folder, "objects");
    rmSync(this.parts, { recursive: true, force: true });
    mkdirSync(this.parts, { recursive: true });
    mkdirSync(this.objects, { recursive: true });
  }
  path = (name) => join(this.objects, encodeURIComponent(name));
  describe(name) {
    const file = this.path(name);
    if (!existsSync(file)) throw missing();
    const { size, mtimeMs } = statSync(file);
    const { etag, sha256 } = JSON.parse(readFileSync(file + "~", "utf8"));
    return {
      name,
      version: etag,
      etag,
      size: String(size),
      uploaded: String(Math.floor(mtimeMs)),
      checksums: { sha256 },
      httpFields: {},
      customFields: [],
    };
  }
  /** Writes the bytes to a new file, and returns its path and digests. */
  async write(body) {
    const file = join(this.parts, randomUUID());
    const [sha256, md5] = [createHash("sha256"), createHash("md5")];
    const count = new Transform({
      transform(block, _, next) {
        sha256.update(block);
        md5.update(block);
        next(null, block);
      },
    });
    try {
      await pipeline(body, count, createWriteStream(file));
    } catch (error) {
      rmSync(file, { force: true });
      throw error;
    }
    return { file, sha256: sha256.digest("hex"), etag: md5.digest("hex") };
  }
  keep(name, { file, sha256, etag }) {
    writeFileSync(this.path(name) + "~", JSON.stringify({ etag, sha256 }));
    renameSync(file, this.path(name));
    return this.describe(name);
  }
  /** Whether bytes of an unfinished upload are there. */
  writing = () => readdirSync(this.parts).length > 0;
  names = () =>
    readdirSync(this.objects)
      .filter((file) => !file.endsWith("~"))
      .map(decodeURIComponent)
      .sort();

  async put({ object, sha256 }, body) {
    const written = await this.write(body);
    if (sha256 && sha256 !== written.sha256) {
      rmSync(written.file);
      throw new Refusal(400, 10037, "The SHA-256 checksum did not match.");
    }
    return [this.keep(object, written)];
  }
  head = ({ object }) => [this.describe(object)];
  get({ object, range = {} }) {
    const found = this.describe(object);
    const size = Number(found.size);
    const start = Number(range.offset ?? 0);
    const end = Math.min(size, start + Number(range.length ?? size));
    found.range = { offset: String(start), length: String(end - start) };
    if (start === end) return [found];
    const bytes = createReadStream(this.path(object), { start, end: end - 1 });
    return [found, bytes];
  }
  list({ prefix = "", cursor = "", limit = 1000 }) {
    const names = this.names().filter(
      (name) => name.startsWith(prefix) && name > cursor,
    );
    const page = names.slice(0, limit);
    const truncated = names.length > page.length;
    return [
      {
        objects: page.map((name) => this.describe(name)),
        truncated,
        ...(truncated && { cursor: page.at(-1) }),
        delimitedPrefixes: [],
      },
    ];
  }
  delete({ object, objects = [object] }) {
    for (const name of objects)
      for (const file of [this.path(name), this.path(name) + "~"])
        rmSync(file, { force: true });
    return [{}];
  }
  createMultipartUpload() {
    const uploadId = randomUUID();
    mkdirSync(join(this.parts, uploadId));
    return [{ uploadId }];
  }
  async uploadPart({ uploadId, partNumber }, body) {
    const { file, etag } = await this.write(body);
    renameSync(file, join(this.parts, uploadId, String(partNumber)));
    return [{ etag }];
  }
  async completeMultipartUpload({ object, uploadId, parts }) {
    const folder = join(this.parts, uploadId);
    async function* all() {
      for (const { part } of parts)
        yield* createReadStream(join(folder, String(part)));
    }
    const written = await this.write(all());
    rmSync(folder, { recursive: true });
    // R2 does not know the digest of a file in parts.
    return [this.keep(object, { ...written, sha256: undefined })];
  }
  abortMultipartUpload({ uploadId }) {
    rmSync(join(this.parts, uploadId), { recursive: true, force: true });
    return [{}];
  }
}

const METHODS = [
  "put",
  "head",
  "get",
  "list",
  "delete",
  "createMultipartUpload",
  "uploadPart",
  "completeMultipartUpload",
  "abortMultipartUpload",
];

/**
 * Serves a bucket whose objects are in this folder. `service` is its line for
 * the configuration of workerd, for the binding `r2Bucket = "<name>"`. Only
 * this configuration has the word that the bucket asks for.
 */
export async function bucket(folder, name) {
  const objects = new Objects(folder);
  const word = randomUUID();
  // workerd keeps an idle connection, so a server that closes it can break the
  // next request.
  const server = createServer(
    { keepAliveTimeout: 0 },
    async (request, response) => {
      try {
        if (request.headers["x-bucket-word"] !== word)
          throw new Refusal(403, 10003, "This bucket is not for you.");
        const [order, body] = await read(request);
        if (!METHODS.includes(order.method))
          throw new Refusal(501, 10001, `Unknown method ${order.method}.`);
        const [answer, bytes] = await objects[order.method](order, body);
        const text = Buffer.from(JSON.stringify(answer));
        response.setHeader("cf-r2-metadata-size", text.length);
        response.setHeader(
          "content-length",
          text.length + Number((bytes && answer.range.length) ?? 0),
        );
        response.write(text);
        if (bytes) await pipeline(bytes, response);
        else response.end();
      } catch (error) {
        if (response.headersSent) return void response.destroy();
        const { status = 500, code: v4code = 10001, message } = error;
        const failure = JSON.stringify({ version: 1, v4code, message });
        response.writeHead(status, { "cf-r2-error": failure }).end();
      }
    },
  );
  server.requestTimeout = 0;
  await new Promise((done) => server.listen(0, "127.0.0.1", done));
  const address = `127.0.0.1:${server.address().port}`;
  return {
    objects,
    service: `(name = "${name}", external = (address = "${address}", http = (injectRequestHeaders = [(name = "x-bucket-word", value = "${word}")])))`,
    close() {
      server.closeAllConnections();
      server.close();
    },
  };
}
