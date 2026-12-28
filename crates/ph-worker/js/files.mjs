// The files of one object in an R2 bucket. The Worker in front moves the bytes
// of the clients, and the object the ones of other servers. Neither of them
// holds more than one part of a file. The files of packages are small, and the
// object reads and writes them whole.

import * as log from "./log.mjs";

/** The smallest part that R2 takes, for a file without a known size. */
const PART = 5 * 1024 * 1024;
/** So many of them move at once. Their parts are in the 128 MB of the isolate,
 * and other files need no part. */
const PARTS = 8;
let moving = 0;

/** Too many files without a known size move already. */
export class Busy extends Error {}

/** One file on its way into the bucket. R2 shows it only when it is complete. */
class Upload {
  #bucket;
  #name;
  /** For a known size: the end that takes the blocks, and the answer of R2. */
  #writer;
  #stored;
  /** For an unknown size: what R2 does not have yet. */
  #part;
  #used = 0;
  #parts = [];
  #upload;

  constructor(bucket, name, size, sha256) {
    this.#bucket = bucket;
    this.#name = name;
    if (size === undefined) {
      this.#part = new Uint8Array(PART);
      return;
    }
    const { readable, writable } = new FixedLengthStream(size);
    this.#writer = writable.getWriter();
    this.#stored = bucket.put(name, readable, { sha256 });
    // An error also arrives at the next block, or at the end.
    this.#stored.catch(() => {});
    this.#writer.closed.catch(() => {});
  }
  async write(block) {
    if (this.#writer) return void (await this.#writer.write(block));
    while (block.length) {
      const taken = block.subarray(0, PART - this.#used);
      this.#part.set(taken, this.#used);
      this.#used += taken.length;
      block = block.subarray(taken.length);
      if (this.#used === PART) await this.#send();
    }
  }
  async #send() {
    this.#upload ??= await this.#bucket.createMultipartUpload(this.#name);
    const data = this.#part.subarray(0, this.#used);
    const number = this.#parts.length + 1;
    this.#parts.push(await this.#upload.uploadPart(number, data));
    this.#used = 0;
  }
  /** Fails if the bucket does not have the complete file. */
  async end() {
    if (this.#writer) {
      await this.#writer.close();
      await this.#stored;
    } else if (this.#upload) {
      if (this.#used) await this.#send();
      await this.#upload.complete(this.#parts);
    } else {
      const data = this.#part.subarray(0, this.#used);
      await this.#bucket.put(this.#name, data);
    }
  }
  /** Leaves nothing in the bucket. */
  async abort() {
    if (this.#writer) {
      await this.#writer.abort("the upload ended").catch(() => {});
      // A complete file stays, and its caller deletes it.
      await this.#stored.catch(() => {});
    }
    await this.#upload?.abort().catch(() => {});
  }
}

export class Files {
  #bucket;
  #prefix;
  /** Several objects can share a bucket, so each has folders of its own. */
  constructor(bucket, id, folder = "files") {
    this.#bucket = bucket;
    this.#prefix = `${folder}/${id}/`;
  }
  /** Stores a whole file under its digest, or another name. R2 checks it. */
  async put(sha256, bytes, name = sha256) {
    await this.#bucket.put(this.#prefix + name, bytes, { sha256 });
  }
  /** The bytes of a file, or `length` of them, or null. */
  async read(name, offset, length) {
    const found = await this.open(name, offset, length);
    return found && new Uint8Array(await found.arrayBuffer());
  }
  /** R2 refuses a file with another digest than `sha256`. */
  begin(name, size, sha256) {
    return new Upload(this.#bucket, this.#prefix + name, size, sha256);
  }
  /** The file, or `length` bytes of it, or null. */
  open(name, offset, length) {
    const range = offset === undefined ? undefined : { offset, length };
    return this.#bucket.get(this.#prefix + name, { range });
  }
  /** In bytes, or nothing if the file is not there. */
  async size(name) {
    return (await this.#bucket.head(this.#prefix + name))?.size;
  }
  async remove(name) {
    await this.#bucket.delete(this.#prefix + name);
  }
  /** Up to 1,000 names that begin like this. */
  async names(beginning) {
    const prefix = this.#prefix + beginning;
    // R2 can give fewer than there are, or even none.
    for (let cursor; ;) {
      const page = await this.#bucket.list({ prefix, cursor });
      const names = page.objects.map(({ key }) => key);
      if (names.length || !page.truncated)
        return names.map((name) => name.slice(this.#prefix.length));
      cursor = page.cursor;
    }
  }
  /** A page of pairs with the name and the time of each file. */
  async list(cursor) {
    const prefix = this.#prefix;
    const page = await this.#bucket.list({ prefix, cursor });
    const files = page.objects.map(({ key, uploaded }) => [
      key.slice(prefix.length),
      uploaded.getTime(),
    ]);
    return { files, cursor: page.truncated ? page.cursor : undefined };
  }
}

/** Fails if the work needs longer than this. */
async function within(milliseconds, work) {
  let timer;
  const late = new Promise((_, fail) => {
    timer = setTimeout(() => fail(Error("nothing moves")), milliseconds);
  });
  try {
    return await Promise.race([work, late]);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Stores this body as the order says. `moves` is called from time to time while
 * the bytes come. Returns the size and the digest, and whether the bucket has
 * the file. Fails if the body has no good end.
 */
export async function receive(files, body, order, moves) {
  if (order.size !== null) return store(files, body, order, moves);
  if (moving >= PARTS) throw new Busy("too many uploads without a size");
  moving++;
  try {
    return await store(files, body, order, moves);
  } finally {
    moving--;
  }
}

async function store(files, body, order, moves) {
  const { name, size: expected, hash, limit, pause, stall } = order;
  const digest = new crypto.DigestStream("SHA-256");
  const hashing = digest.getWriter();
  const upload = files.begin(name, expected ?? undefined, hash ?? undefined);
  const reader = body?.getReader();
  let [size, stored, last] = [0, true, Date.now()];
  // Something is wrong with the bucket, or the file is not the expected one.
  const give = async (work) => {
    try {
      if (stored) await work();
    } catch (error) {
      stored = false;
      log.error(`The bucket did not take a file: ${error?.message}`);
      await upload.abort();
    }
  };
  try {
    while (reader) {
      const { done, value } = await within(stall, reader.read());
      if (done) break;
      size += value.length;
      if (size > (expected ?? Infinity) && stored) {
        stored = false;
        await upload.abort();
      }
      if (size > limit) {
        stored = false;
        await upload.abort();
        reader.cancel().catch(() => {});
        break;
      }
      const block = give(() => within(stall, upload.write(value)));
      await Promise.all([hashing.write(value), block]);
      if (Date.now() - last > pause) {
        last = Date.now();
        await moves();
      }
    }
    if (stored && size !== (expected ?? size)) {
      stored = false;
      await upload.abort();
    }
    await hashing.close();
    await give(() => within(stall, upload.end()));
  } catch (error) {
    reader?.cancel().catch(() => {});
    hashing.abort().catch(() => {});
    digest.digest.catch(() => {});
    await upload.abort();
    throw error;
  }
  const bytes = new Uint8Array(await digest.digest);
  return { size, hash: bytes.toHex(), stored };
}
