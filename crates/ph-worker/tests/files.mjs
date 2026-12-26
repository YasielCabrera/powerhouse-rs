// Files in an R2 bucket: uploads and downloads that go past the object, large
// ones, wrong ones, and the files of a drive between a Worker and a native
// server.
//   node crates/ph-worker/tests/files.mjs
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { check, drive, finish, OPEN, renown, until } from "./harness.mjs";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const MB = 1024 * 1024;
const SIGNING = {
  PH_ATTACHMENT_URL_SIGNING_SECRET: "example-attachment-key-for-test-only",
};
const sha256 = (data) => createHash("sha256").update(data).digest("hex");

/** A file of this size that needs only one block of memory. */
class Large {
  block = randomBytes(MB);
  constructor(megabytes) {
    this.count = megabytes;
    this.size = megabytes * MB;
    const digest = createHash("sha256");
    for (let n = 0; n < megabytes; n++) digest.update(this.block);
    this.hash = digest.digest("hex");
  }
  async *blocks(count = this.count) {
    for (let n = 0; n < count; n++) yield this.block;
  }
}

/** The files of a server, for the account with this token. */
class Client {
  constructor(server, token) {
    this.server = server;
    this.headers = { authorization: token };
  }
  async reserve(size, clientHash) {
    const answer = await fetch(this.server.url + "/attachments/reservations", {
      method: "POST",
      headers: { ...this.headers, "content-type": "application/json" },
      body: JSON.stringify({
        fileName: "file.bin",
        mimeType: "application/octet-stream",
        ...(clientHash && { clientHash, sizeBytes: size }),
      }),
    });
    assert.equal(answer.status, 201, await answer.clone().text());
    return (await answer.json()).reservationId;
  }
  /** An upload of these blocks, with their length if it is known. */
  put(id, length, headers) {
    return request(`${this.server.url}/attachments/reservations/${id}`, {
      method: "PUT",
      headers: {
        ...this.headers,
        ...(length !== undefined && { "content-length": length }),
        ...headers,
      },
    });
  }
  async upload(id, blocks, length, headers) {
    const sent = this.put(id, length, headers);
    const answered = once(sent, "response", {
      signal: AbortSignal.timeout(60_000),
    });
    let over = false;
    answered.catch(() => {}).then(() => (over = true));
    for await (const block of blocks) {
      if (over) break;
      if (!sent.write(block) && !sent.destroyed)
        await Promise.race([once(sent, "drain"), answered]);
    }
    sent.end();
    const [answer] = await answered;
    let text = "";
    for await (const part of answer) text += part;
    return { status: answer.statusCode, headers: answer.headers, text };
  }
  async store(data) {
    const id = await this.reserve(data.length, sha256(data));
    const answer = await this.upload(id, [data], data.length);
    assert.equal(answer.status, 200, answer.text);
    return JSON.parse(answer.text).hash;
  }
  async query(query) {
    const answer = await fetch(this.server.url + "/graphql", {
      method: "POST",
      headers: { ...this.headers, "content-type": "application/json" },
      body: JSON.stringify({ query }),
    });
    const { data, errors } = await answer.json();
    assert.equal(errors, undefined, JSON.stringify(errors));
    return data;
  }
  /** A document in this drive that names the file. */
  async document(hash, parent) {
    const where = parent ? `, parentIdentifier: "${parent}"` : "";
    const { Files } = await this.query(
      `mutation { Files { createDocument(name: "Files"${where}) { id } } }`,
    );
    const { id } = Files.createDocument;
    await this.query(
      `mutation { Files { addFile(documentIdOrSlug: "${id}", input: { name: "file", attachment: "attachment://v1:${hash}" }) { id } } }`,
    );
    return id;
  }
  get(hash, document, headers) {
    return fetch(
      `${this.server.url}/attachments/${hash}?documentId=${document}`,
      { headers: { ...this.headers, ...headers } },
    );
  }
}
/** The size and the digest of an answer. */
async function read(answer) {
  assert.equal(answer.status, 200, await (answer.ok || answer.text()));
  const digest = createHash("sha256");
  let size = 0;
  for await (const block of answer.body) {
    digest.update(block);
    size += block.length;
  }
  return { size, hash: digest.digest("hex") };
}

/** A native server with these settings and secrets. */
async function native(settings, secrets, run) {
  const folder = mkdtempSync(join(tmpdir(), "ph-native-"));
  const file = join(folder, "settings.json");
  const { node, server, ...rest } = settings;
  writeFileSync(
    file,
    JSON.stringify({
      node: { ...node, dataDir: "data" },
      server: { ...server, port: 0 },
      ...rest,
    }),
  );
  const child = spawn(
    join(root, "target/debug/ph-switchboard"),
    ["--config", file],
    {
      cwd: folder,
      env: { ...process.env, ...secrets },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  let log = "";
  child.stderr.on("data", (data) => (log += data));
  const exit = once(child, "exit");
  try {
    const [line] = await Promise.race([
      once(createInterface({ input: child.stdout }), "line", {
        signal: AbortSignal.timeout(60_000),
      }),
      exit.then(() => {
        throw Error("the native server ended");
      }),
    ]);
    await run(JSON.parse(line));
  } catch (error) {
    throw Error(`The native server wrote: ${log.slice(-3000)}`, {
      cause: error,
    });
  } finally {
    child.kill("SIGKILL");
    await exit;
    rmSync(folder, { recursive: true, force: true, maxRetries: 10 });
  }
}

/** A script of the TypeScript packages, for this running server. */
async function script(name, running) {
  const child = spawn(
    process.execPath,
    [`interop/${name}`, JSON.stringify(running)],
    { cwd: root, stdio: ["ignore", "pipe", "pipe"] },
  );
  let log = "";
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (data) => (log += data));
  const late = setTimeout(() => child.kill("SIGKILL"), 120_000);
  const [code] = await once(child, "exit");
  clearTimeout(late);
  assert.equal(code, 0, log);
}

const large = new Large(90);
await renown(async (url, _address, token, { first, second }) => {
  const signedIn = {
    ...OPEN,
    node: { ...OPEN.node, renown: { source: "rest", url } },
  };

  await check("Large files", signedIn, async (host) => {
    const client = new Client(host.server, token);
    const { objects: _, ...before } = await host.usage();
    const id = await client.reserve(large.size, large.hash);
    // The length of the body is only in the reservation.
    const stored = await client.upload(id, large.blocks());
    assert.equal(stored.status, 200, stored.text);
    assert.equal(JSON.parse(stored.text).hash, large.hash);
    assert.equal(stored.headers["ph-file"], undefined);
    const document = await client.document(large.hash);
    const answer = await client.get(large.hash, document);
    assert.equal(answer.headers.get("ph-file"), null);
    assert.equal(answer.headers.get("content-length"), String(large.size));
    assert.match(answer.headers.get("content-disposition"), /file\.bin/);
    const { size, hash } = await read(answer);
    assert.deepEqual([size, hash], [large.size, large.hash]);
    const after = await host.usage();
    assert.equal(after.number, before.number, "the object ended");
    const grown = (after.memory - before.memory) / MB;
    assert.ok(grown <= 5, `the memory of the object grew by ${grown} MB`);
    assert.equal(host.server.bucket.names().length, 1);
    return `the memory of the object grew by ${grown.toFixed(1)} MB`;
  });

  await check("Rows of a file", signedIn, async (host) => {
    const client = new Client(host.server, token);
    const document = await client.document(await client.store(randomBytes(9)));
    const quiet = async () => {
      await until("a quiet object", async () => !(await host.usage()).timers);
      return host.usage();
    };
    const steps = [];
    let last = await quiet();
    const step = async (name, work) => {
      const result = await work();
      const now = await quiet();
      const [written, rows] = ["written", "read"].map((k) => now[k] - last[k]);
      steps.push(`${name} ${written} written and ${rows} read`);
      last = now;
      return result;
    };
    const data = randomBytes(1000);
    const id = await step("reserve", () => client.reserve(1000, sha256(data)));
    const done = await step("upload", () => client.upload(id, [data], 1000));
    assert.equal(done.status, 200, done.text);
    const hash = sha256(data);
    await client.query(
      `mutation { Files { addFile(documentIdOrSlug: "${document}", input: { name: "second", attachment: "attachment://v1:${hash}" }) { id } } }`,
    );
    last = await quiet();
    await step("download", async () => read(await client.get(hash, document)));
    return steps.join(", ");
  });

  await check("Wrong uploads", signedIn, async (host) => {
    const client = new Client(host.server, token);
    const data = randomBytes(100_000);
    const wrong = Buffer.from(data).fill(0, 0, 10);
    const { bucket } = host.server;
    const id = await client.reserve(data.length, sha256(data));
    const refused = async (blocks, length, status, error) => {
      const answer = await client.upload(id, blocks, length);
      assert.equal(answer.status, status, answer.text);
      assert.equal(JSON.parse(answer.text).error, error);
      assert.deepEqual(bucket.names(), []);
      return JSON.parse(answer.text);
    };
    const { actual } = await refused(
      [wrong],
      wrong.length,
      422,
      "hash_mismatch",
    );
    assert.equal(actual, sha256(wrong));
    await refused([data, data], undefined, 422, "size_mismatch");
    await refused([data.subarray(1)], undefined, 422, "size_mismatch");
    await refused([data.subarray(1)], data.length - 1, 422, "size_mismatch");
    // Without a digest, R2 gets the file in parts.
    const open = await client.reserve();
    const parts = new Large(11);
    const stored = await client.upload(open, parts.blocks());
    assert.equal(stored.status, 200, stored.text);
    assert.equal(JSON.parse(stored.text).hash, parts.hash);
    // The right bytes are still welcome, as on a native server.
    const last = await client.upload(id, [data], data.length);
    assert.equal(last.status, 200, last.text);
    assert.equal(bucket.names().length, 2);
    const again = await client.upload(id, [data], data.length);
    assert.equal(again.status, 404);
    assert.equal(bucket.names().length, 2);
  });

  await check("The object ends during an upload", signedIn, async (host) => {
    const client = new Client(host.server, token);
    const file = new Large(20);
    const id = await client.reserve(file.size, file.hash);
    const blocks = async function* () {
      yield* file.blocks(10);
      await until("the bytes in the bucket", () =>
        host.server.bucket.writing(),
      );
      assert.equal((await host.fetch("/test/panic")).status, 503);
      yield* file.blocks(10);
    };
    const stored = await client.upload(id, blocks(), file.size);
    assert.equal(stored.status, 200, stored.text);
    const document = await client.document(file.hash);
    const { hash } = await read(await client.get(file.hash, document));
    assert.equal(hash, file.hash);
  });

  await check("Many uploads without a size", signedIn, async (host) => {
    const client = new Client(host.server, token);
    const data = randomBytes(1000);
    const open = [];
    for (let n = 0; n < 8; n++) {
      const sent = client.put(await client.reserve());
      sent.on("error", () => {});
      sent.write(data);
      open.push(sent);
    }
    // One of them is late, or the ninth is.
    const last = client.put(await client.reserve());
    last.on("error", () => {});
    last.write(data);
    const all = [...open, last];
    const first = await Promise.race(
      all.map(async (sent) => {
        const [answer] = await once(sent, "response");
        return [sent, answer.statusCode];
      }),
    );
    assert.equal(first[1], 503);
    // A known size needs no part, and the others go on.
    await client.store(randomBytes(1000));
    for (const sent of all.filter((sent) => sent !== first[0])) {
      const answered = once(sent, "response");
      sent.end();
      const [answer] = await answered;
      assert.equal(answer.statusCode, 200);
      answer.resume();
    }
  });

  await check("A caller invents an order", signedIn, async (host) => {
    const client = new Client(host.server, token);
    const data = randomBytes(1000);
    const hash = await client.store(data);
    const [key] = host.server.bucket.names();
    const name = key.split("/").at(-1);
    const document = await client.document(hash);
    const order = (value) => ({ "ph-file": JSON.stringify(value) });
    const id = await client.reserve(data.length, sha256("other"));
    const size = data.length;
    for (const invented of [
      { kind: "done", name, size, hash: sha256("other"), stored: true },
      { kind: "failed", name },
      { kind: "store", name, size, limit: size, pause: 1, stall: 1 },
    ]) {
      const answer = await client.upload(id, [data], size, order(invented));
      assert.equal(answer.status, 422, answer.text);
      assert.equal(answer.headers["ph-file"], undefined);
    }
    const send = order({ kind: "send", name, size });
    const stranger = await client.get(hash, "nothing", send);
    assert.equal(stranger.status, 404);
    const nobody = await fetch(
      `${host.server.url}/attachments/reservations/${id}`,
      { method: "PUT", body: data, headers: order({ kind: "ask" }) },
    );
    assert.equal(nobody.status, 401);
    assert.equal(
      (await read(await client.get(hash, document, send))).hash,
      hash,
    );
    assert.deepEqual(host.server.bucket.names(), [key]);
  });

  const short = {
    ...signedIn,
    attachments: { reservationTtlSeconds: 10, maxAccountBytes: 30 * MB },
  };
  // The sweeper comes once in a minute.
  const swept = check("Uploads that end in the middle", short, async (host) => {
    const client = new Client(host.server, token);
    const half = new Large(20);
    const begin = async () => {
      const id = await client.reserve(half.size, half.hash);
      const sent = client.put(id, half.size);
      sent.on("error", () => {});
      for await (const block of half.blocks(5)) sent.write(block);
      await until("the bytes in the bucket", () =>
        host.server.bucket.writing(),
      );
      return sent;
    };
    // The client leaves, and the Worker in front tells the object.
    const sent = await begin();
    sent.destroy();
    await until("no bytes in the bucket", () => !host.server.bucket.writing());
    assert.deepEqual(host.server.bucket.names(), []);
    // Everything ends. Until the sweeper comes, the lost upload has its room.
    await begin();
    await host.server.stop();
    assert.equal(host.rows("attachments.orders").length, 1);
    await host.start();
    client.server = host.server;
    // A server may close the connection of a file that it refuses, so this one
    // sends only the headers.
    const refused = client.put(
      await client.reserve(half.size, half.hash),
      half.size,
    );
    refused.flushHeaders();
    const [answer] = await once(refused, "response");
    assert.equal(answer.statusCode, 507);
    refused.on("error", () => {}).destroy();
    const stored = async () => {
      const id = await client.reserve(half.size, half.hash);
      const sent = client.upload(id, half.blocks(), half.size);
      return (await sent.catch(() => ({}))).status === 200;
    };
    await until("the sweeper", stored, 120);
    assert.equal(host.server.bucket.names().length, 1);
    await host.server.stop();
    for (const name of ["orders", "leaving"])
      assert.deepEqual(host.rows(`attachments.${name}`), []);
  });

  const follow = (server, id) => ({
    ...signedIn,
    peers: [
      {
        id: "office",
        url: `${server.url}/graphql/r`,
        drive: id,
        intervalMs: 200,
        authenticated: true,
      },
    ],
  });
  /** The files go in both directions, and so does a new document. */
  const exchange = async (office, home, parent) => {
    const [far, near] = [office, home].map((s) => new Client(s, token));
    const first = randomBytes(20 * MB);
    const hash = await far.store(first);
    const document = await far.document(hash, parent);
    const arrives = (client, hash, document) =>
      until("the file", async () => {
        const answer = await client.get(hash, document);
        if (answer.status !== 200) return void (await answer.body?.cancel());
        assert.equal((await read(answer)).hash, hash);
        return true;
      });
    await arrives(near, hash, document);
    const second = await near.store(randomBytes(20 * MB));
    await near.query(
      `mutation { Files { addFile(documentIdOrSlug: "${document}", input: { name: "second", attachment: "attachment://v1:${second}" }) { id } } }`,
    );
    await arrives(far, second, document);
  };
  await check(
    "A native server copies from a Worker",
    signedIn,
    async (host) => {
      host.headers = { authorization: token };
      const parent = await drive(host);
      const settings = follow(host.server, parent);
      await native(settings, second.secrets, (home) =>
        exchange(host.server, home, parent),
      );
    },
  );
  await native(signedIn, first.secrets, async (office) => {
    const { createEmptyDocument } = await new Client(office, token).query(
      `mutation { createEmptyDocument(documentType: "powerhouse/reactor-drive") { id } }`,
    );
    const { id } = createEmptyDocument;
    await check(
      "A Worker copies from a native server",
      follow(office, id),
      async (host) => {
        const before = await host.usage();
        await exchange(office, host.server, id);
        const after = await host.usage();
        assert.equal(after.number, before.number, "the object ended");
        const grown = ((after.memory - before.memory) / MB).toFixed(1);
        return `the memory of the object grew by ${grown} MB for 20 MB in each direction`;
      },
      second.secrets,
    );
  });

  await check(
    "The TypeScript client and Reactor",
    signedIn,
    async (host) => {
      // The links have to lead to this server.
      host.port = Number(new URL(host.server.url).port);
      host.settings.server.publicUrl = host.server.url;
      await host.restart();
      const client = new Client(host.server, token);
      const document = await client.query(
        `mutation { Files { createDocument(name: "Attachments") { id } } }`,
      );
      const ready = {
        url: host.server.url,
        token: token.slice("Bearer ".length),
      };
      const { id } = document.Files.createDocument;
      await script("attachments.ts", { ...ready, id });
      // A TypeScript Reactor follows a drive with files, and adds one.
      host.headers = { authorization: token };
      const parent = await drive(host);
      const hash = await client.store(randomBytes(3 * MB));
      const inside = await client.document(hash, parent);
      await script("drive-files.ts", {
        ...ready,
        address: first.address,
        key: first.secrets.PH_RENOWN_PRIVATE_KEY,
        drive: parent,
        document: inside,
        hash,
      });
      assert.equal(host.server.bucket.names().length, 3);
    },
    { ...SIGNING, ...first.secrets },
  );
  await swept;
});
finish();
