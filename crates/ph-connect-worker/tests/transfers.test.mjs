import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { localAttachmentService } from "../js/attachments.mjs";
import { binary } from "../js/binary.mjs";
import { ReactorHost } from "../js/host.mjs";
import { Network } from "../js/network.mjs";
import { attachmentLimits } from "../js/transfer.mjs";

const MiB = 1024 * 1024;
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");

// The bytes and the checks of a worker, without its Reactor.
function owner(options) {
  const files = new Map();
  const host = {
    options: { localAttachments: true, ...options },
    fileLimits: attachmentLimits(options),
    info: {},
    authorize: ReactorHost.prototype.authorize,
    publish() {},
    journal: {
      async binary({ method, hash, header, content }) {
        if (method === "store") files.set(hash, { header, content });
        return files.get(hash);
      },
    },
    instance: {
      forget() {},
      async attachment(session, method, options, bytes) {
        const args = JSON.parse(options);
        if (method === "grant" && host.refuse?.(args))
          throw Error("AttachmentNotFound");
        if (method === "read")
          return JSON.stringify({ hash: args.ref.slice(-64) });
        if (method === "reserve")
          return JSON.stringify({ ...args, reservationId: "one" });
        if (method !== "receive") return "null";
        assert.equal(digest(bytes), args.hash);
        return JSON.stringify(args.header);
      },
    },
  };
  host.serial = ReactorHost.prototype.serial;
  host.tasks = Promise.resolve();
  host.calls = [];
  host.call = async (id, method, args) => {
    host.calls.push([method, args]);
    if (method === "sync.port.open") return [{ kind: "hello" }];
    return method === "sync.details" ? {} : [];
  };
  host.network = new Network(host);
  return { host, files };
}
async function serve(t, answer) {
  const server = createServer((req, res) => {
    if (req.url.includes("/download-target")) {
      const target = { kind: "presigned-get", method: "GET", headers: {} };
      target.url = "http://" + req.headers.host + "/content";
      target.expiresAtUtc = "2100-01-01T00:00:00.000Z";
      return res.end(JSON.stringify(target));
    }
    answer(req, res).catch(() => res.destroy());
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  const url = `http://127.0.0.1:${server.address().port}/graphql/r`;
  return { name: "hub", id: "hub", url, collectionId: "drive.main.id" };
}
async function until(ready) {
  const end = performance.now() + 20000;
  while (!ready()) {
    assert(performance.now() < end, "the expected state did not occur");
    await delay(10);
  }
}
const metadata = (bytes) => ({
  "attachment-metadata": JSON.stringify({
    fileName: "film.bin",
    mimeType: "application/octet-stream",
    extension: null,
    sizeBytes: bytes.length,
    createdAtUtc: "2026-01-01T00:00:00.000Z",
    lastAccessedAtUtc: "2026-01-01T00:00:00.000Z",
  }),
});

test("a download that moves takes any time, and one that stalls ends", async (t) => {
  const stallMs = 1500;
  const film = Buffer.alloc(12 * 1024, 7);
  const { host, files } = owner({ attachmentStallMs: stallMs });
  let stuck = false;
  const entry = await serve(t, async (req, res) => {
    res.writeHead(200, metadata(film));
    if (req.method === "HEAD") return res.end();
    for (let at = 0; at < film.length; at += 1024) {
      await delay(200);
      res.write(film.subarray(at, at + 1024));
      if (stuck) return;
    }
    res.end();
  });
  host.network.entries.set(entry.name, entry);
  const pull = () =>
    host.network.files.bind(entry)("pull", "doc", digest(film));
  const started = performance.now();
  assert.equal(await pull(), "ok");
  assert(performance.now() - started > stallMs);
  assert.deepEqual(Buffer.from(files.get(digest(film)).content), film);

  stuck = true;
  files.clear();
  await assert.rejects(pull(), /AttachmentTransferStalled/);
  assert.equal(files.size, 0);
});

test("an upload that moves takes any time, and one that stalls ends", async (t) => {
  const stallMs = 1500;
  const film = Buffer.alloc(24 * MiB, 7);
  const hash = digest(film);
  const { host, files } = owner({ attachmentStallMs: stallMs });
  files.set(hash, {
    header: { mimeType: "application/octet-stream", fileName: "film.bin" },
    content: film,
  });
  let stuck = false;
  const entry = await serve(t, async (req, res) => {
    const ref = "attachment://v1:" + hash;
    if (req.method === "POST") {
      res.writeHead(201, { "content-type": "application/json" });
      return res.end(JSON.stringify({ reservationId: "one", ref }));
    }
    if (stuck) return;
    const received = createHash("sha256");
    let waited = 0;
    for await (const block of req) {
      received.update(block);
      waited += block.length;
      if (waited < MiB) continue;
      waited = 0;
      await delay(100);
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ hash: received.digest("hex"), ref }));
  });
  host.network.entries.set(entry.name, entry);
  const push = () => host.network.files.bind(entry)("push", "doc", hash);
  const started = performance.now();
  assert.equal(await push(), "ok");
  assert(performance.now() - started > stallMs);
  stuck = true;
  await assert.rejects(push(), /AttachmentTransferStalled/);
});

test("only a page over plain HTTP moves files over plain HTTP", async (t) => {
  const film = Buffer.alloc(16, 7);
  const asked = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    asked.push(new URL(url).host);
    if (String(url).includes("/download-target"))
      return Response.json({
        kind: "presigned-get",
        method: "GET",
        headers: {},
        url: "http://192.0.2.1:4001/content",
        expiresAtUtc: "2100-01-01T00:00:00.000Z",
      });
    const body = init?.method === "HEAD" ? null : film;
    return new Response(body, { headers: metadata(film) });
  });
  t.after(() => delete globalThis.location);
  const pull = (page, url = "http://192.0.2.1:4001/graphql/r") => {
    globalThis.location = new URL(page);
    const { host } = owner();
    const entry = { name: "hub", id: "hub", url, collectionId: "drive.main.d" };
    host.network.entries.set(entry.name, entry);
    return host.network.files.bind(entry)("pull", "doc", digest(film));
  };
  assert.equal(await pull("http://192.0.2.9/"), "ok");
  assert(asked.length > 0 && asked.every((host) => host === "192.0.2.1:4001"));
  asked.length = 0;
  await assert.rejects(pull("https://connect.example/"), /RemoteDenied/);
  assert.deepEqual(asked, []);
});

test("operations do not wait for a transfer that takes long", async () => {
  const { host } = owner({ attachmentStallMs: 50 });
  const entry = { name: "hub", id: "hub", url: "https://hub.example/graphql" };
  host.network.entries.set(entry.name, entry);
  let transfers = 0;
  const film = Promise.withResolvers();
  host.instance.transfer = async () => {
    transfers++;
    await film.promise;
    return "{}";
  };
  const { files } = host.network;
  await files.exchange(entry, true);
  await files.exchange(entry, true);
  assert.equal(transfers, 1);
  let settled = false;
  const stopping = host.network.stop().then(() => (settled = true));
  await delay(20);
  assert(!settled);
  film.resolve();
  await stopping;
  // An exchange that ends now starts no transfer.
  await files.exchange(entry, true);
  assert.equal(transfers, 1);
  host.options.autoSync = false;
  host.network.schedule();
  await files.exchange(entry, true);
  assert.equal(transfers, 2);
  host.network.ports.suspend();
});

test("a page that opens a file does not hold up the worker", async (t) => {
  const { host } = owner();
  const film = Buffer.from("film");
  const asked = Promise.withResolvers();
  const entry = await serve(t, async (req, res) => {
    res.writeHead(200, metadata(film));
    if (req.method === "HEAD") return res.end();
    res.write(film.subarray(0, 1));
    asked.resolve();
  });
  host.network.entries.set(entry.name, entry);
  Object.assign(host, {
    clients: new Set(),
    inflight: new Set(),
    accepted: new Set(),
    leaving: new Set(),
    track: ReactorHost.prototype.track,
    call: async (session, method) => method,
  });
  const { port1, port2 } = new MessageChannel();
  t.after(() => port1.close());
  const answers = new Map();
  port1.onmessage = ({ data }) => answers.set(data.id, data);
  ReactorHost.prototype.connect.call(host, port2);
  for (const connection of host.clients) connection.ready = true;
  const options = { ref: "attachment://v1:" + digest(film), documentId: "doc" };
  port1.postMessage({ k: "ph-files", id: "file", method: "get", options });
  await asked.promise;
  port1.postMessage({
    k: "req",
    id: "read",
    method: "read.get",
    args: ["doc"],
  });
  await until(() => answers.get("read")?.value === "read.get");
  assert(!answers.has("file"));

  // A change of the profile ends the download, and waits for its end.
  assert.equal(host.inflight.size, 1);
  await host.network.stop();
  await Promise.allSettled([...host.inflight]);
  await until(() => answers.get("file")?.k === "err");
  assert.equal(host.inflight.size, 0);
});

test("the host sets the size limit, and a larger file gets a clear error", async (t) => {
  const film = Buffer.alloc(40 * MiB);
  const ref = "attachment://v1:" + digest(film);
  const entry = await serve(t, async (req, res) => {
    res.writeHead(200, metadata(film));
    res.end(req.method === "HEAD" ? undefined : film);
  });
  const page = (options) => {
    const { host } = owner(options);
    host.network.entries.set(entry.name, entry);
    const request = async (message) => {
      const { signal } = new AbortController();
      return binary(host, "page", message("one"), signal);
    };
    return localAttachmentService({ request });
  };
  const options = { mimeType: "text/plain", fileName: "film.bin" };
  const small = page({});
  const tooLarge = { name: "UploadTooLarge", message: /33554432/ };
  await assert.rejects(
    small.reserve({ ...options, sizeBytes: film.length }),
    tooLarge,
  );
  const upload = await small.reserve(options);
  await assert.rejects(upload.send(new Blob([film])), tooLarge);
  await assert.rejects(
    small.get(ref, { documentId: "doc" }),
    /AttachmentTooLarge: .* 33554432 bytes/,
  );

  const large = page({ maxAttachmentBytes: 64 * MiB });
  await large.reserve({ ...options, sizeBytes: film.length });
  const { header } = await large.get(ref, { documentId: "doc" });
  assert.equal(header.sizeBytes, film.length);
  for (const maxAttachmentBytes of [0, 1.5, "1", 1024 * MiB])
    assert.throws(() => attachmentLimits({ maxAttachmentBytes }));
});

test("a file that the worker has needs no bytes, after a removal that runs", async () => {
  const local = owner({});
  const { host } = local;
  const hash = save(local, Buffer.from("film"));
  const calls = [];
  const { journal, instance } = host;
  const { binary: read } = journal;
  journal.binary = (options) => {
    calls.push([options.method, options.settled]);
    return read(options);
  };
  const { attachment } = instance;
  instance.attachment = (session, method, ...rest) => {
    calls.push(method);
    return attachment(session, method, ...rest);
  };
  const reserve = (clientHash) => {
    const ref = "attachment://v1:" + clientHash;
    const options = { clientHash, documentId: "doc", ref };
    const { signal } = new AbortController();
    return binary(host, "page", { method: "reserve", options }, signal);
  };
  assert.equal((await reserve(hash)).error, "AttachmentAlreadyExists");
  assert.deepEqual(calls, ["reserve", "read", ["stat", true], "finish"]);
  calls.length = 0;
  assert.equal((await reserve(digest("other"))).error, undefined);
  assert.deepEqual(calls, ["reserve", "read", ["stat", true]]);
});

// Two workers, or more, with a real port between each pair of them.
async function link(t, left, right, watch = () => {}) {
  const { port1, port2 } = new MessageChannel();
  const name = crypto.randomUUID();
  for (const [host, port] of [
    [left.host, port1],
    [right.host, port2],
  ]) {
    const post = port.postMessage.bind(port);
    port.postMessage = (message, transfer) => {
      watch(host, message);
      post(message, transfer);
    };
    host.options.allowLocalPeer = () => true;
    await host.network.adopt({
      peerId: name,
      channelName: "local",
      remoteName: name,
      collectionIdKey: "drive.main.id",
      filter: {},
      port,
    });
    t.after(() => host.network.ports.close());
  }
  await until(() =>
    [left, right].every(
      ({ host }) => host.network.lookup(name).state.state === "connected",
    ),
  );
  return name;
}
function save({ files }, content) {
  const hash = digest(content);
  const header = { ...file, hash, sizeBytes: content.length };
  files.set(hash, { header, content });
  return hash;
}
const file = {
  fileName: "film.bin",
  mimeType: "application/octet-stream",
  status: "available",
};
const pull = ({ host }, hash, signal = new AbortController().signal) =>
  host.network.files.request("pull", { documentId: "doc" }, hash, signal);

test("a local peer sends a file in blocks, one after the other", async (t) => {
  const [left, right, third] = [owner(), owner(), owner()];
  const film = Buffer.alloc(5 * MiB + 3, 7);
  film[4 * MiB] = 1;
  const hash = save(left, film);
  const empty = save(left, Buffer.alloc(0));
  const sent = [];
  const watch = (host, { kind, bytes }) => {
    if (kind === "next" || kind === "block") sent.push(bytes?.length ?? kind);
  };
  await link(t, left, right, watch);
  await link(t, left, third);
  assert.equal(await pull(right, hash), "ok");
  assert.deepEqual(Buffer.from(right.files.get(hash).content), film);
  assert.equal(right.files.get(hash).header.fileName, "film.bin");
  const block = ["next", MiB];
  assert.deepEqual(sent, [...Array(5).fill(block).flat(), "next", 3]);
  assert.equal(await pull(right, empty), "ok");
  assert.equal(right.files.get(empty).content.length, 0);

  // The worker sends one file at a time, and the other peer asks again.
  right.files.clear();
  assert.deepEqual(await Promise.all([pull(right, hash), pull(third, hash)]), [
    "ok",
    "ok",
  ]);
  assert.equal(left.host.network.ports.files.held, null);
});

test("a file of a local peer with a wrong hash or size is refused", async (t) => {
  const [left, right] = [owner(), owner({ maxAttachmentBytes: MiB })];
  await link(t, left, right);
  const hash = save(left, Buffer.from("film"));
  left.files.get(hash).content = Buffer.from("fake");
  await assert.rejects(pull(right, hash), /AttachmentNotFound/);
  left.files.get(hash).content = Buffer.from("too long");
  await assert.rejects(pull(right, hash), /AttachmentNotFound/);
  const large = save(left, Buffer.alloc(MiB + 1));
  await assert.rejects(pull(right, large), /AttachmentTooLarge/);
  assert.equal(right.files.size, 0);
  assert.equal(await pull(right, save(left, Buffer.from("film"))), "ok");
});

test("a local peer without the read right gets no file", async (t) => {
  const [left, right] = [owner(), owner()];
  const name = await link(t, left, right);
  const { id } = left.host.network.lookup(name);
  const hash = save(left, Buffer.alloc(3 * MiB, 7));
  const asked = [];
  left.host.refuse = (options) => asked.push(options);
  await assert.rejects(pull(right, hash), /AttachmentNotFound/);
  assert.deepEqual(asked[0], { channel: id, documentId: "doc", hash });
  await assert.rejects(pull(right, digest("absent")), /AttachmentNotFound/);

  // The right can end while the file is on its way.
  let blocks = 0;
  const { files } = left.host.network.ports;
  const { sendBlock } = files;
  files.sendBlock = async (held, ...rest) => {
    if (++blocks === 2) held.checked = -Infinity;
    return sendBlock.call(files, held, ...rest);
  };
  left.host.refuse = () => blocks === 2;
  await assert.rejects(pull(right, hash), /AttachmentNotFound/);
  assert.equal(blocks, 2);
  assert.equal(right.files.size, 0);
  left.host.refuse = undefined;
  assert.equal(await pull(right, hash), "ok");
});

test("an earlier version of a local peer gets no messages about files", async (t) => {
  for (const attachmentReplication of ["off", "download"]) {
    const [left, right] = [owner({ attachmentReplication }), owner()];
    const kinds = new Set();
    await link(t, left, right, (host, message) => {
      if (host === right.host) return kinds.add(message.kind);
      // This is what the earlier version sends.
      assert.equal(message.attachments, undefined);
    });
    await assert.rejects(
      pull(right, save(left, Buffer.from("film"))),
      /AttachmentNotFound/,
    );
    assert.deepEqual([...kinds], ["hello"]);
    const flushed = ([method]) => method === "sync.port.flush";
    await until(() => right.host.calls.some(flushed));
  }
});

test("a local peer that stops in the middle of a file blocks nobody", async (t) => {
  const left = owner({ attachmentStallMs: 1000 });
  const [right, third] = [owner({ attachmentStallMs: 3000 }), owner()];
  const hash = save(left, Buffer.alloc(3 * MiB, 7));
  const sender = left.host.network.ports.files;
  const name = await link(t, left, right);
  await link(t, left, third);
  const { ports } = right.host.network;
  const port = ports.links.get(name).port;
  const post = port.postMessage;
  // The peer asks for the file, and then never for a block of it.
  port.postMessage = (message, transfer) => {
    if (message.kind !== "next") post(message, transfer);
  };
  const stopped = assert.rejects(pull(right, hash), /AttachmentNotFound/);
  await until(() => sender.held?.content);
  assert.equal(await pull(third, hash), "ok");
  assert.equal(sender.held, null);

  // A peer that is gone without a word delays a page only once.
  await stopped;
  const { entry } = ports.links.get(name);
  assert(!ports.answers(entry));
  left.host.network.ports.links.get(name).port.postMessage({ kind: "ack" });
  await until(() => ports.answers(entry));

  const waiting = assert.rejects(pull(right, hash), /AttachmentNotFound/);
  const asking = ports.files.asked;
  await until(() => asking.size === 1);
  left.host.network.ports.close();
  ports.close();
  await waiting;
  assert.equal(asking.size, 0);
  await right.host.network.stop();
});
