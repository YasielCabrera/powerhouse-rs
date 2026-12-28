// A TypeScript peer that worked offline sends all of its edits in one request.
// The object cannot hold it, so it stores the request and reads it in parts.
//   node crates/ph-worker/js/build.mjs
//   node crates/ph-worker/tests/push.mjs [edits] [bytes of each edit]
// `50000 960` makes the largest request, and needs some minutes.
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { startConnect } from "../../../interop/server.ts";
import { Sprint } from "../../../interop/sprint.ts";
import { check, finish, OPEN, until } from "./harness.mjs";

const EDITS = Number(process.argv[2] ?? 1200);
const BYTES = Number(process.argv[3] ?? 2500);
/** How long the largest push may take. */
const SECONDS = 60 + EDITS / 50;
const MB = 2 ** 20;
const mb = (bytes) => (bytes / MB).toFixed(1) + " MB";
const JSON_BODY = { "content-type": "application/json" };

/** Sends each request to the server of the host. `push` can answer a push
 * itself, or change how it leaves. `seen` gets each request with an answer. */
async function between(host, push, run, seen = () => {}) {
  const forward = async (path, method, body) => {
    const init = { method, headers: JSON_BODY };
    if (method === "POST") init.body = body;
    const answer = await fetch(host.server.url + path, init);
    return [answer.status, await answer.text()];
  };
  const server = createServer(
    { keepAliveTimeout: 0 },
    async (asked, answer) => {
      try {
        const body = Buffer.concat(await asked.toArray());
        const send = (body) => forward(asked.url, asked.method, body);
        const own = body.includes("pushSyncEnvelopes");
        const [status, text] = await (own ? push(body, send) : send(body));
        if (status === 200) seen(body);
        answer.writeHead(status, JSON_BODY).end(text);
      } catch {
        // The server ended, and a peer notices that its connection breaks.
        answer.destroy();
      }
    },
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    return await run(`http://127.0.0.1:${server.address().port}/graphql/r`);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}

/** A drive that the TypeScript peer knows. */
async function shared(host) {
  const created = await host.query(
    `mutation { createEmptyDocument(documentType: "lab/drive") { id } }`,
  );
  return created.createEmptyDocument.id;
}
/** Edits a new document offline. The peer sends everything after `start`. */
async function edit(peer, parent) {
  const has = () => peer.read.get(parent).then(Boolean, () => false);
  await until("the drive", has);
  // Else the peer keeps edits above this number until its next edit.
  const { config } = peer.module.syncModule.syncManager;
  assert.equal(config.maxHeldOperationsPerRemote, 10_000);
  config.maxHeldOperationsPerRemote = Math.max(EDITS, 10_000);
  const { documentId } = await peer.write.createEmpty("lab/sprint", {
    parentIdentifier: parent,
  });
  // The signature and the rest of an operation have about 900 bytes.
  const rest = "x".repeat(Math.max(0, BYTES - 900));
  for (let n = 0; n < EDITS; n += 100) {
    const count = Math.min(100, EDITS - n);
    const names = Array.from({ length: count }, (_, i) => `${n + i} ${rest}`);
    const edits = names.map((name) => Sprint.actions.renameSprint({ name }));
    await (
      await peer.write.execute(documentId, "main", edits)
    ).readable;
  }
  return documentId;
}
const BUSY = [503, "{}"];
/** Whether a push had to wait for the start. It waits instead of failing at
 * once, because a peer waits longer after each failure, up to minutes. */
function gate() {
  let open = false;
  const opened = Promise.withResolvers();
  const ready = async () => {
    if (open) return false;
    await opened.promise;
    return true;
  };
  const start = () => {
    open = true;
    opened.resolve();
  };
  return [ready, start];
}
const highest = async (host, seen) => {
  const { memory } = await host.usage();
  seen.memory = Math.max(seen.memory ?? 0, memory);
};
/** Each edit is there once, and in its order. */
async function complete(host, id) {
  const query = `query ($id: String!) { document(identifier: $id) { document { revisionsList { scope revision } } } }`;
  const revision = async () => {
    const { document } = await host.query(query, { id });
    const { revisionsList } = document.document;
    return revisionsList.find(({ scope }) => scope === "global")?.revision;
  };
  const all = async () => (await revision().catch(() => 0)) >= EDITS;
  await until("all edits", all, SECONDS);
  const names = await host.names(id);
  assert.deepEqual(
    names.map(parseFloat),
    Array.from({ length: EDITS }, (_, n) => n),
  );
}

let recorded;
await check("A large push of a TypeScript peer", OPEN, async (host) => {
  const parent = await shared(host);
  const seen = {};
  const [ready, start] = gate();
  const push = async (body, send) => {
    if (await ready()) return BUSY;
    if (seen.size) return send(body);
    seen.size = body.length;
    recorded = body;
    const began = performance.now();
    const answer = await send(body);
    seen.time = performance.now() - began;
    assert.equal(answer[0], 200, answer[1]);
    assert(answer[1].includes("true"), answer[1]);
    await highest(host, seen);
    return answer;
  };
  await between(host, push, async (url) => {
    const peer = await startConnect(url, parent);
    try {
      const id = await edit(peer, parent);
      start();
      const before = await host.usage();
      const began = performance.now();
      await complete(host, id);
      seen.all = performance.now() - began;
      await highest(host, seen);
      const after = await host.usage();
      seen.read = after.read - before.read;
      seen.written = after.written - before.written;
      assert.equal(after.number, before.number, "the object ended");
    } finally {
      await peer.close();
    }
  });
  assert(seen.memory < 64 * MB, mb(seen.memory));
  return `${mb(seen.size)}, answer after ${(seen.time / 1000).toFixed(1)} s, all edits after ${(seen.all / 1000).toFixed(1)} s, ${mb(seen.memory)} of memory, ${seen.read} rows read, ${seen.written} written`;
});

await check("The object ends during a large push", OPEN, async (host) => {
  const parent = await shared(host);
  const [ready, start] = gate();
  const ends = [];
  const push = async (body, send) => {
    if (await ready()) return BUSY;
    if (ends.length === 3) return send(body);
    ends.push(body.length);
    // In the middle of the body, of the checks, and of the edits.
    if (ends.length === 1) {
      const half = async function* () {
        yield body.subarray(0, body.length / 2);
        await host.restart();
        yield body.subarray(body.length / 2);
      };
      const request = { method: "POST", headers: JSON_BODY, duplex: "half" };
      await fetch(host.server.url + "/graphql/r", {
        ...request,
        body: ReadableStream.from(half()),
      });
      throw Error("a request survived the end of its server");
    }
    if (ends.length === 2) {
      const sent = send(body);
      sent.catch(() => {});
      const { written } = await host.usage();
      // The body is in the database, and its checks take most of the time.
      const rows = written + Math.ceil(body.length / 1e6);
      await until("the body", async () => (await host.usage()).written >= rows);
      await host.restart();
      return sent;
    }
    const answer = await send(body);
    await host.restart();
    return answer;
  };
  await between(host, push, async (url) => {
    const peer = await startConnect(url, parent);
    try {
      const id = await edit(peer, parent);
      start();
      await complete(host, id);
    } finally {
      await peer.close();
    }
  });
  assert.equal(ends.length, 3);
  await host.server.stop();
  assert.deepEqual(host.rows("sync.inbox"), []);
  assert.deepEqual(host.rows("sync.staging"), []);
});

await check("Ten large pushes at once", OPEN, async (host) => {
  const { number } = await host.usage();
  const push = async (_, caller) => {
    const answer = await host.fetch("/graphql/r", {
      method: "POST",
      headers: { ...JSON_BODY, "cf-connecting-ip": `10.0.0.${caller}` },
      body: recorded,
      signal: AbortSignal.timeout(SECONDS * 1000),
    });
    const text = await answer.text();
    if (answer.status === 503) {
      assert.match(text, /SERVER_BUSY/);
      assert(Number(answer.headers.get("retry-after")) > 0);
    } else {
      // Nobody opened this channel here.
      assert.equal(answer.status, 200, text);
      assert.match(text, /Channel not found/);
    }
    return answer.status;
  };
  const statuses = await Promise.all(Array.from({ length: 10 }, push));
  const answered = statuses.filter((status) => status === 200).length;
  assert(answered > 0);
  const { memory, number: last } = await host.usage();
  assert.equal(last, number, "the object ended");
  assert(memory < 64 * MB, mb(memory));
  return `${mb(recorded.length)} each, ${answered} answers and ${10 - answered} times 503, ${mb(memory)} of memory`;
});

await check(
  "A restart is no news for a TypeScript peer",
  OPEN,
  async (host) => {
    const parent = await shared(host);
    const asked = { touchChannel: 0, pollSyncEnvelopes: 0 };
    const seen = (body) => {
      for (const name in asked) asked[name] += body.includes(name);
    };
    const push = (body, send) => send(body);
    const run = async (url) => {
      const peer = await startConnect(url, parent);
      try {
        const has = () => peer.read.get(parent).then(Boolean, () => false);
        await until("the drive", has);
        const polls = async () => {
          const enough = asked.pollSyncEnvelopes + 3;
          await until("some polls", () => asked.pollSyncEnvelopes >= enough);
        };
        await polls();
        const before = asked.touchChannel;
        assert(before > 0);
        for (let start = 0; start < 3; start++) {
          await host.restart();
          await polls();
        }
        assert.equal(asked.touchChannel, before, "the peer negotiated again");
        const id = await host.create({ parent });
        const arrived = () => peer.read.get(id).then(Boolean, () => false);
        await until("a new document", arrived);
      } finally {
        await peer.close();
      }
    };
    await between(host, push, run, seen);
  },
);

/** The time of a request counts from the last part that arrived. */
const SLOW = { ...OPEN, server: { ...OPEN.server, requestSeconds: 2 } };
await check("A large push over a slow connection", SLOW, async (host) => {
  const parts = async function* () {
    for (let at = 0; at < recorded.length; at += MB) {
      if (at) await sleep(1200);
      yield recorded.subarray(at, at + MB);
    }
  };
  const answer = await fetch(host.server.url + "/graphql/r", {
    method: "POST",
    headers: JSON_BODY,
    duplex: "half",
    body: ReadableStream.from(parts()),
  });
  assert.match(await answer.text(), /Channel not found/);
});
finish();
