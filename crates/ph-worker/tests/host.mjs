// The rules of the host in workerd: one instance for each object, a new start
// after a failure, what a caller can and cannot decide, streams and settings.
//   node crates/ph-worker/tests/host.mjs
import assert from "node:assert/strict";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createServer, get, request } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { gunzipSync } from "node:zlib";
import { SCRIPT } from "../js/page.mjs";
import {
  check,
  CREATE,
  drive,
  finish,
  OPEN,
  PUBLIC,
  renown,
  until,
} from "./harness.mjs";

/** The end of a promise that must come within this time. */
const within = (ms, promise, what) =>
  Promise.race([
    promise,
    delay(ms, undefined, { ref: false }).then(() => {
      throw Error(`${what} took longer than ${ms} ms`);
    }),
  ]);
const SUBSCRIBE = {
  method: "POST",
  headers: { accept: "text/event-stream", "content-type": "application/json" },
  body: JSON.stringify({
    query: "subscription { documentChanges { type documents { id name } } }",
  }),
};
/** An open event stream, which collects its text. */
async function listen(host, init) {
  const answer = await host.fetch("/graphql/stream", {
    ...SUBSCRIBE,
    ...init,
    headers: { ...SUBSCRIBE.headers, ...init?.headers },
  });
  assert.equal(answer.status, 200, await (answer.ok || answer.text()));
  const stream = { text: "", ended: false };
  stream.end = (async () => {
    const decoder = new TextDecoder();
    try {
      for await (const block of answer.body)
        stream.text += decoder.decode(block, { stream: true });
    } catch (error) {
      stream.error = error;
    }
    stream.ended = true;
  })();
  return stream;
}

await check("Two objects in one isolate", OPEN, async (host) => {
  const objects = ["first", "second"];
  const ids = await Promise.all(
    objects.map(async (object) => {
      const id = await host.create({ object });
      for (let n = 0; n < 200; n++)
        await host.edit(id, `${object} ${n}`, { object });
      return id;
    }),
  );
  for (const [n, object] of objects.entries()) {
    const names = await host.names(ids[n], { object });
    assert.deepEqual(
      names,
      Array.from({ length: 200 }, (_, n) => `${object} ${n}`),
    );
    const other = { object: objects[1 - n] };
    await assert.rejects(host.edit(ids[n], "Not here", other));
  }
  const [a, b] = await Promise.all(objects.map((name) => host.usage(name)));
  assert.equal(a.isolate, b.isolate);
  assert.notEqual(a.number, b.number);
  assert.notEqual(a.instance, b.instance);
});

for (const [name, path] of [
  ["A panic", "/test/panic"],
  ["A trap without a panic", "/test/trap"],
])
  await check(`${name} ends the object`, OPEN, async (host) => {
    // The other object of the isolate goes on.
    const other = { object: "other" };
    const neighbor = await host.create(other);
    const before = await host.usage("other");
    const id = await host.create();
    await host.edit(id, "Before");
    const { number } = await host.usage();
    const waits = await listen(host);
    const started = performance.now();
    const answer = await within(1000, host.fetch(path), name);
    const time = Math.round(performance.now() - started);
    assert.equal(answer.status, 503);
    assert.equal(answer.headers.get("retry-after"), "1");
    const { errors } = await answer.json();
    assert.equal(errors[0].extensions.code, "SERVER_RESTARTED");
    // The reason is in the log of the operator, and not in the answer.
    assert.match(host.server.log(), /The server ended: /);
    assert.doesNotMatch(JSON.stringify(errors), /panic|unreachable|test/);
    await within(1000, waits.end, "The end of an open stream");

    assert.equal((await host.read(id)).name, "Before");
    await host.edit(id, "After");
    assert.equal((await host.read(id)).name, "After");
    assert((await host.usage()).number > number);
    await host.edit(neighbor, "Still here", other);
    assert.equal((await host.usage("other")).number, before.number);
    return `an answer after ${time} ms`;
  });

await check(
  "A caller cannot name an object or an address",
  OPEN,
  async (host) => {
    const seen = (headers) => host.json("/test/request", { headers });
    const plain = await seen({ "cf-connecting-ip": "203.0.113.7" });
    assert.equal(plain.headers["x-forwarded-for"], "203.0.113.7");
    const forged = await seen({
      "cf-connecting-ip": "203.0.113.7",
      forwarded: "for=198.51.100.1",
      "x-forwarded-for": "198.51.100.1",
      "x-forwarded-host": "evil.example",
      "x-forwarded-prefix": "/evil",
      "x-forwarded-access-token": "evil",
      "x-forwarded-proto": "https",
      "x-real-ip": "198.51.100.1",
      "x-cell": "another",
      "x-object": "another",
      "ph-switchboard-name": "another",
    });
    assert.equal(forged.object, plain.object);
    assert.equal(forged.headers["x-forwarded-for"], "203.0.113.7");
    const own = new URL(host.server.url);
    assert.equal(forged.headers["x-forwarded-host"], own.host);
    assert.equal(forged.headers["x-forwarded-proto"], "http");
    for (const name of [
      "forwarded",
      "x-forwarded-access-token",
      "x-forwarded-prefix",
      "x-real-ip",
    ])
      assert.equal(forged.headers[name], undefined, name);
    const nobody = await seen({ "x-forwarded-for": "198.51.100.1" });
    assert.equal(nobody.headers["x-forwarded-for"], undefined);

    // The settings decide about the address in the answers of the server.
    const link = await host.json(`/d/${await drive(host)}`, {
      headers: {
        "x-forwarded-host": "evil.example",
        "x-forwarded-prefix": "/x",
      },
    });
    assert.equal(link.graphqlEndpoint, `${PUBLIC}/graphql/r`);
  },
);

/** The status and the text for this path under another name of the server.
 * `fetch` does not send this header. */
async function under(host, name, path) {
  const headers = { host: name };
  const [answer] = await once(
    get(host.server.url + path, { headers }),
    "response",
    { signal: AbortSignal.timeout(20_000) },
  );
  let text = "";
  for await (const block of answer) text += block;
  return [answer.statusCode, text];
}
const guarded = {
  node: { examples: true },
  authorization: { admins: ["0x" + "1".repeat(40)] },
};
for (const settings of [OPEN, guarded])
  await check("Only the public address is served", settings, async (host) => {
    const { hostname } = new URL(PUBLIC);
    assert.equal((await under(host, hostname, "/explorer"))[0], 200);
    const [status, text] = await under(host, "evil.example", "/explorer");
    assert.equal(status, 403);
    assert.match(text, /HOST_NOT_ALLOWED/);
    // Whoever watches the server cannot know its name.
    assert.equal((await under(host, "evil.example", "/health"))[0], 200);
  });

await check(
  "The settings of a native server",
  JSON.parse(readFileSync(new URL("native.json", import.meta.url), "utf8")),
  async (host) => {
    assert.equal(await host.text("/health"), "OK");
    const log = host.server.log();
    const warnings = log.matchAll(/WARN .*?(\S+) has no effect in a Worker: /g);
    assert.deepEqual(
      [...warnings].map(([, name]) => name),
      [
        "extensionDatabase",
        "extensionDatabases",
        "mcp",
        "node.dataDir",
        "node.identityStore",
        "node.leaseMs",
        "node.workers",
        "server.drainSeconds",
        "server.host",
        "server.leaseWaitMs",
        "server.limits.headerSeconds",
        "server.port",
        "workflowAccess",
        "workflowLimits.workerMemoryMb",
      ],
    );
  },
  {
    PH_WORKFLOWS_SECRETS_MASTER_KEY: "11".repeat(32),
    PH_PRIVACY_DEPLOYMENT_SECRET: "a-secret-for-the-erasure-of-documents",
    PH_METRICS_TOKEN: "a-token-for-the-metrics-of-this-test",
    TASKS_TOKEN: "a-variable-for-a-package",
  },
);

await check(
  "The deployment names the object",
  OPEN,
  async (host) => {
    const own = await host.json("/test/request");
    const given = await host.json("/test/request", { object: "team" });
    const usual = await host.json("/test/request", { object: "switchboard" });
    assert.equal(own.object, given.object);
    assert.notEqual(own.object, usual.object);
  },
  { PH_SWITCHBOARD_NAME: "team" },
);

await check("Bodies are streams", OPEN, async (host) => {
  // A request that arrives in parts.
  const body = Buffer.from(JSON.stringify({ query: CREATE }));
  const slow = request(host.server.url + "/graphql", {
    method: "POST",
    headers: { "content-type": "application/json" },
  });
  const answered = once(slow, "response", {
    signal: AbortSignal.timeout(20_000),
  });
  for (const byte of [body.subarray(0, 5), body.subarray(5)]) {
    slow.write(byte);
    await delay(100);
  }
  slow.end();
  const [answer] = await answered;
  assert.equal(answer.statusCode, 200);
  let text = "";
  for await (const block of answer) text += block;
  assert(JSON.parse(text).data.Sprint.createDocument.id, text);
  // The object has the first part before the last one leaves.
  const open = request(host.server.url + "/test/body", { method: "POST" });
  const early = once(open, "response", { signal: AbortSignal.timeout(20_000) });
  open.write("the first part");
  const [part] = await early;
  assert.equal(String(await part.toArray()), "the first part");
  open.on("error", () => {}).destroy();

  // An event leaves while the stream is open.
  const stop = new AbortController();
  const stream = await listen(host, { signal: stop.signal });
  // The server does not tell when a subscription listens.
  const ids = [];
  await until("the event", async () => {
    ids.push(await host.create());
    return ids.some((id) => stream.text.includes(id));
  });
  assert.equal(stream.ended, false);
  stop.abort();
  await within(1000, stream.end, "The end of the stream");
  await host.edit(ids[0], "After the stream");

  // An answer that is compressed already stays as it is.
  const [asset] = await once(
    get(host.server.url + "/explorer/assets/v1/explorer.js", {
      headers: { "accept-encoding": "gzip" },
    }),
    "response",
  );
  assert.equal(asset.headers["content-encoding"], "gzip");
  const packed = [];
  for await (const block of asset) packed.push(block);
  assert(gunzipSync(Buffer.concat(packed)).length > 1000);
  const head = await host.fetch("/health", { method: "HEAD" });
  assert.equal(head.status, 200);
});

await check("A large body is refused", OPEN, async (host) => {
  const send = (bytes) => {
    const query = CREATE + " ".repeat(bytes);
    const headers = { "content-type": "application/json" };
    const body = JSON.stringify({ query });
    return host.fetch("/graphql", { method: "POST", headers, body });
  };
  assert.equal((await send(3 * 2 ** 20)).status, 200);
  assert.equal((await send(5 * 2 ** 20)).status, 413);
});

// The stack of the program is 1 MB, and a stack that is full ends the object.
await check("A deep document is refused", OPEN, async (host) => {
  const { number } = await host.usage();
  for (const [open, end] of [
    ["[", "]"],
    ["{a:", "}"],
  ])
    for (const levels of [70, 5_000, 200_000]) {
      const value = open.repeat(levels) + "1" + end.repeat(levels);
      const answer = await host.fetch("/graphql", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ query: `{ document(identifier: ${value}) }` }),
      });
      assert.match(await answer.text(), /QUERY_TOO_COMPLEX/);
    }
  assert.equal((await host.usage()).number, number, "the object ended");
});

await check("Two Workers keep a drive in sync", OPEN, async (office) => {
  const parent = await drive(office);
  const id = await office.create({ parent });
  await office.edit(id, "From the office");
  const url = office.server.url + "/graphql/r";
  const settings = {
    ...OPEN,
    peers: [{ id: "office", url, drive: parent, intervalMs: 100 }],
  };
  await check("The Worker that follows", settings, async (home) => {
    // Only the alarm brings its turn to ask.
    const has = (host, name) => async () => {
      const read = host.read(id).catch(() => undefined);
      return (await read)?.name === name;
    };
    await until("the document", has(home, "From the office"));
    await home.edit(id, "From home");
    await until("the edit from home", has(office, "From home"));
    await Promise.all([office.edit(id, "One"), home.edit(id, "Two")]);
    await until("equal documents", async () => {
      const all = await Promise.all([office.names(id), home.names(id)]);
      return all[0].length === 4 && String(all[0]) === String(all[1]);
    });
  });
});

/** Whether the object can sleep. */
const sleeps = (host) => async () => (await host.usage()).timers === 0;

const streams = {
  ...OPEN,
  server: { ...OPEN.server, limits: { maxConnections: 2 } },
};
const quietAfterStream = check(
  "A stream has a place",
  streams,
  async (host) => {
    const quiet = sleeps(host);
    const id = await host.create();
    await host.edit(id, "One");
    await until("the end of the work", quiet);
    const stop = new AbortController();
    const stream = await listen(host, { signal: stop.signal });
    // The place is taken, and the object can sleep nevertheless.
    await until("a quiet object with a stream", quiet);
    const next = await host.fetch("/graphql/stream", SUBSCRIBE);
    assert.equal(next.status, 503);
    assert.match(await next.text(), /TOO_MANY_STREAMS/);
    stop.abort();
    await stream.end;
    // Only a write shows the Worker in front that the client left.
    await until("the end of the stream", async () => {
      return (await host.usage()).sockets === 0;
    });
    const again = new AbortController();
    await listen(host, { signal: again.signal });
    again.abort();
  },
);

/** Servers that take a request and never answer. */
async function silent(run) {
  let requests = 0;
  const server = createServer(() => requests++);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    await run(`http://127.0.0.1:${server.address().port}`, () => requests);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}
const quietAfterPeers = silent(async (url, requests) => {
  const peers = ["one", "two", "three"].map((id) => ({
    id,
    url: `${url}/${id}`,
    drive: id,
    intervalMs: 100,
  }));
  const settings = { ...OPEN, analytics: true, peers };
  await check("Peers that never answer", settings, async (host) => {
    const parent = await drive(host);
    await until("a request to each peer", () => requests() >= peers.length);
    await host.create({ parent });
    // The analytics follow the edit although the peers still wait.
    const counted = async () => {
      const { analytics } = await host.query(
        "{ analytics { dimensions { values { path } } } }",
      );
      return JSON.stringify(analytics).includes("lab/sprint");
    };
    await until("the analytics", counted, 12);
    // One round ends after 30 seconds, and the next one after a pause.
    await until("the end of the work", sleeps(host), 90);
    const before = requests();
    await delay(1000);
    assert.equal(requests(), before);
  });
});
await Promise.all([quietAfterStream, quietAfterPeers]);

await renown(async (url, address, authorization) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: { policy: "ADMIN_ONLY", admins: [address] },
  };
  await check("Sign-in", settings, async (host) => {
    await assert.rejects(host.create());
    const broken = { headers: { authorization: "Bearer broken" } };
    await assert.rejects(host.create(broken), /401/);
    const admin = { headers: { authorization } };
    const id = await host.create(admin);
    await host.edit(id, "By the administrator", admin);
    assert.equal((await host.read(id, admin)).name, "By the administrator");
    // The deployment decided nothing about rights that the caller names.
    await assert.rejects(host.read(id));
  });
  // The policy is DOCUMENT_PERMISSIONS without a word in the settings.
  const first = { node: { ...settings.node } };
  await check("The first administrator", first, async (host) => {
    assert.equal(await host.text("/health"), "OK");
    await host.create({ headers: { authorization } });
    // The store now names one, so the settings need not.
    await host.server.stop();
    delete host.settings.node.renown;
    await host.start();
    assert.equal(await host.text("/health"), "OK");
  });
});

/** Presses the button of the page, and gives the key that it shows. */
async function pageKey() {
  const elements = { button: {}, textarea: { select() {} } };
  const document = { querySelector: (name) => elements[name] };
  Function("document", SCRIPT)(document);
  await elements.button.onclick();
  return elements.textarea.value;
}
await check(
  "A deployment that is not complete shows a page",
  { ...OPEN, server: { ...OPEN.server, publicUrl: null } },
  async (host) => {
    const page = () => host.fetch("/", { headers: { accept: "text/html" } });
    const answer = await page();
    assert.equal(answer.status, 503);
    const text = await answer.text();
    for (const name of [
      "PH_RENOWN_PRIVATE_KEY",
      "PH_SWITCHBOARD_PUBLIC_URL",
      host.server.url,
    ])
      assert(text.includes(name), name);
    // The policy is OPEN, so nobody has to be an administrator.
    assert(!text.includes("ADMINS"));
    const nonce = /<script nonce="([^"]+)">/.exec(text)[1];
    const policy = answer.headers.get("content-security-policy");
    assert(policy.includes(`script-src 'nonce-${nonce}'`), policy);
    // A program gets the names too, and nothing of the server answers.
    const refused = await host.fetch("/graphql", { method: "POST" });
    assert.equal(refused.status, 503);
    assert.match(await refused.text(), /PRIVATE_KEY.*SERVER_NOT_STARTED/s);

    host.secrets.PH_RENOWN_PRIVATE_KEY = await pageKey();
    host.settings.server.publicUrl = PUBLIC;
    await host.restart();
    assert.equal(await host.text("/health"), "OK");
  },
  { PH_RENOWN_PRIVATE_KEY: undefined },
);

for (const [name, settings, secrets, reason] of [
  ["An open server", { authorization: { policy: "OPEN" } }, {}, /OPEN/],
  [
    "A key that is not valid",
    OPEN,
    { PH_RENOWN_PRIVATE_KEY: '"a-secret-text"' },
    /PH_RENOWN_PRIVATE_KEY is not/,
  ],
  [
    "No key",
    OPEN,
    { PH_RENOWN_PRIVATE_KEY: undefined },
    /PH_RENOWN_PRIVATE_KEY is not set/,
  ],
  ["A setting that nobody knows", { sever: {} }, {}, /PH_CONFIG.*sever/s],
  [
    "A server without its address",
    { ...OPEN, server: { ...OPEN.server, publicUrl: null } },
    {},
    /server\.publicUrl is not set/,
  ],
  [
    "A server that nobody can administer",
    { node: { examples: true } },
    {},
    /nobody can be an administrator.*authorization\.admins/,
  ],
  [
    "The first owner",
    { ...guarded, authorization: { ownerClaim: true } },
    {},
    /- authorization\.ownerClaim: /,
  ],
  [
    "Another store",
    { ...OPEN, node: { hypercore: "core" } },
    {},
    /- node\.hypercore: .*database of the object/,
  ],
])
  await check(
    `${name} is refused`,
    settings,
    async (host) => {
      const answer = await host.fetch("/health");
      assert.equal(answer.status, 503);
      const log = host.server.log();
      assert.match(log, /The server did not start: /);
      assert.match(log, reason);
      const refused = await answer.text();
      assert.match(refused, /SERVER_NOT_STARTED/);
      assert.doesNotMatch(log + refused, /a-secret-text/);
      const own = host.secrets.PH_RENOWN_PRIVATE_KEY;
      if (own && !secrets.PH_RENOWN_PRIVATE_KEY) {
        const { d } = JSON.parse(own).privateKey;
        assert.ok(d.length > 20 && !(log + refused).includes(d));
      }
    },
    secrets,
  );
finish();
