// Subscriptions over WebSocket and event streams go on while the object
// sleeps: nothing is lost, nothing comes twice, and no mutation runs again.
//   node crates/ph-worker/tests/sockets.mjs [name of a check]
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { connect } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { createClient as eventStreams } from "graphql-sse";
import { createClient as webSockets } from "graphql-ws";
import {
  check as checked,
  EDIT,
  finish,
  OPEN,
  rename,
  renown,
  until,
} from "./harness.mjs";

// Each check has a process of workerd.
process.setMaxListeners(20);
const only = process.argv[2];
const check = async (name, ...rest) => {
  if (!only || name.includes(only)) await checked(name, ...rest);
};
const TRANSPORT = "graphql-transport-ws";
const LEGACY = "graphql-ws";
const WATCH = `subscription ($search: SearchFilterInput) {
  documentChanges(search: $search) { type documents { id state } }
}`;
/** The platform lets an object sleep after 10 seconds without work. */
const NAP = 13_000;

const socketUrl = (host, path = "/graphql/subscriptions") =>
  host.server.url.replace("http", "ws") + path;
/** The name of the Sprint after the change that this event tells. */
const name = ({ data, errors }) => {
  assert(!errors, JSON.stringify(errors));
  return data.documentChanges.documents[0]?.state.global.name;
};

/** One WebSocket without a library, which keeps all that it hears. */
class Client {
  heard = [];
  constructor(host, { protocol = TRANSPORT, headers, path } = {}) {
    this.legacy = protocol === LEGACY;
    this.socket = new WebSocket(socketUrl(host, path), {
      protocols: protocol,
      headers,
    });
    this.socket.onmessage = ({ data }) => this.heard.push(JSON.parse(data));
    this.closed = new Promise((done) => {
      this.socket.onclose = ({ code, reason }) => {
        this.end = `${code} ${reason}`;
        done(this.end);
      };
    });
    this.opened = once(this.socket, "open");
  }
  say(message) {
    this.socket.send(JSON.stringify(message));
  }
  async start(payload = {}) {
    await this.opened;
    this.say({ type: "connection_init", payload });
    await until("the acknowledgement", () => this.end || this.heard.length);
    assert.equal(this.heard[0]?.type, "connection_ack", this.end);
    return this;
  }
  run(id, query, variables) {
    const type = this.legacy ? "start" : "subscribe";
    this.say({ id, type, payload: { query, variables } });
  }
  answers(id) {
    const kind = this.legacy ? "data" : "next";
    const own = this.heard.filter((m) => m.type === kind && m.id === id);
    return own.map((message) => message.payload);
  }
  names(id) {
    return this.answers(id).map(name).filter(Boolean);
  }
}
/** Sleeps until the platform has ended the program of the object. */
async function nap(host) {
  const { number } = await host.usage();
  await delay(NAP);
  return async () => {
    const now = await host.usage();
    assert(now.number > number, "the object did not sleep");
    return now;
  };
}
/** The server does not tell when a new subscription listens. */
const listens = () => delay(500);

const checks = [];
const together = (...args) => checks.push(check(...args));

together("50 sockets sleep twice", OPEN, async (host) => {
  const id = await host.create();
  const clients = await Promise.all(
    Array.from({ length: 50 }, (_, n) =>
      new Client(host, { protocol: n % 2 ? LEGACY : TRANSPORT }).start(),
    ),
  );
  for (const client of clients) {
    client.run("a", WATCH);
    client.run("b", WATCH, { search: { type: "lab/sprint" } });
  }
  // This one does not fit into what the platform keeps with a socket.
  const large = clients[0];
  large.run("large", WATCH, {
    search: { type: "lab/sprint" },
    unused: "x".repeat(100_000),
  });
  // One that ended must not begin again.
  clients[1].run("ended", WATCH);
  clients[2].run("ended", WATCH);
  await listens();
  clients[1].say({ id: "ended", type: "stop" });
  clients[2].say({ id: "ended", type: "complete" });
  await listens();
  const names = ["One"];
  await host.edit(id, "One");
  const wakes = [];
  for (let round = 0; round < 2; round++) {
    const slept = await nap(host);
    // Several edits come at the moment of the wake.
    const edits = ["a", "b", "c", "d", "e"].map((n) => `${round}${n}`);
    const started = performance.now();
    await Promise.all(edits.map((edit) => host.edit(id, edit)));
    wakes.push(Math.round(performance.now() - started));
    await slept();
    names.push(...edits);
  }
  const commits = await host.names(id);
  assert.deepEqual(commits.toSorted(), names.toSorted());
  // Each commit is one event, which has the state of the moment it leaves.
  const own = (client) => ["a", "b", ...(client === large ? ["large"] : [])];
  await until("all events", () =>
    clients.every((client) =>
      own(client).every((id) => client.names(id).length >= names.length),
    ),
  );
  await delay(200);
  for (const client of clients) {
    for (const id of own(client)) {
      const places = client.names(id).map((name) => commits.indexOf(name));
      assert.equal(places.length, commits.length);
      places.forEach((place, n) => assert(place >= n, String(places)));
      assert.deepEqual(
        places,
        places.toSorted((a, b) => a - b),
      );
    }
    // The client sees no trace of the sleep.
    const kinds = client.heard.map((message) => message.type);
    assert.equal(kinds.filter((kind) => kind === "connection_ack").length, 1);
    assert.equal(client.end, undefined);
  }
  for (const n of [1, 2]) assert.deepEqual(clients[n].names("ended"), []);
  assert.equal((await host.usage()).held, clients.length);
  return `${wakes.join(" and ")} ms for the first five edits`;
});

together("The clients of the reference", OPEN, async (host) => {
  const id = await host.create();
  const [pongs, retries] = [[], []];
  const sockets = webSockets({
    url: socketUrl(host),
    keepAlive: 1_000,
    on: { pong: () => pongs.push(performance.now()) },
    shouldRetry: () => retries.push("socket"),
  });
  const streams = eventStreams({
    url: host.server.url + "/graphql/stream",
    retry: async () => void retries.push("stream"),
  });
  const heard = [sockets, streams].map((client) => {
    const own = { names: [], ends: [] };
    own.stop = client.subscribe(
      { query: WATCH, variables: { search: { type: "lab/sprint" } } },
      {
        next: (event) => own.names.push(name(event)),
        error: (error) => own.ends.push(error),
        complete: () => own.ends.push("complete"),
      },
    );
    return own;
  });
  await until("both subscriptions", async () => {
    return (await host.usage()).sockets === 2;
  });
  await listens();
  const names = ["One", "Two", "Three"];
  await host.edit(id, names[0]);
  for (const next of names.slice(1)) {
    const slept = await nap(host);
    await host.edit(id, next);
    // The pings of the client did not keep the object awake.
    await slept();
  }
  await until("all events", () => {
    return heard.every((own) => own.names.length >= names.length);
  });
  for (const own of heard) {
    assert.deepEqual(own.names, names);
    assert.deepEqual(own.ends, []);
  }
  assert.deepEqual(retries, []);
  assert(pongs.length > 20, `${pongs.length} pongs`);
  // The end comes from the client, also for the platform.
  for (const own of heard) own.stop();
  await sockets.dispose();
  streams.dispose();
  await until("the end of the sockets", async () => {
    return (await host.usage()).held === 0;
  });
});

together("A mutation runs once", OPEN, async (host) => {
  const id = await host.create();
  const client = await new Client(host).start();
  const post = (body) =>
    host.fetch("/graphql/stream", {
      method: "POST",
      headers: {
        accept: "text/event-stream",
        "content-type": "application/json",
      },
      body: JSON.stringify(body),
    });
  client.run("w", WATCH);
  await listens();
  client.run("m", EDIT, { id, actions: rename("Over a socket") });
  await until("the answer", () => client.answers("m").length);
  const variables = { id, actions: rename("Over a stream") };
  const text = await (await post({ query: EDIT, variables })).text();
  assert.match(text, /event: next\ndata: .*mutateDocument[^]*event: complete/);
  const names = ["Over a socket", "Over a stream"];
  for (let round = 0; round < 2; round++) {
    const slept = await nap(host);
    assert.deepEqual(await host.names(id), names);
    await slept();
    assert.equal(client.answers("m").length, 1);
  }
  assert.deepEqual(client.names("w"), names);
});

/** Which credentials the service still knows. */
async function signedIn(name, run) {
  if (only && !name.includes(only)) return;
  await renown(async (url, address, authorization, service) => {
    const settings = {
      node: { examples: true, renown: { source: "rest", url } },
      authorization: {
        policy: "ADMIN_ONLY",
        admins: [address, service.second.address],
      },
    };
    const admin = { headers: { authorization } };
    await check(name, settings, (host) => run(host, admin, service));
  });
}
const watching = async (host, admin) => {
  const { authorization } = admin.headers;
  // The first one signs in only with the header of its upgrade.
  const header = await new Client(host, admin).start();
  const payload = await new Client(host).start({ authorization });
  const stream = await fetch(host.server.url + "/graphql/stream", {
    method: "POST",
    headers: {
      ...admin.headers,
      accept: "text/event-stream",
      "content-type": "application/json",
    },
    body: JSON.stringify({ query: WATCH }),
  });
  assert.equal(stream.status, 200);
  const events = { text: "" };
  events.end = (async () => {
    const decoder = new TextDecoder();
    for await (const block of stream.body)
      events.text += decoder.decode(block, { stream: true });
  })().catch((error) => (events.error = error));
  for (const client of [header, payload]) client.run("a", WATCH);
  await listens();
  return { header, payload, events };
};
checks.push(
  signedIn("A credential ends while the object sleeps", async (...args) => {
    const [host, admin, service] = args;
    const id = await host.create(admin);
    const { header, payload, events } = await watching(host, admin);
    let slept = await nap(host);
    await host.edit(id, "Allowed", admin);
    await slept();
    await until("the event", () =>
      [header, payload].every((client) => client.names("a").length),
    );
    await until("the event of the stream", () =>
      events.text.includes("Allowed"),
    );
    slept = await nap(host);
    // Another account writes, so that its request is not refused.
    service.revoked = true;
    const answer = await host.fetch("/graphql", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: await service.second.token(),
      },
      body: JSON.stringify({
        query: EDIT,
        variables: { id, actions: rename("Secret") },
      }),
    });
    assert.equal(answer.status, 200);
    const { errors } = await answer.json();
    assert.equal(errors, undefined, JSON.stringify(errors));
    // It is the event that ends them, and not the end of the token.
    await until("the end of the clients", () => header.end && payload.end, 10);
    for (const client of [header, payload]) {
      assert.equal(await client.closed, "4403 credential-revoked");
      assert.deepEqual(client.names("a"), ["Allowed"]);
    }
    await events.end;
    assert.match(events.text, /UNAUTHENTICATED[^]*event: complete/);
    assert.doesNotMatch(events.text, /Secret/);
    // Nobody finds a token on the disk or in the log.
    const token = admin.headers.authorization.split(" ")[1];
    assert.doesNotMatch(host.server.log(), new RegExp(token.slice(-40)));
    await host.server.stop();
    assert(!host.bytes().includes(token.slice(-40)), "a token is on the disk");
  }),
  signedIn("The server itself ends a credential", async (host, ...rest) => {
    const [admin, service] = rest;
    const { header, payload, events } = await watching(host, admin);
    service.revoked = true;
    await host.fetch("/test/invalidate", {
      method: "POST",
      body: service.first.address,
    });
    // There is no event.
    await until("the end of the clients", () => header.end && payload.end, 10);
    assert.equal(header.end, "4403 credential-revoked");
    assert.equal(payload.end, "4403 credential-revoked");
    await events.end;
    assert.match(events.text, /UNAUTHENTICATED/);
  }),
  signedIn("The alarm ends a token", async (host, _, service) => {
    const short = {
      headers: { authorization: await service.first.token(15) },
    };
    const { header, payload, events } = await watching(host, short);
    const began = performance.now();
    // No request comes any more.
    await Promise.all([header.closed, payload.closed, events.end]);
    const time = Math.round(performance.now() - began);
    assert.equal(header.end, "4403 credential-revoked");
    assert.equal(payload.end, "4403 credential-revoked");
    assert.match(events.text, /UNAUTHENTICATED/);
    return `after ${time} ms`;
  }),
);

/** The headers of a request for a WebSocket. */
const upgrade = () => ({
  Connection: "Upgrade",
  Upgrade: "websocket",
  "Sec-WebSocket-Version": 13,
  "Sec-WebSocket-Key": randomBytes(16).toString("base64"),
  "Sec-WebSocket-Protocol": TRANSPORT,
});
/** A connection that takes no answer until `read`. */
class Lazy {
  constructor(host, head) {
    this.socket = connect(new URL(host.server.url).port, "127.0.0.1");
    this.socket.write(head.join("\r\n") + "\r\n\r\n");
    this.socket.pause();
  }
  frame(message) {
    const text = Buffer.from(JSON.stringify(message));
    const size = Buffer.alloc(4);
    size[0] = 0x81;
    size[1] = 0x80 | 126;
    size.writeUInt16BE(text.length, 2);
    this.socket.write(Buffer.concat([size, Buffer.alloc(4), text]));
  }
  /** All that waited, as text. */
  async read(end) {
    let text = "";
    this.socket.on("data", (data) => (text += data.toString("latin1")));
    this.socket.resume();
    await until("the end of the answers", () => end(text));
    return text;
  }
}
together("A client that does not read", OPEN, async (host) => {
  const id = await host.create();
  const query = `subscription { documentChanges { documents { id state } } }`;
  const own = `Host: x`;
  const body = JSON.stringify({ query });
  const stream = new Lazy(host, [
    "POST /graphql/stream HTTP/1.1",
    own,
    "Accept: text/event-stream",
    "Content-Type: application/json",
    `Content-Length: ${body.length}`,
  ]);
  stream.socket.write(body);
  const socket = new Lazy(host, [
    "GET /graphql/subscriptions HTTP/1.1",
    own,
    ...Object.entries(upgrade()).map(([key, value]) => `${key}: ${value}`),
  ]);
  socket.frame({ type: "connection_init" });
  const payload = { query };
  socket.frame({ type: "subscribe", id: "a", payload });
  const reads = await new Client(host).start();
  reads.run("a", query);
  await until("all of them", async () => (await host.usage()).sockets === 3);
  await listens();
  // Many events of 100 KB, in edits that are small.
  await host.edit(id, "n".repeat(100_000));
  const estimate = () => reads.answers("a").length;
  const goal = `mutation ($id: String!, $actions: [JSONObject!]!) {
    mutateDocumentAsync(documentIdentifier: $id, actions: $actions)
  }`;
  let sent = 0;
  const { memory } = await host.usage();
  while (sent < 1_300) {
    const actions = [{ type: "SET_GOAL", scope: "global", input: {} }];
    await Promise.all(
      Array.from({ length: 50 }, (_, n) => {
        actions[0].input.goal = `${sent + n}`;
        return host.query(goal, { id, actions });
      }),
    );
    sent += 50;
  }
  await until("all events of the other client", () => estimate() > sent, 60);
  const after = await host.usage();
  assert(after.memory < memory + 40 * 2 ** 20, `${after.memory} bytes`);
  const text = await stream.read((t) => t.includes("event: complete"));
  assert.match(text, /SUBSCRIPTION_LAGGED/);
  stream.socket.destroy();
  // The server gives this one up, and tells it to connect again.
  await until("the end of the slow one", async () => {
    await delay(200);
    return (await host.usage()).sockets === 1;
  });
  assert.match(
    await socket.read((t) => t.includes("too slow")),
    /"documentChanges"/,
  );
  socket.socket.destroy();
  return `${Math.round((after.memory - memory) / 2 ** 20)} MB more memory`;
});

together("A slow client while nothing happens", OPEN, async (host) => {
  const id = await host.create();
  const query = `subscription { documentChanges { documents { id state } } }`;
  const body = JSON.stringify({ query });
  const [slow, lost] = [0, 1].map(() => {
    const client = new Lazy(host, [
      "POST /graphql/stream HTTP/1.1",
      "Host: x",
      "Accept: text/event-stream",
      "Content-Type: application/json",
      `Content-Length: ${body.length}`,
    ]);
    client.socket.write(body);
    return client;
  });
  await until("both", async () => (await host.usage()).sockets === 2);
  await listens();
  await host.edit(id, "n".repeat(100_000));
  const goal = (n) => {
    const input = { goal: `${n}` };
    const actions = [{ type: "SET_GOAL", scope: "global", input }];
    return host.query(EDIT, { id, actions });
  };
  for (let n = 0; n < 80; n++) await goal(n);
  const { number } = await host.usage();
  await delay(NAP);
  await goal("last");
  // The events that wait are in the memory of the object.
  assert.equal((await host.usage()).number, number, "the object slept");
  // All of them come: the long name, 80 goals and the last goal.
  const count = (text) => text.match(/^event: next/gm)?.length ?? 0;
  const text = await slow.read((text) => count(text) >= 82);
  assert.equal(count(text), 82);
  assert.doesNotMatch(text, /errors/);
  slow.socket.destroy();
  // Nobody reads this one, so it must not keep the object awake forever.
  await until(
    "the end of both",
    async () => {
      await delay(500);
      return (await host.usage()).sockets === 0;
    },
    90,
  );
  lost.socket.destroy();
});

together("Refusals and limits", OPEN, async (host) => {
  const before = await host.usage();
  const refused = async (path, headers = {}) => {
    const socket = connect(new URL(host.server.url).port, "127.0.0.1");
    const all = { Host: "x", ...upgrade(), ...headers };
    const lines = Object.entries(all).map(([key, value]) => `${key}: ${value}`);
    socket.write([`GET ${path} HTTP/1.1`, ...lines, "", ""].join("\r\n"));
    const [head] = await once(socket, "data");
    socket.destroy();
    return Number(String(head).split(" ")[1]);
  };
  const path = "/graphql/subscriptions";
  assert.equal(await refused("/graphql/missing/subscriptions"), 404);
  assert.equal(await refused(path, { "Sec-WebSocket-Protocol": "x" }), 400);
  assert.equal(await refused(path, { Origin: "https://evil.example" }), 403);
  assert.equal(await refused(path, { Authorization: "Bearer x" }), 401);
  // A caller cannot use the header of the Worker in front.
  assert.equal(await refused("/health", { "ph-stream": "x" }), 200);
  const stream = (body, headers) =>
    host.fetch("/graphql/stream", {
      method: "POST",
      headers: {
        accept: "text/event-stream",
        "content-type": "application/json",
        ...headers,
      },
      body,
    });
  const query = JSON.stringify({ query: WATCH });
  assert.equal((await stream(query, { accept: "text/html" })).status, 406);
  assert.equal((await stream(query, { authorization: "x" })).status, 401);
  assert.equal((await stream("{")).status, 400);
  const huge = { query: WATCH, variables: { x: "x".repeat(600_000) } };
  assert.equal((await stream(JSON.stringify(huge))).status, 413);

  const client = await new Client(host).start();
  client.run("large", WATCH, { x: "x".repeat(1_100_000) });
  await until("the refusal", () => client.heard.length >= 3);
  const [, next, complete] = client.heard;
  assert.equal(next.payload.errors[0].extensions.code, "PAYLOAD_TOO_LARGE");
  assert.deepEqual(complete, { type: "complete", id: "large" });
  client.run("q", "{ __typename }");
  await until("the next answer", () => client.answers("q").length);
  client.socket.send("x".repeat(5 * 2 ** 20));
  assert.equal(await client.closed, "1009 the message is too large");

  const twice = await new Client(host).start();
  twice.say({ type: "connection_init" });
  assert.match(await twice.closed, /^4429 /);
  const early = new Client(host);
  await early.opened;
  early.run("a", WATCH);
  assert.match(await early.closed, /^1011 /);
  const broken = new Client(host);
  await broken.opened;
  broken.socket.send("{");
  assert.match(await broken.closed, /^1002 /);
  // A client that sends everything at once gets everything in order.
  const eager = new Client(host, { protocol: LEGACY });
  await eager.opened;
  eager.say({ type: "connection_init" });
  eager.run("q", "{ __typename }");
  await until("its answers", () => eager.heard.length >= 3);
  const kinds = eager.heard.map((message) => message.type);
  assert.deepEqual(kinds, ["connection_ack", "data", "complete"]);
  eager.say({ type: "connection_terminate" });
  assert.match(await eager.closed, /^1000 /);
  const after = await host.usage();
  assert.equal(after.number, before.number, "the object ended");
  assert.equal(after.sockets, 0);
  // The object waits for this one, and does not sleep before.
  const silent = new Client(host);
  await silent.opened;
  assert.equal(await silent.closed, "4408 Connection initialisation timeout");
});

together("Streams that the client closed", OPEN, async (host) => {
  const stops = await Promise.all(
    Array.from({ length: 100 }, async () => {
      const stop = new AbortController();
      const answer = await host.fetch("/graphql/stream", {
        method: "POST",
        headers: {
          accept: "text/event-stream",
          "content-type": "application/json",
        },
        body: JSON.stringify({ query: WATCH }),
        signal: stop.signal,
      });
      assert.equal(answer.status, 200);
      return stop;
    }),
  );
  assert.equal((await host.usage()).held, 100);
  for (const stop of stops) stop.abort();
  await until("the end of all sockets", async () => {
    await delay(500);
    const { held, sockets } = await host.usage();
    return held === 0 && sockets === 0;
  });
});

together("A quiet socket for a minute", OPEN, async (host) => {
  const id = await host.create();
  const client = await new Client(host).start();
  client.run("a", WATCH);
  await listens();
  const before = await host.usage();
  for (let n = 0; n < 6; n++) {
    await delay(10_000);
    client.socket.send('{"type":"ping"}');
  }
  await until("the pongs", () => {
    return client.heard.filter(({ type }) => type === "pong").length === 6;
  });
  const starts = host.server.log().split("start\n").length;
  await host.edit(id, "After a minute");
  await until("the event", () => client.names("a").length);
  // One start for all of this: the edit made it.
  assert.equal(host.server.log().split("start\n").length, starts + 1);
  assert.equal((await host.usage()).number, before.number + 1);
});

together("What a subscription costs", OPEN, async (host) => {
  const costs = [];
  // The first work after a start writes its times.
  await until("a quiet object", async () => (await host.usage()).timers === 0);
  for (const size of [0, 100_000]) {
    const client = await new Client(host).start();
    const rows = [await host.usage()];
    client.run("a", WATCH, { unused: "x".repeat(size) });
    await listens();
    rows.push(await host.usage());
    client.say({ type: "complete", id: "a" });
    await listens();
    rows.push(await host.usage());
    const written = rows.map((usage) => usage.written);
    costs.push([written[1] - written[0], written[2] - written[1]]);
  }
  const [small, large] = costs;
  // The platform keeps the small one with the socket.
  assert.deepEqual(small, [0, 0]);
  assert(large[0] <= 2 && large[1] <= 2, `${large} rows`);
  return `${small} rows, and ${large} with 100 KB`;
});

together("How long an event keeps the object awake", OPEN, async (host) => {
  // Each time needs an object of its own, because a look wakes it.
  const seconds = [8, 9, 10, 11, 12, 14];
  const awake = await Promise.all(
    seconds.map(async (time) => {
      const object = `after ${time}`;
      const id = await host.create({ object });
      const headers = { "x-test-object": object };
      const client = await new Client(host, { headers }).start();
      client.run("a", WATCH);
      await listens();
      const { number } = await host.usage(object);
      await host.edit(id, "The last one", { object });
      await until("the event", () => client.names("a").length);
      await delay(time * 1000);
      return (await host.usage(object)).number === number;
    }),
  );
  assert.equal(awake.at(-1), false);
  return `less than ${seconds[awake.indexOf(false)]} seconds`;
});

together("A crash", OPEN, async (host) => {
  const id = await host.create();
  const retries = [];
  const client = webSockets({
    url: socketUrl(host),
    // A lost connection is an error event in Node, and those are fatal else.
    shouldRetry: () => true,
    retryWait: async (count) => {
      retries.push(count);
      await delay(100);
    },
  });
  const names = [];
  client.subscribe(
    { query: WATCH },
    { next: (e) => names.push(name(e)), error: assert.fail, complete() {} },
  );
  await until("the subscription", async () => {
    return (await host.usage()).sockets === 1;
  });
  await host.fetch("/test/panic");
  await until("the client again", async () => {
    return (await host.usage()).sockets === 1;
  });
  await listens();
  await host.edit(id, "After the crash");
  await until("the event", () => names.length);
  assert.deepEqual(names, ["After the crash"]);
  assert.equal(retries.length, 1);
  await client.dispose();
});

together(
  "A kept subscription that ends the program",
  OPEN,
  async (host) => {
    const id = await host.create();
    const client = await new Client(host).start();
    client.run("large", WATCH, { unused: "x".repeat(100_000) });
    await listens();
    const { number } = await host.usage();
    await delay(NAP);
    assert.equal((await host.fetch("/health")).status, 503);
    // The socket is gone with the program, so nothing runs it again.
    assert.match(await client.closed, /^1006/);
    await host.edit(id, "After it");
    const after = await host.usage();
    assert.equal(after.number, number + 2);
    assert.equal(after.held, 0);
  },
  { TEST_RESUME: "1" },
);

await Promise.all(checks);
finish();
