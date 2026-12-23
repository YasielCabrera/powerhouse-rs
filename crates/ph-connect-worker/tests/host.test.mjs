import { test } from "node:test";
import assert from "node:assert/strict";
import { Connection, ReactorHost } from "../js/host.mjs";

test("a worker that cannot open its Reactor again gives up the profile", async () => {
  let opened = 0;
  const WorkerReactor = {
    async open() {
      if (++opened > 1) throw new Error("Reactor failure " + opened);
      return {
        info: () => JSON.stringify({ models: [] }),
        call: async () => "[]",
        listen() {},
        async drain() {},
        free() {},
      };
    },
  };
  const host = new ReactorHost({
    WorkerReactor,
    autoSync: false,
    keyProvider: async () => new Uint8Array(32),
    storage: { directory: "memory://", lock: false },
  });
  const messages = [];
  await host.start();
  const { journal } = host;
  let closed = 0;
  const close = journal.close;
  journal.close = () => (closed++, close.call(journal));
  host.broadcast = (message) => messages.push(message);
  await assert.rejects(
    host.serial(() => host.reconfigure(host.names, host.user)),
    /Reactor failure/,
  );
  await host.retired;
  assert.equal(opened, 3);
  assert.equal(closed, 1);
  assert.equal(messages.at(-1).k, "reload");
  assert.equal(messages.at(-1).reason, "storage session poisoned");
});

// A connection with one subscription, over documents that the test changes.
async function subscribed(t, documents) {
  const row = (id) => ({
    header: {
      id,
      revision: { global: documents[id] },
      lastModifiedAtUtcIso: 0,
    },
  });
  const arrived = [];
  const host = {
    options: {},
    clients: new Set(),
    accepted: new Set(),
    tasks: Promise.resolve(),
    authorize() {},
    arrived: ({ documentId }) => arrived.push(documentId),
    held: Promise.resolve(),
    searches: 0,
    async call(_, method, [event]) {
      if (method === "read.find") {
        this.searches++;
        const ids = event?.ids ?? this.listed ?? Object.keys(documents);
        return { results: ids.filter((id) => documents[id]).map(row) };
      }
      await this.held;
      return { type: "updated", documents: [row(event.key.documentId)] };
    },
  };
  const { port1, port2 } = new MessageChannel();
  t.after(() => port1.close());
  const connection = new Connection(host, port2);
  connection.ready = true;
  const messages = [];
  port1.onmessage = ({ data }) => messages.push(data);
  const sent = async (count) => {
    while (messages.length < count)
      await new Promise((resolve) => setImmediate(resolve));
    return messages.splice(0);
  };
  port1.postMessage({ k: "sub", id: 2 });
  while (connection.subs.get(2)?.opening !== false)
    await new Promise((resolve) => setImmediate(resolve));
  return { host, connection, sent, messages, tab: port1, arrived };
}
const changes = (messages) =>
  messages.map(({ k, change }) => [
    k,
    change?.type,
    change?.documents[0]?.header.id ?? change?.context.childId,
  ]);

test(
  "a tab that missed events gets each changed document once",
  { timeout: 10000 },
  async (t) => {
    const documents = { a: 1, b: 1, c: 1 };
    const { host, connection, sent, arrived } = await subscribed(t, documents);
    documents.b = 40;
    delete documents.c;
    documents.d = 1;
    connection.update({ type: "RESYNC" });
    assert.deepEqual(changes(await sent(3)), [
      ["event", "updated", "b"],
      ["event", "created", "d"],
      ["event", "deleted", "c"],
    ]);
    assert.deepEqual(arrived, ["d"]);
    connection.update({ type: "RESYNC" });
    documents.a = 2;
    connection.update({
      type: "UPDATED",
      key: { documentId: "a", branch: "main" },
    });
    assert.deepEqual(changes(await sent(1)), [["event", "updated", "a"]]);
    // The pages of a search can miss a document that still exists.
    host.listed = ["b"];
    documents.b = 41;
    host.searches = 0;
    for (let n = 0; n < 50; n++) connection.update({ type: "RESYNC" });
    while (connection.delivering)
      await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(changes(await sent(1)), [["event", "updated", "b"]]);
    assert(host.searches <= 4, host.searches + " searches");
  },
);

test(
  "events do not collect without a limit for a slow connection",
  { timeout: 10000 },
  async (t) => {
    const documents = { a: 0 };
    const { host, connection, sent } = await subscribed(t, documents);
    const gate = Promise.withResolvers();
    host.held = gate.promise;
    for (let n = 1; n <= 5000; n++) {
      documents.a = n;
      connection.update({
        type: "UPDATED",
        key: { documentId: "a", branch: "main" },
      });
      assert(connection.waiting.length <= 1024);
    }
    gate.resolve();
    while (connection.delivering)
      await new Promise((resolve) => setImmediate(resolve));
    const last = (await sent(1)).at(-1).change;
    assert.equal(last.documents[0].header.revision.global, 5000);
  },
);

test(
  "a tab that stands still gets no more messages until it answers",
  { timeout: 10000 },
  async (t) => {
    const documents = { a: 1 };
    const { host, connection, sent, messages, tab } = await subscribed(
      t,
      documents,
    );
    tab.postMessage({ k: "ping", id: 3 });
    await sent(1);
    const change = async (n) => {
      documents.a = n;
      connection.update({
        type: "UPDATED",
        key: { documentId: "a", branch: "main" },
      });
      while (connection.delivering)
        await new Promise((resolve) => setImmediate(resolve));
    };
    for (let n = 2; n <= 1500; n++) await change(n);
    connection.show(4, ["old"]);
    connection.show(4, ["new"]);
    await sent(1024);
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(messages, []);
    host.searches = 0;
    tab.postMessage({ k: "ping", id: 5 });
    const [live, pong, last] = await sent(3);
    assert.deepEqual(live, { k: "event-live", id: 4, results: ["new"] });
    assert.equal(pong.k, "pong");
    assert.equal(last.change.documents[0].header.revision.global, 1500);
    assert.equal(host.searches, 1);
    await change(1501);
    assert.deepEqual(changes(await sent(1)), [["event", "updated", "a"]]);
  },
);

// The hooks of Connect tell a worker without policies apart only by this name.
test(
  "a worker that enforces no policies answers with the name in TypeScript",
  { timeout: 10000 },
  async (t) => {
    const { host, sent, tab } = await subscribed(t, {});
    host.call = async () => {
      throw Error("AUTH_EVALUATION_UNSUPPORTED");
    };
    tab.postMessage({
      k: "req",
      id: 3,
      method: "evaluateActions",
      args: ["a", "main", []],
    });
    const [{ k, error }] = await sent(1);
    assert.deepEqual([k, error.name], ["err", "AuthEnforcementDisabledError"]);
  },
);
