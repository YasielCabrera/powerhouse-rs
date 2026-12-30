import { test } from "node:test";
import assert from "node:assert/strict";
import { Connection, ReactorHost } from "../js/host.mjs";
import { Listings } from "../js/listings.mjs";

test("a worker that cannot open its Reactor again gives up the profile", async () => {
  let opened = 0;
  const WorkerReactor = {
    async open() {
      if (++opened > 1) throw new Error("Reactor failure " + opened);
      return {
        info: () => JSON.stringify({ models: [] }),
        call: async () => "[]",
        listen() {},
        indexFiles: async () => false,
        erasedFiles: async () => '{"unused":[],"waits":false}',
        async drain() {},
        resume() {},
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

test("a worker that retires does not wait for a lookup of a later sign-in", async () => {
  const WorkerReactor = {
    appKey: () => "did:key:app",
    open: async () => ({
      info: () => JSON.stringify({ models: [] }),
      call: async () => "[]",
      listen() {},
      indexFiles: async () => false,
      erasedFiles: async () => '{"unused":[],"waits":false}',
      async drain() {},
      resume() {},
      free() {},
    }),
  };
  const host = new ReactorHost({
    WorkerReactor,
    autoSync: false,
    keyProvider: async () => new Uint8Array(32),
    storage: { directory: "memory://", lock: false },
  });
  await host.start();
  const asks = Promise.withResolvers();
  // A service that does not answer.
  host.wallet = {
    prepare: ({ signal }) =>
      new Promise((_, reject) => {
        signal.addEventListener("abort", () => reject(signal.reason));
        asks.resolve();
      }),
  };
  const update = host.serial(() => host.reconfigure([], { address: "a" }));
  update.catch(() => {});
  await asks.promise;
  await host.retire("admin restart", "next");
  await assert.rejects(update, /admin restart/);
});

test("the files of erased documents go, one search for many erasures", async () => {
  let listener;
  let erased = ["left by the last worker"];
  let searches = 0;
  const forgotten = [];
  const WorkerReactor = {
    async open() {
      return {
        info: () => JSON.stringify({ models: [] }),
        call: async () => "[]",
        listen: (each) => void (listener = each),
        indexFiles: async () => false,
        erasedFiles: async () => {
          searches++;
          return JSON.stringify({ unused: erased, waits: false });
        },
        async forgetErased(hashes) {
          forgotten.push(...JSON.parse(hashes));
          erased = [];
        },
        async drain() {},
        resume() {},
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
  const removed = [];
  await host.start();
  const { journal } = host;
  const { removeFiles } = journal;
  // The files wait for each other. This one ends after all that came before.
  const settled = () => removeFiles(async () => []);
  const cleaned = async () => {
    await settled();
    await new Promise((resolve) => setTimeout(resolve));
  };
  await cleaned();
  assert.deepEqual(forgotten, ["left by the last worker"]);
  assert.equal(searches, 1);

  journal.removeFiles = async (find) => {
    const hashes = await removeFiles(find);
    removed.push(...hashes);
    return hashes;
  };
  const event = (type) =>
    listener(JSON.stringify({ type, id: "document", key: {} }));
  erased = ["one", "two"];
  for (let i = 0; i < 50; i++) event("PURGED");
  await cleaned();
  assert.deepEqual(removed, ["one", "two"]);
  assert.ok(searches <= 3);
  // An edit is no reason to search.
  const before = searches;
  event("OPERATIONS");
  await cleaned();
  assert.equal(searches, before);
  await host.close();
});

test("a file is stored during the first search, and one that waits goes later", async (t) => {
  const found = [
    { unused: ["one"], waits: true },
    { unused: [], waits: true },
    { unused: ["two"], waits: false },
  ];
  let pages = 0;
  let read = () => {};
  const forgotten = [];
  const WorkerReactor = {
    async open() {
      return {
        info: () => JSON.stringify({ models: [] }),
        call: async () => "[]",
        listen() {},
        indexFiles: async () => {
          await read();
          return ++pages < 5;
        },
        erasedFiles: async () => JSON.stringify(found.shift()),
        forgetErased: async (hashes) =>
          void forgotten.push(...JSON.parse(hashes)),
        async drain() {},
        resume() {},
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
  // The second page waits for a file, which waits for no search.
  let stored = false;
  read = async () => {
    if (pages !== 1) return;
    await host.journal.removeFiles(async () => []);
    stored = true;
  };
  const pauses = [];
  const later = host.cleanLater.bind(host);
  host.cleanLater = () => {
    pauses.push(host.patience);
    host.patience = 1;
    later();
    host.patience = pauses.at(-1) * 2;
  };
  await host.start();
  t.after(() => host.close());
  while (found.length || host.cleaning || host.inflight.size)
    await new Promise((resolve) => setTimeout(resolve, 1));
  assert.ok(stored);
  // Two more searches, and each of them reads what is new.
  assert.equal(pages, 7);
  assert.deepEqual(forgotten, ["one", "two"]);
  assert.deepEqual(pauses, [1000, 2000]);
  assert.equal(host.patience, 1000);
});

test("a worker that ends does not finish the first search", async () => {
  let pages = 0;
  let searches = 0;
  let reading;
  const first = new Promise((resolve) => (reading = resolve));
  const WorkerReactor = {
    async open() {
      return {
        info: () => JSON.stringify({ models: [] }),
        call: async () => "[]",
        listen() {},
        indexFiles: async () => {
          pages++;
          reading();
          await new Promise((resolve) => setTimeout(resolve));
          return true;
        },
        erasedFiles: async () => (searches++, '{"unused":[],"waits":false}'),
        async drain() {},
        resume() {},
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
  await host.start();
  await first;
  await host.close();
  assert.ok(pages > 0);
  assert.equal(searches, 0);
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
  // What the store tells of a document without its state.
  const summary = (id) => ({ ...row(id).header, slug: id, documentType: "x" });
  const arrived = [];
  const host = {
    options: {},
    clients: new Set(),
    leaving: new Set(),
    accepted: new Set(),
    tasks: Promise.resolve(),
    authorize() {},
    arrived: ({ documentId }) => arrived.push(documentId),
    held: Promise.resolve(),
    searches: 0,
    methods: [],
    async call(_, method, [event, { ids, after } = {}]) {
      this.methods.push(method);
      if (method === "internal.summaries") {
        const some = (ids) => ids.filter((id) => id in documents).map(summary);
        if (ids) {
          this.searches++;
          return { results: some(ids), after: null };
        }
        // A list comes in pages of two documents.
        const all = this.listed ?? Object.keys(documents);
        const from = after ? all.indexOf(after) + 1 : 0;
        if (!from) this.searches++;
        const page = all.slice(from, from + 2);
        const more = from + 2 < all.length;
        const answer = {
          results: some(page),
          after: more ? page.at(-1) : null,
        };
        await this.paged?.(page);
        return answer;
      }
      assert.equal(method, "internal.change");
      await this.held;
      const { type, key } = event;
      return type === "DELETED"
        ? {
            type: "deleted",
            documents: [],
            context: { childId: key.documentId },
          }
        : { type: type.toLowerCase(), documents: [row(key.documentId)] };
    },
  };
  host.listings = new Listings(host);
  const { port1, port2 } = new MessageChannel();
  t.after(() => port1.close());
  const connection = new Connection(host, port2);
  host.clients.add(connection);
  connection.ready = true;
  const messages = [];
  port1.onmessage = ({ data }) => messages.push(data);
  const sent = async (count) => {
    while (messages.length < count)
      await new Promise((resolve) => setImmediate(resolve));
    return messages.splice(0);
  };
  port1.postMessage({ k: "sub", id: 2 });
  const lists = () => [...host.listings.lists.values()];
  while (!connection.subs.size) await new Promise(setImmediate);
  // Until every event is with the tab, or waits for it.
  const quiet = async () => {
    const busy = () => lists().some(({ working }) => working);
    while (busy() || connection.delivering) await new Promise(setImmediate);
  };
  await quiet();
  const update = (event) => host.listings.update(event);
  return {
    host,
    connection,
    sent,
    messages,
    tab: port1,
    arrived,
    update,
    quiet,
  };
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
    const { host, sent, arrived, update, quiet } = await subscribed(
      t,
      documents,
    );
    documents.b = 40;
    delete documents.c;
    documents.d = 1;
    update({ type: "RESYNC" });
    assert.deepEqual(changes(await sent(3)), [
      ["event", "updated", "b"],
      ["event", "created", "d"],
      ["event", "deleted", "c"],
    ]);
    assert.deepEqual(arrived, ["d"]);
    update({ type: "RESYNC" });
    documents.a = 2;
    update({
      type: "UPDATED",
      key: { documentId: "a", branch: "main" },
    });
    assert.deepEqual(changes(await sent(1)), [["event", "updated", "a"]]);
    // The pages of a search can miss a document that still exists.
    host.listed = ["b"];
    documents.b = 41;
    host.searches = 0;
    for (let n = 0; n < 50; n++) update({ type: "RESYNC" });
    await quiet();
    assert.deepEqual(changes(await sent(1)), [["event", "updated", "b"]]);
    assert(host.searches <= 4, host.searches + " searches");
  },
);

test(
  "events do not collect without a limit for a slow connection",
  { timeout: 10000 },
  async (t) => {
    const documents = { a: 0 };
    const { host, connection, sent, update, quiet } = await subscribed(
      t,
      documents,
    );
    const gate = Promise.withResolvers();
    host.held = gate.promise;
    for (let n = 1; n <= 5000; n++) {
      documents.a = n;
      update({
        type: "UPDATED",
        key: { documentId: "a", branch: "main" },
      });
      const [{ events }] = host.listings.lists.values();
      assert(events.length <= 1024);
      assert(connection.waiting.length <= 1024);
    }
    gate.resolve();
    await quiet();
    const last = (await sent(1)).at(-1).change;
    assert.equal(last.documents[0].header.revision.global, 5000);
  },
);

test(
  "a tab that stands still gets no more messages until it answers",
  { timeout: 10000 },
  async (t) => {
    const documents = { a: 1 };
    const { host, connection, sent, messages, tab, update, quiet } =
      await subscribed(t, documents);
    tab.postMessage({ k: "ping", id: 3 });
    await sent(1);
    const change = async (n) => {
      documents.a = n;
      update({
        type: "UPDATED",
        key: { documentId: "a", branch: "main" },
      });
      await quiet();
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
    assert(host.searches <= 1, host.searches + " searches");
    await change(1501);
    assert.deepEqual(changes(await sent(1)), [["event", "updated", "a"]]);
  },
);

test(
  "a new tab reads no document state, and tabs share one list",
  { timeout: 10000 },
  async (t) => {
    const documents = { a: 1, b: 1, c: 1 };
    const { host, connection, tab, sent, update, quiet } = await subscribed(
      t,
      documents,
    );
    assert.deepEqual(new Set(host.methods), new Set(["internal.summaries"]));
    host.methods = [];
    tab.postMessage({ k: "sub", id: 3, search: { ids: ["b"] } });
    tab.postMessage({ k: "sub", id: 4, search: { type: "x" } });
    while (connection.subs.size < 3) await new Promise(setImmediate);
    await quiet();
    assert.deepEqual(host.methods, []);
    for (const documentId of ["a", "b"])
      update({ type: "UPDATED", key: { documentId, branch: "main" } });
    const told = await sent(5);
    assert.deepEqual(
      told.map(({ id, change }) => [id, change.documents[0].header.id]).sort(),
      [
        [2, "a"],
        [2, "b"],
        [3, "b"],
        [4, "a"],
        [4, "b"],
      ],
    );
    // The list ends with the last subscription.
    for (const id of [2, 3, 4]) tab.postMessage({ k: "unsub", id });
    while (connection.subs.size) await new Promise(setImmediate);
    assert.equal(host.listings.lists.size, 0);
  },
);

test(
  "a deletion reaches a tab whatever the list knows of the document",
  { timeout: 10000 },
  async (t) => {
    const documents = { a: 1, b: 1, c: 1 };
    const gone = (documentId) => ({
      type: "DELETED",
      key: { documentId, branch: "main" },
    });
    const { host, tab, sent, update, quiet } = await subscribed(t, documents);
    // The tab read the document before the list got to it.
    const view = { subject: { address: "0x1" } };
    let deleted = false;
    host.paged = async () => {
      if (deleted) return;
      deleted = true;
      delete documents.c;
      update(gone("c"));
    };
    tab.postMessage({ k: "sub", id: 3, view });
    const first = await sent(2);
    assert.deepEqual(changes(first), Array(2).fill(["event", "deleted", "c"]));
    assert.deepEqual(first.map(({ id }) => id).sort(), [2, 3]);

    // Both events come before the list looks for the document.
    update({ type: "CREATED", key: { documentId: "d", branch: "main" } });
    update(gone("d"));
    await quiet();
    const told = changes(await sent(2));
    assert.deepEqual(told, Array(2).fill(["event", "deleted", "d"]));
  },
);

test(
  "no edit of a tab that is gone goes on under the next account",
  { timeout: 10000 },
  async (t) => {
    const { host, connection, tab } = await subscribed(t, { a: 1 });
    const write = Promise.withResolvers();
    host.call = () => write.promise;
    let aborted = false;
    host.options.approve = ({ signal }) => {
      signal.addEventListener("abort", () => (aborted = true));
      return true;
    };
    tab.postMessage({ k: "req", id: 9, method: "write.execute", args: [] });
    while (!connection.pending.has(9)) await new Promise(setImmediate);
    connection.close();
    assert(!aborted);
    assert(host.leaving.has(connection));
    ReactorHost.prototype.endSessions.call(host);
    assert(aborted, "the edit went on");
    write.resolve({});
    while (host.leaving.size) await new Promise(setImmediate);
  },
);

test(
  "a tab that stands still keeps its subscriptions and the last sync events",
  { timeout: 10000 },
  async (t) => {
    const { host, connection, tab, sent } = await subscribed(t, { a: 1 });
    const publish = ReactorHost.prototype.publish.bind(host);
    connection.asked = true;
    tab.postMessage({ k: "ping", id: 3 });
    await sent(1);
    for (let n = 0; n < 1024; n++) publish("remotes", { n });
    await sent(1024);
    for (let n = 1024; n < 5000; n++) {
      publish("remotes", { n });
      publish("status:a", { status: n });
    }
    assert(connection.behind);
    assert.equal(connection.unpublished.size, 2);
    tab.postMessage({ k: "ping", id: 5 });
    const [remotes, status, pong] = await sent(3);
    assert.deepEqual([remotes, status], [{ n: 4999 }, { status: 4999 }]);
    assert.equal(pong.k, "pong");
    assert.equal(connection.subs.size, 1);
    assert(host.clients.has(connection));
  },
);

test(
  "a tab that is gone leaves no connection, and its edits finish",
  { timeout: 10000 },
  async (t) => {
    // The lock is what a browser takes from a page that is gone. Node also
    // tells the other side of a port.
    for (const end of ["lock", "port", "disconnect"]) {
      const { host, connection, tab } = await subscribed(t, { a: 1 });
      const lock = "ph-tab:" + crypto.randomUUID();
      const held = Promise.withResolvers();
      const taken = Promise.withResolvers();
      navigator.locks.request(lock, () => {
        taken.resolve();
        return held.promise;
      });
      await taken.promise;
      tab.postMessage({ k: "ph-tab", lock });
      const write = Promise.withResolvers();
      let aborted;
      host.call = () => write.promise;
      host.options.approve = ({ signal }) => {
        signal.addEventListener("abort", () => (aborted = true));
        return true;
      };
      tab.postMessage({ k: "req", id: 9, method: "write.execute", args: [] });
      while (!connection.pending.has(9)) await new Promise(setImmediate);
      assert.equal(host.clients.size, 1);
      if (end === "lock") held.resolve();
      else if (end === "port") tab.close();
      else tab.postMessage({ k: "disconnect" });
      while (host.clients.size)
        await new Promise((resolve) => setTimeout(resolve, 10));
      assert.equal(connection.subs.size, 0);
      assert.equal(host.listings.lists.size, 0);
      assert(!aborted, "the edit was stopped");
      assert.equal(host.accepted.size, 1);
      write.resolve({});
      while (host.accepted.size) await new Promise(setImmediate);
      held.resolve();
    }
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
