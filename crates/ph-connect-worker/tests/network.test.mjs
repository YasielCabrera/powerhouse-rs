import { test } from "node:test";
import assert from "node:assert/strict";
import { Network } from "../js/network.mjs";
import { Connection, ReactorHost } from "../js/host.mjs";
import { remotePolicy } from "../js/origins.mjs";
for (const fail of [false, true]) {
  test(
    "explicit pull catches changes after a " +
      (fail ? "failed" : "successful") +
      " in-flight poll",
    async () => {
      let state = 1;
      const received = [];
      const gate = Promise.withResolvers();
      const started = Promise.withResolvers();
      const host = {
        options: {},
        authorize: ReactorHost.prototype.authorize,
        publish() {},
        async call(id, method) {
          if (["sync.details", "sync.greet"].includes(method)) return {};
          assert.equal(method, "sync.exchange");
          const snapshot = state;
          received.push(snapshot);
          if (snapshot === 1) {
            started.resolve();
            await gate.promise;
            if (fail) throw Error("network offline");
          }
          return snapshot;
        },
      };
      const network = new Network(host);
      const entry = {
        name: "hub",
        url: "https://hub.example/graphql/r",
        state: { failureCount: 0 },
        collectionId: "drive.main.id",
      };
      network.entries.set(entry.name, entry);
      const old = network.exchange(entry);
      await started.promise;
      state++;
      const tick = network.exchange(entry);
      const fresh = Array.from({ length: 4 }, () =>
        network.op("triggerPull", ["hub"]),
      );
      const stop = network.stop();
      assert.deepEqual(received, [1]);
      gate.resolve();
      for (const promise of [old, tick]) {
        if (fail) await assert.rejects(promise, /network offline/);
        else assert.equal(await promise, 1);
      }
      await stop;
      assert.deepEqual(received, [1, 2]);
      assert.equal(network.active.size, 0);
      assert.equal(network.queued.size, 0);
      assert.deepEqual(await Promise.all(fresh), [2, 2, 2, 2]);
    },
  );
}

test("a delayed endpoint decision cannot renew an expired session", async () => {
  const check = Promise.withResolvers();
  const started = Promise.withResolvers();
  let sent = 0;
  const host = {
    info: { validUntil: Date.now() / 1000 + 300 },
    authorize: ReactorHost.prototype.authorize,
    options: {
      allowRemote: async (url) => {
        started.resolve(url.href);
        return check.promise;
      },
    },
    publish() {},
    async call() {
      sent++;
    },
  };
  const network = new Network(host);
  const entry = {
    name: "hub",
    url: "https://hub.example/graphql/r",
    state: { failureCount: 0 },
    collectionId: "drive.main.id",
  };
  network.entries.set(entry.name, entry);
  const pending = network.exchange(entry);
  assert.equal(await started.promise, entry.url);
  host.info.validUntil = 1;
  check.resolve(true);
  await assert.rejects(pending, /SessionExpiredError/);
  assert.equal(sent, 0);
  assert.equal(network.active.size, 0);
  assert.equal(entry.state.receivingPages, false);
  await network.stop();
});

test("a retired remote cannot request a credential under a reused name", async () => {
  let checked = 0;
  const host = {
    options: {
      allowRemote() {
        checked++;
        return true;
      },
      bearer() {
        throw new Error("unexpected credential request");
      },
    },
    authorize: ReactorHost.prototype.authorize,
    publish() {},
    call() {
      throw new Error("unexpected network call");
    },
  };
  const network = new Network(host);
  const retired = {
    name: "hub",
    id: "old",
    url: "https://hub.example/graphql/r",
    collectionId: "drive.main.id",
    state: { failureCount: 0 },
  };
  await assert.rejects(network.exchange(retired), /RemoteNotFoundError/);
  network.entries.set("hub", { ...retired, id: "new" });
  await assert.rejects(network.exchange(retired), /RemoteNotFoundError/);
  assert.equal(checked, 0);
  assert.equal(network.active.size, 0);
  await network.stop();
});

for (const step of ["allowRemote", "bearer"]) {
  for (const change of ["remove", "rebind", "expire", "replace"]) {
    test(
      "a pending " + step + " decision cannot outlive " + change,
      async () => {
        const started = Promise.withResolvers();
        const decision = Promise.withResolvers();
        const events = [];
        const host = new ReactorHost({
          autoSync: false,
          user: { address: "0x0a" },
          [step]: async () => {
            started.resolve();
            return decision.promise;
          },
        });
        host.call = async (_, method) => events.push(method);
        host.journal = { db: { async query() {} } };
        const entry = {
          name: "hub",
          id: "original",
          url: "https://hub.example/gql",
          collectionId: "drive.main.moon",
          boundAddress: "0x0A",
          state: { failureCount: 0 },
        };
        const { network } = host;
        network.entries.set(entry.name, entry);
        const attempt = network.exchange(entry);
        await started.promise;
        let removed;
        if (change === "remove") {
          removed = network.op("remove", [entry.name]);
          await assert.rejects(network.exchange(entry), /RemoteNotFoundError/);
        }
        if (change === "expire") host.info = { validUntil: 1 };
        if (change === "rebind")
          await network.op("bindRemote", [entry.name, null]);
        if (change === "replace")
          network.entries.set(entry.name, { ...entry, id: "other" });
        decision.resolve(step === "allowRemote" ? true : "private");
        await assert.rejects(
          attempt,
          change === "rebind"
            ? /IdentityMismatch/
            : change === "expire"
              ? /SessionExpiredError/
              : /RemoteNotFoundError/,
        );
        await removed;
        assert.deepEqual(events, change === "remove" ? ["sync.remove"] : []);
        assert.equal(network.active.size, 0);
        assert.equal(network.queued.size, 0);
        await network.stop();
      },
    );
  }
}

test("concurrent tabs cannot register a remote name or channel twice", async (t) => {
  const started = Promise.withResolvers();
  const approval = Promise.withResolvers();
  const host = new ReactorHost({
    autoSync: false,
    allowRemote() {
      started.resolve();
      return approval.promise;
    },
  });
  const calls = [];
  host.call = async (_, method, args) => calls.push([method, args[0].id]);
  let persisted;
  host.journal = {
    db: {
      async query(_, args) {
        persisted = JSON.parse(args[0]);
      },
    },
  };
  const client = () => {
    const { port1, port2 } = new MessageChannel();
    const disconnect = host.connect(port2);
    t.after(() => {
      disconnect();
      port1.close();
    });
    const connection = [...host.clients].at(-1);
    connection.ready = true;
    return (name, id) =>
      new Promise((resolve) => {
        const messageId = crypto.randomUUID();
        function receive(message) {
          if (message.id !== messageId) return;
          port1.off("message", receive);
          resolve(message);
        }
        port1.on("message", receive);
        connection.message({
          k: "sync-op",
          id: messageId,
          method: "add",
          args: [
            name,
            "drive.main.moon",
            { parameters: { url: "https://example.test/graphql/r" } },
            null,
            {},
            id,
          ],
        });
      });
  };
  const a = client(),
    b = client();
  const first = a("hub", "channel");
  await started.promise;
  const second = b("hub", "other");
  approval.resolve(true);
  assert.equal((await first).k, "res");
  assert.match((await second).error.message, /Duplicate remote/);
  assert.match((await b("other", "channel")).error.message, /Duplicate remote/);
  assert.match(
    (await b("channel", "aliased")).error.message,
    /Duplicate remote/,
  );
  assert.deepEqual(calls, [["sync.register", "channel"]]);
  assert.deepEqual(
    persisted.map((item) => item.id),
    ["channel"],
  );
  await host.network.stop();
});

test("a restored channel syncs at open and on reconnect without a timer tick", async () => {
  const saved = {
    name: "hub",
    id: "from-disk",
    collectionId: "drive.main.shelf",
    url: "https://hub.example/graphql/r",
  };
  for (const autoSync of [true, false]) {
    const host = new ReactorHost({ autoSync, interval: 3_600_000 });
    const events = [];
    host.journal = {
      async settings(key) {
        assert.equal(key, "remotes");
        return JSON.stringify([saved]);
      },
    };
    host.call = async (_, method, args) => {
      if (method === "sync.exchange") {
        events.push(args[0].id);
        if (events.length === 1) throw Error("offline");
      }
      return {};
    };
    const { network } = host;
    try {
      await network.open();
      await Promise.allSettled([...network.active.values()]);
      assert.deepEqual(events, autoSync ? ["from-disk"] : []);
      if (autoSync) assert.equal(network.lookup("hub").state.failureCount, 1);
      network.refresh();
      await Promise.all([...network.active.values()]);
      assert.deepEqual(events, autoSync ? ["from-disk", "from-disk"] : []);
      if (autoSync)
        assert.equal(network.lookup("hub").state.state, "connected");
      host.locked = true;
      network.refresh();
      assert.equal(network.active.size, 0);
    } finally {
      await network.stop();
    }
    host.locked = false;
    network.refresh();
    assert.equal(network.active.size, 0);
  }
});

test("only saved remotes get restore negotiation, until the first successful exchange", async () => {
  const flags = [];
  const events = [];
  const host = {
    journal: {
      settings: async () =>
        JSON.stringify([
          {
            name: "office",
            id: "old",
            url: "https://hub.example/graphql/r",
            collectionId: "drive.main.id",
          },
        ]),
    },
    options: { autoSync: false },
    authorize: ReactorHost.prototype.authorize,
    publish(_, { eventType, event }) {
      if (eventType === 20005)
        events.push({ ...event, snapshot: event.snapshot.state });
    },
    async call(id, method, args) {
      if (method === "sync.details" || method === "sync.register") return {};
      assert.equal(method, "sync.exchange");
      flags.push(args[2]);
      if (flags.length === 1) throw Error("offline");
      return {};
    },
  };
  const network = new Network(host);
  await network.open();
  await assert.rejects(network.op("triggerPull", ["office"]), /offline/);
  await network.op("triggerPull", ["office"]);
  await network.op("triggerPull", ["office"]);
  assert.deepEqual(flags, [true, true, false]);
  const connected = {
    remoteName: "office",
    remoteId: "old",
    previous: "connected",
    current: "connected",
    snapshot: "connected",
  };
  // The last exchange changed nothing that a tab shows.
  assert.deepEqual(
    events.map(({ current }) => current),
    ["disconnected", "connected"],
  );
  assert.deepEqual(events.at(-1), connected);
  await network.stop();
});

test("tabs follow the sync status of each document", async () => {
  let known = { a: "OUTGOING", b: "SYNCED" };
  let checks = 0;
  const all = [];
  const host = {
    options: { autoSync: false },
    instance: {},
    publish: (_, message) => all.push(message),
    async call(_, method, [ids]) {
      assert.equal(method, "sync.statuses");
      assert.deepEqual(ids, ["hub-id"]);
      checks++;
      return known;
    },
  };
  const network = new Network(host);
  network.entries.set("hub", { id: "hub-id", name: "hub" });
  const statuses = (messages) =>
    messages
      .splice(0)
      .filter((m) => m.eventType === 90001)
      .map(({ k, event }) => [k, event.documentId, event.status]);
  const settled = async () => {
    while (network.checking) await new Promise((r) => setTimeout(r, 5));
    return statuses(all);
  };
  network.schedule();
  assert.deepEqual(await settled(), [
    ["bus-event", "a", "OUTGOING"],
    ["bus-event", "b", "SYNCED"],
  ]);
  // A tab that opens later gets every status, and the others get nothing.
  const tab = [];
  network.introduce({ post: (message) => tab.push(message) });
  assert.deepEqual(statuses(tab), [
    ["bus-event", "a", "OUTGOING"],
    ["bus-event", "b", "SYNCED"],
  ]);
  assert.deepEqual(await settled(), []);

  checks = 0;
  known = { a: "SYNCED", b: "SYNCED", c: "ERROR" };
  for (let n = 0; n < 1000; n++) network.track();
  assert.deepEqual(await settled(), [
    ["bus-event", "a", "SYNCED"],
    ["bus-event", "c", "ERROR"],
  ]);
  assert(checks <= 2, checks + " checks for one burst of changes");

  network.entries.clear();
  network.changed();
  assert.deepEqual(await settled(), [
    ["bus-event", "a", "SYNCED"],
    ["bus-event", "b", "SYNCED"],
    ["bus-event", "c", "SYNCED"],
  ]);
  network.introduce({ post: (message) => tab.push(message) });
  assert.deepEqual(statuses(tab), []);
});

test("a site syncs with its own server and the ones of its settings", () => {
  const may = (settings, url) =>
    remotePolicy("https://site.example", settings)(new URL(url));
  const connect = {
    drives: {
      defaultDrives: [
        { url: "https://drives.example/d/one" },
        { url: "${origin}/d/two" },
      ],
      allowedOrigins: ["https://hub.example:8443/"],
    },
    instance: { remoteBackends: [{ url: "https://team.example/d/x" }] },
  };
  for (const host of ["site", "drives", "team", "hub"]) {
    const port = host === "hub" ? ":8443" : "";
    assert(may({ connect }, `https://${host}.example${port}/graphql/r`));
  }
  assert.throws(() => may({ connect }, "https://hub.example/graphql/r"), {
    message:
      "RemoteDenied: this site does not sync with https://hub.example. Its setting connect.drives.allowedOrigins can permit it",
  });
  assert.throws(() => may({}, "http://site.example/graphql/r"), /RemoteDenied/);
  const drives = { allowedOrigins: ["*"] };
  assert(may({ connect: { drives } }, "http://any.example/graphql/r"));
});

// The worker with a scripted server. `answer` gets the method of each request.
function connected(t, answer, options = {}, saved = []) {
  const host = new ReactorHost(options);
  t.after(() => host.network.stop());
  let remotes = JSON.stringify(saved);
  const sent = [];
  host.call = async (_, method, args) => {
    if (method === "sync.statuses") return answer("statuses", ...args);
    if (method === "sync.details") return answer("details", ...args) ?? {};
    if (!/^sync\.(greet|exchange)$/.test(method)) return {};
    sent.push(method.slice(5));
    return (await answer(method.slice(5), ...args)) ?? {};
  };
  host.journal = {
    settings: async () => remotes,
    db: { query: async (_, [body]) => (remotes = body) },
  };
  const add = (name, more) => {
    const { url = "https://hub.example/graphql/r", options } = more ?? {};
    const args = [name, "drive.main.shelf", { parameters: { url } }];
    return new Promise((resolve, reject) => {
      const port = Object.assign(new EventTarget(), {
        postMessage({ k, value, error }) {
          if (k === "res") resolve(value);
          else if (k === "err") reject(Error(error.message));
        },
        start() {},
      });
      const connection = new Connection(host, port);
      connection.ready = true;
      const id = crypto.randomUUID();
      args.push(null, options);
      connection.message({ k: "sync-op", id, method: "add", args });
    });
  };
  const { network } = host;
  return { host, network, sent, add, stored: () => JSON.parse(remotes) };
}
// The part of IndexedDB that the list of the waiting drives needs.
function memoryDatabase(t) {
  const lists = new Map();
  const request = (result) => {
    const request = { result };
    queueMicrotask(() => request.onsuccess());
    return request;
  };
  const table = {
    get: (key) => request(lists.get(key)),
    put: (value, key) => request(lists.set(key, value)),
    delete: (key) => request(lists.delete(key)),
  };
  const transaction = () => ({ objectStore: () => table });
  const earlier = globalThis.indexedDB;
  globalThis.indexedDB = { open: () => request({ transaction, close() {} }) };
  t.after(() => (globalThis.indexedDB = earlier));
  return () => [...lists.values()].flat();
}
const answered = (status, code, text = "no") =>
  Object.assign(Error(code ? `${code}: ${text}` : text), { status, code });

test("only a refused account asks the user to sign in", async (t) => {
  for (const [error, state, requiresAuth] of [
    [answered(200, "FORBIDDEN", "Forbidden: insufficient …"), "error", true],
    [answered(200, "UNAUTHENTICATED"), "error", true],
    [answered(401), "error", true],
    [answered(403), "error", true],
    [answered(401, "AuthTimestampNotMonotonic"), "error", true],
    [answered(200, "AuthTimestampNotMonotonic"), "error", false],
    [answered(404), "error", false],
    [answered(502), "disconnected", false],
    [answered(429), "disconnected", false],
    [Error("browser peer request failed: authority"), "disconnected", false],
  ]) {
    const { network, host } = connected(t, () => Promise.reject(error), {
      autoSync: false,
    });
    const id = "hub";
    const collectionId = "drive.main.shelf";
    const entry = { name: id, id, collectionId, url: "https://hub.example/" };
    network.entries.set(id, { ...entry, state: { failureCount: 0 } });
    await assert.rejects(network.op("triggerPull", [id]));
    const [{ connectionState }] = network.list();
    assert.equal(connectionState.state, state, error.message);
    assert.equal(connectionState.requiresAuth, requiresAuth, error.message);
    assert.equal(host.accepted.size, 0);
  }
});

test("a refused drive that needs an account stays, and any other goes", async (t) => {
  let error = answered(200, "FORBIDDEN", "Forbidden: insufficient permissions");
  const answer = () => (error ? Promise.reject(error) : {});
  const { network, add, sent, stored } = connected(t, answer);
  const names = () => stored().map(({ name }) => name);
  const refused = {
    message:
      "RemoteAccessError: https://hub.example refused this drive (Forbidden: insufficient permissions)",
  };
  await assert.rejects(add("private"), refused);
  const [{ connectionState }] = network.list();
  assert.equal(connectionState.state, "error");
  assert.equal(connectionState.requiresAuth, true);
  assert.deepEqual(names(), ["private"]);
  // Another try before the sign-in gets the same answer.
  await assert.rejects(add("private"), refused);
  assert.deepEqual(names(), ["private"]);

  error = answered(404, undefined, "GraphQL HTTP 404 Not Found");
  const other = { url: "https://hub.example/other" };
  await assert.rejects(
    add("lost", other),
    /^Error: RemoteRefusedError: https:\/\/hub\.example refused .*404/,
  );
  assert.deepEqual(names(), ["private"]);

  // The user signed in and adds the drive again.
  error = undefined;
  sent.length = 0;
  await add("private");
  await Promise.all(network.active.values());
  assert.deepEqual(sent, ["greet", "exchange"]);
  assert.equal(network.list()[0].connectionState.requiresAuth, false);
  assert.deepEqual(names(), ["private"]);
});

test("a refused drive is tried at the next start and after a sign-in, until it is removed", async (t) => {
  let error = answered(401);
  const saved = {
    name: "private",
    id: "private",
    collectionId: "drive.main.shelf",
    url: "https://hub.example/graphql/r",
  };
  const answer = (method) =>
    error && method === "exchange" ? Promise.reject(error) : {};
  const { network, stored } = connected(t, answer, {}, [saved]);
  const settled = () => Promise.allSettled(network.active.values());
  const state = () => network.list()[0].connectionState.state;
  await network.open();
  await settled();
  assert.equal(state(), "error");
  // A sign-in starts the network again.
  error = undefined;
  await network.stop();
  network.schedule();
  await settled();
  assert.equal(state(), "connected");

  error = answered(401);
  await assert.rejects(network.op("triggerPull", ["private"]));
  assert.equal(state(), "error");
  await network.op("remove", ["private"]);
  assert.deepEqual(network.list(), []);
  assert.deepEqual(stored(), []);
});

test("the drive of a guest waits for the sign-in, also when its server first was away", async (t) => {
  const kept = memoryDatabase(t);
  let error = Error("browser peer request failed");
  const answer = (method) =>
    error && ["greet", "exchange"].includes(method)
      ? Promise.reject(error)
      : {};
  const { host, network, add } = connected(t, answer);
  await add("private");
  host.wallet = { partitioned: true };
  assert.deepEqual(kept(), []);
  error = answered(401);
  for (let n = 0; n < 2; n++)
    await assert.rejects(network.op("triggerPull", ["private"]));
  assert.deepEqual(
    kept().map(({ name }) => name),
    ["private"],
  );
  await network.op("remove", ["private"]);
  assert.deepEqual(kept(), []);
});

test("an exchange that the worker stops is no failure of its server", async (t) => {
  let error = Error("ExchangeStopped");
  const { network, add } = connected(t, (method) =>
    error && method === "exchange" ? Promise.reject(error) : {},
  );
  await add("team");
  await Promise.allSettled(network.active.values());
  const status = () => {
    const [{ connectionState }] = network.list();
    return [connectionState.state, connectionState.failureCount];
  };
  assert.deepEqual(status(), ["connected", 0]);
  // The first download did not end.
  assert.equal(network.list()[0].connectionState.receivingPages, true);
  error = undefined;
  await network.op("triggerPull", ["team"]);
  assert.deepEqual(status(), ["connected", 0]);
  assert.equal(network.list()[0].connectionState.receivingPages, false);
});

// As `isInitialSyncInFlight` of Connect, which decides whether a link waits.
const firstDownload = ({ state, ...status }) =>
  state === "connected"
    ? status.receivingPages
    : state === "connecting" &&
      (status.receivingPages || !status.lastSuccessUtcMs);

test("a tab knows that the first download runs, and an idle remote is quiet", async (t) => {
  const pages = Promise.withResolvers();
  t.after(pages.resolve);
  const started = Promise.withResolvers();
  const { host, network, add, sent } = connected(t, (method) => {
    if (method !== "exchange") return {};
    started.resolve();
    return pages.promise;
  });
  const seen = [];
  let events = 0;
  host.publish = (_, { eventType, event }) => {
    if (eventType === 90001) return;
    events++;
    const states =
      eventType === 20005
        ? [event.snapshot]
        : event.remotes.map(({ connectionState }) => connectionState);
    seen.push(...states.map(firstDownload));
  };
  await add("team");
  await started.promise;
  assert.deepEqual(sent, ["greet", "exchange"]);
  assert(seen.length >= 2);
  assert(seen.every(Boolean), String(seen));
  pages.resolve();
  await Promise.all(network.active.values());
  assert.equal(seen.at(-1), false);
  assert.equal(seen.filter((waits) => !waits).length, 1);

  events = 0;
  for (let n = 0; n < 3; n++) await network.op("triggerPull", ["team"]);
  assert.equal(events, 0);
});

test("each part of a long download has a new token", async (t) => {
  const steps = [
    {},
    { paused: true, pushFailures: 2 },
    { paused: true, pushFailures: 0 },
    {},
  ];
  const tokens = [];
  const states = [];
  let given = 0;
  const { host, network, add, sent } = connected(t, (method, _, token) => {
    if (method === "details") return { info: {} };
    if (method === "statuses") return {};
    if (method === "exchange") {
      tokens.push(token);
      const { state } = network.entries.get("team");
      states.push([
        state.receivingPages,
        state.pushFailureCount,
        state.failureCount,
        state.requiresAuth,
      ]);
    }
    return steps.shift();
  });
  host.options.bearer = async () => `token ${++given}`;
  // The test starts the exchange, not a timer.
  network.begin = () => {};
  await add("team");
  sent.length = 0;
  given = 0;
  // An earlier exchange failed.
  const { state } = network.entries.get("team");
  Object.assign(state, { failureCount: 3, requiresAuth: true });
  await network.op("triggerPull", ["team"]);
  assert.deepEqual(sent, ["exchange", "exchange", "exchange"]);
  assert.deepEqual(tokens, ["token 1", "token 2", "token 3"]);
  assert.deepEqual(states, [
    [true, 0, 3, true],
    [true, 2, 0, false],
    [true, 0, 0, false],
  ]);
  assert.equal(state.state, "connected");
  assert.equal(state.receivingPages, false);
});

test("a first download that is interrupted is still the first one", async (t) => {
  let seen = 0;
  const away = Error("network error");
  const slow = Error("SyncTimeoutError");
  // What the server does with each request.
  const steps = [away, {}, away, away, {}, slow, {}];
  const { host, network, add, sent } = connected(t, (method) => {
    if (method === "details") return { info: { progress: { seen } } };
    if (method === "statuses") return {};
    const step = steps.shift();
    // A page came before the time of this exchange was over.
    if (step === slow) seen += 100;
    return step instanceof Error ? Promise.reject(step) : step;
  });
  const states = [];
  host.publish = (_, { eventType, event }) => {
    if (eventType === 20005)
      states.push([event.snapshot.state, firstDownload(event.snapshot)]);
  };
  // The test starts each exchange, not a timer.
  network.begin = () => {};
  const exchange = async (expected) => {
    sent.length = states.length = 0;
    await network.op("triggerPull", ["team"]).catch(() => {});
    assert.deepEqual([[...sent], [...states]], expected);
  };
  await add("team");
  assert.deepEqual(states, [["disconnected", false]]);
  const downloads = ["connected", true];
  const greeted = ["greet", "exchange"];
  await exchange([greeted, [downloads, ["disconnected", false]]]);
  await exchange([["greet"], [["disconnected", false]]]);
  await exchange([greeted, [downloads, downloads]]);
  await exchange([["exchange"], [["connected", false]]]);

  // Nothing came this time, and it is not the first download.
  steps.push(slow);
  seen -= 100;
  await exchange([["exchange"], [["disconnected", false]]]);
});

test("a server that is away holds up neither a new remote nor other calls", async (t) => {
  const gate = Promise.withResolvers();
  const { network, host, add, sent } = connected(t, (method) =>
    method === "greet" ? gate.promise : {},
  );
  const setTimer = globalThis.setTimeout;
  t.mock.method(globalThis, "setTimeout", (run, ms, ...args) =>
    setTimer(run, ms === 5000 ? 20 : ms, ...args),
  );
  network.schedule();
  const adding = add("away");
  while (!network.active.size) await new Promise((r) => setTimer(r, 1));
  // A queued call does not wait for the answer.
  await host.serial(async () => {});
  assert.equal(network.active.size, 1);
  await adding;
  assert.equal(network.list().length, 1);
  // The first exchange starts at once when the slow answer comes.
  network.host.options.interval = 3_600_000;
  gate.resolve();
  while (sent.length < 2) await new Promise((r) => setTimer(r, 5));
  assert.deepEqual(sent, ["greet", "exchange"]);
});

// Simulated time. The work between two timers runs in full.
function clock(t) {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"] });
  t.mock.method(performance, "now", () => Date.now());
  const settle = async () => {
    for (let n = 0; n < 5; n++) await new Promise(setImmediate);
  };
  return async (ms, step = 50) => {
    await settle();
    for (const end = Date.now() + ms; Date.now() < end; await settle())
      t.mock.timers.tick(step);
  };
}
// The times of the exchanges of each remote.
function polled(t, remotes, options) {
  const wait = clock(t);
  const times = Object.fromEntries(remotes.map(({ name }) => [name, []]));
  const server = { down: false, outgoing: false };
  const saved = remotes.map((remote) => ({
    id: remote.name,
    collectionId: "drive.main." + remote.name,
    url: "https://hub.example/graphql/r",
    ...remote,
  }));
  const answer = (method, entry) => {
    if (method === "statuses")
      return {
        held: server.held ?? "SYNCED",
        note: server.outgoing || "SYNCED",
      };
    if (method === "details") return {};
    times[entry.name].push(Date.now());
    if (server.down) throw Error("browser peer request failed");
    server.outgoing = false;
  };
  const { network, host } = connected(t, answer, options, saved);
  host.instance = {};
  // Clears the list, so that each step sees only its own exchanges.
  const during = async (ms, step) => {
    for (const list of Object.values(times)) list.length = 0;
    await wait(ms, step);
    return structuredClone(times);
  };
  return { network, server, during };
}

test("each remote is polled at its own interval", async (t) => {
  const { network, during } = polled(t, [
    { name: "fast", parameters: { pollIntervalMs: 1000 } },
    { name: "site" },
    { name: "slow", parameters: { pollIntervalMs: 20_000 } },
  ]);
  await network.open();
  const { fast, site, slow } = await during(58_900);
  assert.deepEqual([fast.length, site.length, slow.length], [59, 20, 3]);
});

test("a manual remote exchanges only on request and for an edit", async (t) => {
  const { network, server, during } = polled(t, [
    { name: "hub", options: { pollBehavior: "manual" } },
  ]);
  await network.open();
  network.refresh();
  assert.deepEqual((await during(60_000)).hub, []);
  await network.op("triggerPull", ["hub"]);
  assert.deepEqual((await during(60_000)).hub, []);
  // The second document waits for a repair, and its new edits do not.
  for (const status of ["OUTGOING", "ERROR"]) {
    server.outgoing = status;
    network.edited("note");
    assert.equal((await during(3100)).hub.length, 1);
    assert.deepEqual((await during(60_000)).hub, []);
  }
  // Another document changed, and one of the edits cannot leave.
  server.held = "OUTGOING";
  network.edited("other");
  assert.deepEqual((await during(60_000)).hub, []);

  // The edit is still sent when the first try fails.
  server.down = true;
  server.outgoing = "OUTGOING";
  network.edited("note");
  assert.equal((await during(3100)).hub.length, 1);
  server.down = false;
  assert.equal((await during(60_000)).hub.length, 1);
});

test("the delay grows with each failure and starts again when there is a reason", async (t) => {
  const { network, server, during } = polled(t, [{ name: "hub" }]);
  await network.open();
  await during(1000);
  server.down = true;
  const { hub } = await during(1_500_000);
  const delays = hub.slice(1).map((time, n) => time - hub[n]);
  assert(delays.length > 10);
  for (const [n, delay] of delays.entries()) {
    const longest = Math.min(300_000, 1000 * 2 ** n);
    assert(delay >= longest / 2 && delay <= longest + 50, `${n}: ${delay}`);
  }
  // Many clients that fail together do not come back together.
  assert(new Set(delays.slice(-4)).size > 1);

  const quick = (times) => times.length >= 2 && times[1] - times[0] <= 1050;
  network.refresh();
  assert(quick((await during(4000)).hub), "online again");
  await during(600_000, 1000);
  // A retry that is due within 3 s takes the edit along and starts no new
  // delay. Right after a retry, the next one is far away.
  while (!(await during(1000, 1000)).hub.length);
  server.outgoing = "OUTGOING";
  network.edited("note");
  assert(quick((await during(5000)).hub), "a new edit");
  await during(600_000, 1000);
  server.held = "OUTGOING";
  let tries = 0;
  for (let n = 0; n < 50; n++) {
    network.edited("other");
    tries += (await during(6000, 500)).hub.length;
  }
  assert(tries <= 3, `${tries} tries in 300 s after unrelated changes`);
  server.down = false;
  await during(300_000, 1000);
  assert.equal((await during(30_000)).hub.length, 10);
  server.down = true;
  assert(quick((await during(5000)).hub), "after a success");
});

test("the delays of a remote and invalid settings", async (t) => {
  const parameters = { retryBaseDelayMs: 100, retryMaxDelayMs: 400 };
  const { network, server, during } = polled(t, [{ name: "hub", parameters }]);
  server.down = true;
  await network.open();
  assert((await during(10_000)).hub.length > 25);
  assert.deepEqual(network.list()[0].meta.channelConfig.parameters, {
    url: "https://hub.example/graphql/r",
    ...parameters,
  });
  const add = (parameters, options) =>
    network.op("add", [
      "other",
      "drive.main.other",
      { parameters: { url: "https://hub.example/graphql/r", ...parameters } },
      null,
      options,
    ]);
  for (const name of [...Object.keys(parameters), "pollIntervalMs"])
    for (const value of ["5", -1, NaN])
      await assert.rejects(add({ [name]: value }), RegExp(`"${name}" param`));
  await assert.rejects(add({}, { pollBehavior: "never" }), /"pollBehavior"/);
  for (const value of [0, 60_001])
    await assert.rejects(add({ requestTimeoutMs: value }), /between 1 and/);
  for (const since of [5, "", "yesterday", "2026-13-41T00:00:00Z"])
    await assert.rejects(
      add({}, { sinceTimestampUtcMs: since }),
      /"sinceTimestampUtcMs"/,
    );
  const refused = (name) =>
    RegExp(`^Error: UnsupportedRemoteOption: .*"${name}"`);
  for (const name of ["maxQueueDepth", "backpressureCheckIntervalMs", "color"])
    await assert.rejects(add({ [name]: 7 }), refused(name));
  await assert.rejects(add({}, { persistence: "session" }), /persistence.*dur/);
  await assert.rejects(
    add({}, { boundAddress: "0x1" }),
    refused("boundAddress"),
  );
  assert.equal(network.list().length, 1);
  // The defaults of TypeScript change nothing.
  await add(
    { maxQueueDepth: 100, backpressureCheckIntervalMs: 500 },
    { persistence: "durable", sinceTimestampUtcMs: "0", pollBehavior: null },
  );
  assert.equal(network.list().length, 2);
});

test("a stored remote with an unsupported option still opens", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const remote = (name, options) => ({ name, options });
  const { network } = polled(t, [
    remote("old", { persistence: "session" }),
    remote("new", { sinceTimestampUtcMs: "2026-01-31T00:00Z" }),
  ]);
  await network.open();
  assert.match(warn.mock.calls[0].arguments[0], /old.*persistence/);
  assert.deepEqual(
    network.list().map(({ meta }) => meta.options),
    [{}, { sinceTimestampUtcMs: "2026-01-31T00:00:00.000Z" }],
  );
});

test("the peers of an account limit only a signed-in user", async (t) => {
  const { host, network } = connected(t, () => ({}), {
    wallet: { resolve() {}, partitioned: true, peers: [] },
  });
  host.locked = false;
  const add = (name, url = "https://hub.example/graphql/r") =>
    network.op("add", [name, "drive.main.a", { parameters: { url } }]);
  await add("public");
  assert.equal(network.list().length, 1);
  host.user = { address: "0x0a" };
  await assert.rejects(
    add("private", "https://other.example/graphql/r"),
    /RemoteDenied: this site does not send your account .*rustRenown/,
  );
});
test("a failed change names the number of its operations", async () => {
  const letter = { jobId: "job", error: "refused", operationCount: 3 };
  const network = new Network({
    options: {},
    call: async () => ({ deadLetters: [letter] }),
  });
  network.entries.set("hub", {
    name: "hub",
    collectionId: "drive.main.id",
    state: {},
  });
  const { results } = await network.op("deadLetters.list", ["hub"]);
  assert.equal(results[0].operations.length, 3);
});

test("an idle remote sends no events, and the inspector knows its last exchange", async (t) => {
  let down = false;
  let sent = 0;
  let checks = 0;
  const progress = { processed: 4, seen: 4, acknowledged: 2, emitted: 2 };
  const info = { progress, staged: 0, pending: 0, failed: 0 };
  let manifest = { revision: "1" };
  const { host, network, add } = connected(t, (method) => {
    // The peer names itself in each exchange.
    const peer = { receivedAtUtcMs: ++sent, manifest };
    if (method === "details") return { info, peer };
    if (method === "statuses") {
      checks++;
      return { note: info.pending ? "OUTGOING" : "SYNCED" };
    }
    if (down) throw Error("browser peer request failed");
  });
  host.instance = {};
  const events = [];
  host.publish = (_, { eventType }) => events.push(eventType);
  // The test starts each exchange, not a timer.
  network.begin = () => {};
  network.opened = true;
  const settled = async () => {
    while (network.checking) await new Promise((r) => setTimeout(r, 5));
    return events.splice(0);
  };
  const exchange = () => network.op("triggerPull", ["team"]).catch(() => {});
  await add("team");
  assert(await settled());
  checks = 0;
  t.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  for (let n = 0; n < 10; n++) {
    t.mock.timers.tick(3000);
    await exchange();
  }
  // The first of them ends the first download.
  assert.deepEqual(await settled(), [20005]);
  assert(checks <= 1, checks + " checks of the statuses");
  const [{ connection }] = await network.op("inspect.remotes", []);
  assert.equal(connection.snapshot.lastSuccessUtcMs, Date.now());

  down = true;
  await exchange();
  assert.deepEqual(await settled(), [20005]);
  down = false;
  await exchange();
  assert.deepEqual(await settled(), [20005]);
  await exchange();
  assert.deepEqual(await settled(), []);

  // The server confirmed an edit, or has it no more.
  info.pending = 1;
  await exchange();
  assert.deepEqual(await settled(), [90001]);
  manifest = { revision: "2" };
  await exchange();
  assert.deepEqual(await settled(), [20005, 90002]);
});

test("a server that never answers stops neither other remotes nor a removal", async (t) => {
  const wait = clock(t);
  const calls = { silent: 0, hub: 0 };
  const silence = Promise.withResolvers();
  const saved = ["silent", "hub"].map((name) => ({
    name,
    id: name,
    collectionId: "drive.main." + name,
    url: `https://${name}.example/graphql/r`,
  }));
  const { network, host } = connected(
    t,
    (method, { name } = {}) => {
      if (method !== "exchange") return {};
      calls[name]++;
      if (name === "silent") return silence.promise;
    },
    {},
    saved,
  );
  const ended = [];
  host.instance = {
    async call(_, method, args) {
      assert.equal(method, "sync.abort");
      ended.push(...JSON.parse(args));
      silence.reject(Error("ExchangeStopped"));
    },
  };
  await network.open();
  await wait(29_000);
  assert.deepEqual(calls, { silent: 1, hub: 10 });
  await network.op("remove", ["silent"]);
  assert.deepEqual(ended, ["silent"]);
  assert.deepEqual(
    network.list().map(({ meta }) => meta.name),
    ["hub"],
  );
});

test("a tab sees that the server has an older copy", async (t) => {
  const notice = "OlderCopyError: the server has an older copy";
  // What the server does with each request.
  const steps = [{}, { notice }, { notice }, {}];
  const { host, network, add } = connected(t, (method) => {
    if (method === "details") return { info: {} };
    if (method === "statuses") return {};
    return steps.shift();
  });
  const seen = [];
  host.publish = (_, { eventType, event }) => {
    if (eventType !== 20005) return;
    const { state, lastError, failureCount } = event.snapshot;
    seen.push([state, lastError, failureCount]);
  };
  // The test starts each exchange, not a timer.
  network.begin = () => {};
  await add("team");
  for (const expected of [
    [["error", notice, 0]],
    [],
    [["connected", null, 0]],
  ]) {
    seen.length = 0;
    await network.op("triggerPull", ["team"]);
    assert.deepEqual(seen, expected);
  }
});
