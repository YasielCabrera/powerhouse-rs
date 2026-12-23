import { test } from "node:test";
import assert from "node:assert/strict";
import { Network } from "../js/network.mjs";
import { ReactorHost } from "../js/host.mjs";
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
        broadcast() {},
        async call(id, method) {
          if (method === "sync.details") return {};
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
    broadcast() {},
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
    broadcast() {},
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
    broadcast() {},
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
  await network.stop();
});

test("tabs follow the sync status of each document", async () => {
  let known = { a: "OUTGOING", b: "SYNCED" };
  let checks = 0;
  const all = [];
  const host = {
    options: { autoSync: false },
    instance: {},
    broadcast: (message) => all.push(message),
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
