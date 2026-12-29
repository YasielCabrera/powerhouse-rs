import { test } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { ReactorHost } from "../js/host.mjs";
import { attachProfile, ProfilePorts } from "../js/profile.mjs";

// WebKit reports a worker that it canceled before the page of a user who
// leaves is gone. The page must not show an error in that moment.
test("a worker that fails is an error only for a page that stays", async () => {
  for (const failed of ["worker", "owner"]) {
    const worker = { postMessage() {} };
    const owner = { port: { postMessage() {}, close() {} } };
    const attached = attachProfile({ owner, worker, namespace: "a" });
    const outcome = attached.then(
      () => "attached",
      (error) => error.message,
    );
    ({ worker, owner })[failed].onerror({ message: "Load failed" });
    assert.equal(await Promise.race([outcome, delay(100, "waits")]), "waits");
    assert.equal(await outcome, "Profile worker failed to start: Load failed");
  }
});

// The connection of the site can change while a page opens its port. That event
// is not an answer to the page.
test("an event of the network does not refuse a profile", async (t) => {
  const profiles = new ProfilePorts();
  const host = new ReactorHost({
    WorkerReactor: {},
    autoSync: false,
    namespace: "a",
    profiles,
  });
  const { port1, port2 } = new MessageChannel();
  const { addEventListener } = globalThis;
  globalThis.addEventListener = () => {};
  const disconnect = host.connect(port2);
  t.after(() => {
    globalThis.addEventListener = addEventListener;
    disconnect();
    profiles.close();
    port1.close();
  });
  host.network.changed();
  await attachProfile({
    owner: { port: port1 },
    worker: { postMessage() {} },
    namespace: "a",
    timeout: 1000,
  });
  assert.equal(profiles.providers.size, 1);
});
