import { test } from "node:test";
import assert from "node:assert/strict";
import { ReactorHost } from "../js/host.mjs";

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
