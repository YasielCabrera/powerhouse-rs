import { test } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { attachProfile } from "../js/profile.mjs";

// WebKit reports a worker that it canceled before the page of a user who
// leaves is gone. The page must not show an error in that moment.
test("a worker that fails is an error only for a page that stays", async () => {
  const worker = { postMessage() {} };
  const port = { postMessage() {}, close() {} };
  const attached = attachProfile({ owner: { port }, worker, namespace: "a" });
  const outcome = attached.then(
    () => "attached",
    (error) => error.message,
  );
  worker.onerror({ message: "Load failed" });
  assert.equal(await Promise.race([outcome, delay(100, "waits")]), "waits");
  assert.equal(await outcome, "Profile worker failed to start: Load failed");
});
