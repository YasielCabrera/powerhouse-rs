import { test } from "node:test";
import assert from "node:assert/strict";
import { quiet } from "../js/quiet.mjs";

test("a page that still starts does not install its offline copy", async () => {
  let done = false;
  const waiting = quiet().then(() => (done = true));
  const end = performance.now() + 1500;
  while (performance.now() < end) {
    // The page works for 300 ms and then lets its timers run.
    for (const from = performance.now(); performance.now() - from < 300;);
    await new Promise((resolve) => setTimeout(resolve));
    assert(!done);
  }
  const from = performance.now();
  await waiting;
  assert(performance.now() - from > 700);
});
