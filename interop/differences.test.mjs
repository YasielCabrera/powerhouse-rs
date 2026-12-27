import assert from "node:assert/strict";
import { test } from "node:test";
import { allowed } from "./switchboards/differences.mjs";

test("only a documented difference lets a host skip a test", () => {
  allowed("node.dataDir");
  allowed("Other commands of `ph-rs` that open a data directory");
  for (const reason of [
    undefined,
    "node.nothing",
    "the",
    "It fails there sometimes",
  ])
    assert.throws(() => allowed(reason), Error, reason);
});
