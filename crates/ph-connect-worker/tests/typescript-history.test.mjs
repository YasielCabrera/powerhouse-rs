// The import of a TypeScript store reads the whole history of each document.
import { test } from "node:test";
import assert from "node:assert/strict";
import { branchesOf } from "../js/typescript-history.mjs";

const grouped = async (rows) => {
  const branches = await branchesOf({ query: async () => rows }, "document");
  return [...branches].map(([branch, scopes]) => [branch, [...scopes]]);
};

test("operations keep their order in each scope of each branch", async () => {
  const row = (branch, scope, index) => ({ branch, scope, index });
  const draft = [row("draft", "global", 0)];
  const document = [row("main", "document", 0), row("main", "document", 1)];
  const global = [row("main", "global", 0), row("main", "global", 1)];
  assert.deepEqual(await grouped([...draft, ...document, ...global]), [
    ["draft", [["global", draft]]],
    [
      "main",
      [
        ["document", document],
        ["global", global],
      ],
    ],
  ]);
});

// A copy of the list for each operation needs about nine seconds here, and one list
// needs a few milliseconds.
test("a long history takes no longer for each operation", async () => {
  const rows = Array.from({ length: 100_000 }, (_, index) => {
    return { branch: "main", scope: "global", index };
  });
  const start = performance.now();
  const [[, [[, operations]]]] = await grouped(rows);
  const took = performance.now() - start;
  assert.equal(operations.length, rows.length);
  assert(took < 1000, `${Math.round(took)} ms`);
});
