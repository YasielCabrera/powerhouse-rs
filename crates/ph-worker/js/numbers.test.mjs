import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { compare } from "./numbers.mjs";

const { compressedBytes, rowsWritten } = JSON.parse(
  readFileSync(new URL("../numbers.json", import.meta.url), "utf8"),
);

test("the module may grow by 10 %, and the rows by 20 %", () => {
  compare("compressedBytes", compressedBytes * 1.09);
  assert.throws(
    () => compare("compressedBytes", compressedBytes * 1.11),
    /numbers.json/,
  );
  compare("rowsWritten", rowsWritten * 1.1);
  assert.throws(
    () => compare("rowsWritten", rowsWritten * 1.25),
    /numbers.json/,
  );
  assert.throws(() => compare("rowsWritten", NaN), /numbers.json/);
});
