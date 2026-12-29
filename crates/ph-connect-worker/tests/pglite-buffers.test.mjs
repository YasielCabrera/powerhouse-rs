import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { PGlite } from "@electric-sql/pglite";
import { smallBuffers } from "../js/pglite-buffers.mjs";

test("the installed PGlite starts with small buffers", async () => {
  const wasm = readFileSync(
    "node_modules/@electric-sql/pglite/dist/pglite.wasm",
  );
  const small = smallBuffers(wasm);
  assert.equal(small.length, wasm.length);
  const db = new PGlite({ wasmModule: await WebAssembly.compile(small) });
  const { rows } = await db.query("SHOW shared_buffers");
  assert.deepEqual(rows, [{ shared_buffers: "16MB" }]);
  await db.close();
});

test("the build stops at a PGlite that sets its buffers in another way", () => {
  const text = "shared_buffers=128MB";
  for (const wasm of ["shared_buffers=64MB", `${text}\0${text}`])
    assert.throws(() => smallBuffers(Buffer.from(wasm)), /exactly once/);
});
