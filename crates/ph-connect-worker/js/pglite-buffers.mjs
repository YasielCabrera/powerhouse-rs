import { copyFileSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const before = "shared_buffers=128MB";
const after = "shared_buffers=16MB".padEnd(before.length);
/** PostgreSQL keeps copies of its files in this buffer, because a disk is slow.
 * In a browser the files are already in the memory of the worker. PGlite 0.3.15
 * has the size in the arguments with which it starts PostgreSQL. They go before
 * the files with settings, and PGlite has no option for them, so this changes
 * them in the program. */
export function smallBuffers(wasm) {
  const at = wasm.indexOf(before);
  if (at < 0 || wasm.includes(before, at + 1))
    throw Error(
      `pglite.wasm must contain "${before}" exactly once. Look how this version of PGlite sets its buffers, and change pglite-buffers.mjs`,
    );
  const changed = Buffer.from(wasm);
  changed.write(after, at);
  return changed;
}
/** Put the files of PGlite into the folder of the browser builds. */
export function copyPglite(out) {
  const from = "node_modules/@electric-sql/pglite/dist";
  copyFileSync(join(from, "pglite.data"), join(out, "pglite.data"));
  const wasm = readFileSync(join(from, "pglite.wasm"));
  writeFileSync(join(out, "pglite.wasm"), smallBuffers(wasm));
}
