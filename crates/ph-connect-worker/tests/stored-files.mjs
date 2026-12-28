// Many attached files in one profile. Their bytes are in a database of their
// own, so the memory of the worker and the time to open do not grow with them.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { browserName, launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
import { storedFiles } from "./storage.mjs";

const MIB = 1024 * 1024;
const FILES = 17;
const SIZE = 24 * MIB;
// This name of a profile accepts local files.
const PROFILE = "broker-files";
const server = createServer(serveFixtures);
server.listen(0, "127.0.0.1");
await once(server, "listening");
const origin = "http://127.0.0.1:" + server.address().port;
// A private window of Chromium has much less space than a profile on the disk.
const profile = mkdtempSync(join(tmpdir(), "ph-files-"));
const context = await launch(browserName, profile);
const [blank] = context.pages();
const limit = setTimeout(() => {
  console.error("The test of stored files did not finish in time");
  process.exit(1);
}, 480000);
let page;
const inMiB = (bytes) => Math.round(bytes / MIB);
const measure = () => page.evaluate(() => ask("test-measure", "test-measured"));
/** Opens the profile in a new worker. Returns the time. */
const open = async (more = "") => {
  // The worker ends with its last tab.
  for (const other of context.pages()) if (other !== blank) await other.close();
  page = await context.newPage();
  await page.goto(origin);
  await page.waitForFunction(() => typeof boot === "function");
  return page.evaluate(
    async ([name, more]) => {
      const started = performance.now();
      await boot(name, true, 4, "album", undefined, more);
      return Math.round(performance.now() - started);
    },
    [PROFILE, more],
  );
};
const attach = (album) =>
  page.evaluate(([id, size]) => globalThis.attach(id, size), [album, SIZE]);
const isIntact = async (album, { ref, hash }) =>
  assert.equal(
    await page.evaluate(([id, ref]) => digest(id, ref), [album, ref]),
    hash,
  );
/** The number of headers. Each one must have its bytes, and no other bytes. */
const held = async () => {
  const { held } = await page.evaluate(() =>
    session.request({
      k: "inspector-op",
      method: "attachments.info",
      args: [],
    }),
  );
  assert.equal((await storedFiles(page, PROFILE)).length, held);
  return held;
};
try {
  await open();
  const album = await page.evaluate(
    async () => (await client.createEmpty("lab/album", {})).header.id,
  );
  const emptyTime = await open();
  const empty = await measure();
  const files = [];
  for (let n = 0; n < FILES; n++) files.push(await attach(album));
  const time = await open();
  const full = await measure();
  assert.equal(await held(), FILES);
  assert.ok(full.reactor - empty.reactor < 8 * MIB, "The Reactor grew");
  assert.ok(full.database - empty.database < 16 * MIB, "The database grew");
  await isIntact(album, files[0]);
  await isIntact(album, files.at(-1));
  console.log(
    `PASS ${inMiB(FILES * SIZE)} MiB of attached files. The database needs ${inMiB(empty.database)} MiB of memory without them and ${inMiB(full.database)} MiB with them, the Reactor ${inMiB(empty.reactor)} and ${inMiB(full.reactor)} MiB, and the profile opens in ${emptyTime} and ${time} ms`,
  );

  // A file must leave some space for edits.
  await open("&free=" + (SIZE + 8 * MIB));
  await assert.rejects(attach(album), /AttachmentStorageFull/);
  await page.evaluate(() => client.createEmpty("lab/album", {}));
  // The browser can also refuse the write.
  await open("&full=bytes");
  await assert.rejects(attach(album), /AttachmentStorageFull/);
  await isIntact(album, files[1]);
  await open();
  files.push(await attach(album));
  await open();
  assert.equal(await held(), files.length);
  await isIntact(album, files[0]);
  console.log("PASS a full browser refuses a file and keeps the others");

  for (const table of ["bytes", "FILE_DATA"]) {
    await open("&hold-file=" + table);
    const stopped = page.evaluate(
      () =>
        new Promise((resolve) => {
          new BroadcastChannel("test-held").onmessage = () => resolve();
        }),
    );
    attach(album).catch(() => {});
    await stopped;
    await open();
    assert.equal(await held(), files.length);
  }
  console.log(
    "PASS a page that closes between the bytes and the header leaves none of them",
  );

  const EARLIER = 6;
  await page.evaluate(
    (files) => ask("test-earlier", "test-is-earlier", { files }),
    EARLIER,
  );
  // The first worker ends while it moves the files.
  await open();
  const rest = files.length - EARLIER;
  while ((await storedFiles(page, PROFILE)).length === rest)
    await page.waitForTimeout(10);
  assert.ok((await measure()).moving);
  await open();
  while ((await measure()).moving) await page.waitForTimeout(100);
  assert.equal(await held(), files.length);
  // The test took the first ones in this order.
  files.sort((a, b) => (a.hash < b.hash ? -1 : 1));
  for (const file of files.slice(0, EARLIER)) await isIntact(album, file);
  await open();
  const moved = await measure();
  assert.ok(moved.database - empty.database < 16 * MIB, "The database grew");
  console.log(
    `PASS ${EARLIER} files of an earlier release move out of the database, also when the page closes in between`,
  );

  await page.evaluate(() => session.admin("clearStorage"));
  await page.waitForFunction(() => reloads.includes("storage cleared"));
  assert.equal(await storedFiles(page, PROFILE), undefined);
  console.log("PASS Clear Storage removes the files");
} finally {
  clearTimeout(limit);
  await context.close();
  rmSync(profile, { recursive: true, force: true, maxRetries: 5 });
  server.closeAllConnections();
  server.close();
}
