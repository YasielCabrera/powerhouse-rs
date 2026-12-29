// A history that is larger than one stored value can be. The profile of an
// earlier release, with one value for each file or with parts of 1 MiB, opens
// and changes to small parts, also when the page closes in the middle.
//
//   node history.mjs          # a few large edits
//   node history.mjs --small  # 300,000 small edits, for about ten minutes
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { browserName, launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
import {
  asEarlierRelease,
  largest,
  PARTS_OF_1_MIB,
  version,
  WHOLE_FILES,
} from "./storage.mjs";

const MIB = 1024 * 1024;
const SMALL_PARTS = 23;
const server = createServer(serveFixtures);
server.listen(0, "127.0.0.1");
await once(server, "listening");
// A private window of Chromium has much less space than a profile on the disk.
const profile = mkdtempSync(join(tmpdir(), "ph-history-"));
const context = await launch(browserName, profile);
const [blank] = context.pages();
const small = process.argv.includes("--small");
const limit = setTimeout(
  () => {
    console.error("The history test did not finish in time");
    process.exit(1);
  },
  small ? 3600000 : 480000,
);
try {
  const visit = async () => {
    // The worker ends with its last tab.
    for (const page of context.pages()) if (page !== blank) await page.close();
    const page = await context.newPage();
    await page.goto("http://127.0.0.1:" + server.address().port);
    await page.waitForFunction(() => typeof boot === "function");
    return page;
  };
  const open = async () => {
    const page = await visit();
    await page.evaluate(() => boot("history"));
    return page;
  };
  const edit = (page, id, goal, size = 0) =>
    page.evaluate(
      async ([id, goal, size]) => {
        if (size) goal += "\n";
        for (let n = 0; n < size; n++)
          goal += btoa(
            String.fromCharCode(
              ...crypto.getRandomValues(new Uint8Array(3072)),
            ),
          );
        const handle = await client.write.execute(id, "main", [
          Sprint.actions.setGoal({ goal }),
        ]);
        await handle.readable;
      },
      [id, goal, size],
    );
  const read = (page, id) =>
    page.evaluate(async (id) => {
      const document = await client.read.get(id);
      const goal = document.state.global.goal.split("\n")[0];
      return [document.header.revision.global, goal];
    }, id);

  // The memory of the Reactor follows the history that it keeps, and not the
  // text of the database pages that it read.
  const many = async () => {
    let page = await open();
    const id = await page.evaluate(
      async () =>
        (await client.createEmpty("lab/sprint", { name: "Plan" })).header.id,
    );
    let revision = 0;
    for (const edits of [100000, 300000]) {
      for (; revision < edits; revision += 4000)
        await page.evaluate(
          async ([id, from]) => {
            const goals = Array.from({ length: 4000 }, (_, i) =>
              Sprint.actions.setGoal({ goal: "Goal " + (from + i) }),
            );
            await (
              await client.write.execute(id, "main", goals)
            ).readable;
          },
          [id, revision],
        );
      const started = Date.now();
      page = await open();
      const time = Date.now() - started;
      const { reactor, database, events } = await page.evaluate(() =>
        ask("test-measure", "test-measured"),
      );
      const [found, goal] = await read(page, id);
      assert.deepEqual([found, goal], [revision, "Goal " + (revision - 1)]);
      const [text, kept, files] = [events, reactor, database].map((bytes) =>
        Math.round(bytes / MIB),
      );
      const numbers = `${revision} small edits have ${text} MiB of text. The Reactor needs ${kept} MiB of memory, the database ${files} MiB, and the page opens in ${time} ms`;
      assert.ok(reactor < 2 * events, numbers);
      console.log("PASS " + numbers);
    }
  };
  const large = async () => {
    let page = await open();
    const id = await page.evaluate(
      async () =>
        (await client.createEmpty("lab/sprint", { name: "Plan" })).header.id,
    );
    await edit(page, id, "First");
    // No earlier release can open the profile now. It would not find the parts.
    assert.equal(await version(page, "history"), SMALL_PARTS);
    // A megabyte of text for each edit. The store keeps each operation once.
    const edits = 32;
    for (let n = 0; n < edits; n++) await edit(page, id, "Large", 256);
    await edit(page, id, "Last");
    let revision = edits + 2;
    assert((await largest(page, "history")).value <= MIB / 2);

    let kept = "Last";
    const earlier = async (release) => {
      page = await visit();
      await asEarlierRelease(page, "history", release);
      const { value, file } = await largest(page, "history");
      if (release === WHOLE_FILES)
        assert(value > 30 * MIB, `The history has only ${value} bytes`);
      return file;
    };
    for (const release of [WHOLE_FILES, PARTS_OF_1_MIB]) {
      const size = await earlier(release);
      page = await open();
      assert.deepEqual(await read(page, id), [revision, kept]);
      kept = "Upgraded from " + release;
      await edit(page, id, kept, 256);
      revision++;
      assert.equal(await version(page, "history"), SMALL_PARTS);
      // The parts of 1 MiB that no edit changes stay as they are.
      assert((await largest(page, "history")).value <= MIB);
      page = await open();
      assert.deepEqual(await read(page, id), [revision, kept]);
      console.log(
        `PASS a history file of ${Math.round(size / MIB)} MiB in version ${release} opens and changes to small parts`,
      );
    }

    const saved = [];
    for (const [i, wait] of [0, 20, 50, 100, 200].entries()) {
      await earlier(i % 2 ? PARTS_OF_1_MIB : WHOLE_FILES);
      page = await open();
      const goal = "Closed after " + wait;
      void edit(page, id, goal, 256).catch(() => {});
      await page.waitForTimeout(wait);
      page = await open();
      const [after, found] = await read(page, id);
      saved.push(after > revision);
      if (after > revision) {
        revision++;
        kept = goal;
      }
      assert.deepEqual([after, found], [revision, kept]);
      await edit(page, id, "Next");
      revision++;
      kept = "Next";
      assert.deepEqual(await read(page, id), [revision, kept]);
    }
    console.log(
      `PASS a page that closes during the change leaves a complete history (${saved.filter(Boolean).length} of ${saved.length} edits were saved)`,
    );

    // The browser never finishes the change to parts. The database writes to its
    // large file when it opens with edits in its log, or after some more edits.
    for (const [release, parts] of [
      [WHOLE_FILES, 0],
      [WHOLE_FILES, 20],
      [PARTS_OF_1_MIB, 0],
      [PARTS_OF_1_MIB, 20],
    ]) {
      await earlier(release);
      page = await visit();
      await page.evaluate((parts) => {
        globalThis.held = new Promise((resolve) => {
          new BroadcastChannel("test-held").onmessage = () => resolve("held");
        });
        const more = "&hold=" + parts;
        globalThis.booted = boot("history", true, 4, "sprint", undefined, more);
        booted.catch(() => {});
      }, parts);
      const held = page.evaluate(() => held);
      const booted = page.evaluate(() => booted.then(() => {}));
      booted.catch(() => {});
      let isHeld = await Promise.race([booted, held]);
      while (!isHeld) {
        const next = edit(page, id, "Not finished", 256);
        next.catch(() => {});
        isHeld = await Promise.race([next, held]);
        if (!isHeld) {
          revision++;
          kept = "Not finished";
        }
      }
      page = await visit();
      const { value } = await largest(page, "history");
      assert(value >= (release === WHOLE_FILES ? 30 : 1) * MIB);
      page = await open();
      const [after, found] = await read(page, id);
      // Nobody confirmed the last edit, but it can be there.
      if (after === revision + 1) {
        revision++;
        kept = "Not finished";
      }
      assert.deepEqual([after, found], [revision, kept]);
      await edit(page, id, "Next");
      revision++;
      kept = "Next";
      assert.deepEqual(await read(page, id), [revision, kept]);
    }
    console.log(
      "PASS a change to parts that the browser did not finish is undone",
    );
  };
  await (small ? many() : large());
} finally {
  clearTimeout(limit);
  await context.close();
  rmSync(profile, { recursive: true, force: true, maxRetries: 5 });
  server.closeAllConnections();
  server.close();
}
