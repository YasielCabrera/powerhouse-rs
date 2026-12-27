// Kills workerd while clients write, and starts it again on the same disk.
// Each edit that got an answer must be in the history once.
//   node crates/ph-worker/tests/crash.mjs [kills]
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { report } from "../js/numbers.mjs";
import { check, EDIT, finish, LATER, OPEN, rename } from "./harness.mjs";

const KILLS = Number(process.argv[2] ?? 20);
const WRITERS = 8;

await check(`${KILLS} kills under load`, OPEN, async (host) => {
  const id = await host.create();
  const sent = new Set();
  const accepted = new Set();
  for (let kill = 0; kill < KILLS; kill++) {
    const before = accepted.size;
    let killed = false;
    const write = async (writer) => {
      while (!killed) {
        const name = `Edit ${sent.size}`;
        sent.add(name);
        // Two of them do not wait for the end of the job.
        const query = writer < WRITERS - 2 ? EDIT : LATER;
        try {
          await host.query(query, { id, actions: rename(name) });
          accepted.add(name);
        } catch (error) {
          if (!killed) throw error;
        }
      }
    };
    const writing = Promise.all(
      Array.from({ length: WRITERS }, (_, writer) => write(writer)),
    );
    // Not before this start accepted some edits, however slow the computer is.
    const limit = AbortSignal.timeout(60_000);
    const enough = (async () => {
      while (accepted.size < before + 20) {
        limit.throwIfAborted();
        await delay(20);
      }
      await delay((kill % 20) * 37);
    })();
    await Promise.race([enough, writing]);
    killed = true;
    // A kill is no fault of the job that it cuts off.
    assert.doesNotMatch(host.server.log(), /set aside|EXECUTOR_CRASHED/);
    await host.server.stop();
    await writing;
    await host.start();
  }
  assert.doesNotMatch(host.server.log(), /set aside|EXECUTOR_CRASHED/);
  const names = await host.names(id);
  assert.equal(new Set(names).size, names.length, "an edit is there twice");
  assert.deepEqual(
    [...accepted].filter((name) => !names.includes(name)),
    [],
    "an accepted edit is lost",
  );
  assert(names.every((name) => sent.has(name)));
  // It still works.
  await host.edit(id, "After the kills");
  assert.equal((await host.read(id)).name, "After the kills");
  report(`${KILLS} kills: ${accepted.size} accepted edits, 0 lost, 0 repeated`);
});
finish();
