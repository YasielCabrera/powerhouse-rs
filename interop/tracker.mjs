// End-to-end desktop journey. All renderer input is delivered by eframe's
// native event loop. The JS process never opens the Rust SQLite database.
// Arguments: the program, and for an installed one the home directory of the
// user. It then keeps its documents where it does so for each user.
import { strict as assert } from "node:assert";
import { execFile } from "node:child_process";
import { mkdtemp, stat, rm } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { plainEnvironment } from "../scripts/installation.mjs";
import { startServer } from "./server.ts";
import { snapshot, until } from "./mesh-peer.mjs";

const wasm = "target/wasm32-unknown-unknown/release/";
const [drive, group, tracker] = [
  "examples/reactor_drive_model",
  "examples/reactor_group_model",
  "ph_tracker",
].map((name) => loadRustModel(readFileSync(wasm + name + ".wasm")));
const ts = await startServer(
  [drive, group, tracker],
  drive.definition.model.documentType,
);
const root = await mkdtemp(join(tmpdir(), "project-tracker-"));
const [program = "target/debug/tracker", home] = process.argv.slice(2);
async function launch(name, ...args) {
  const image = join(root, name + ".png");
  const { stdout } = await promisify(execFile)(
    resolve(program),
    [...(home ? [] : ["--data-dir", root]), "--capture", image, ...args],
    {
      timeout: 120000,
      cwd: root,
      env: home ? plainEnvironment(home) : process.env,
    },
  );
  assert((await stat(image)).size > 10000);
  const [ready, snapshot] = stdout
    .trim()
    .split("\n")
    .filter((l) => l.startsWith("{"))
    .map((l) => JSON.parse(l));
  assert.equal(ready.drive, ts.driveId);
  assert.equal(snapshot.holds, 0);
  return { ...ready, ...snapshot };
}
try {
  const board = (await ts.create(tracker.definition.model.documentType)).header
    .id;
  const write = async (id, title) => {
    const card = {
      id,
      title,
      notes: "From the TS hub",
      owner: "Riley",
      area: "Delivery",
      priority: "NORMAL",
      stage: "PLANNED",
    };
    await (
      await ts.write.execute(board, "main", [tracker.actions.addCard({ card })])
    ).readable;
  };
  await write("before", "Ready for review");
  const offline = await launch(
    "offline",
    "--url",
    ts.url,
    "--drive",
    ts.driveId,
    "--exercise",
  );
  assert.equal(offline.board, board);
  assert.equal(offline.offline, true);
  assert.equal(offline.state.cards.length, 2);
  const local = offline.state.cards.find(
    (c) => c.title === "Check signed handoff",
  );
  assert.equal(local.stage, "ACTIVE");
  assert.equal((await snapshot(ts, board)).state.cards.length, 1);
  console.log(
    "PASS  Tracker pulled a TypeScript-hosted Rust model and created and moved a signed card offline through the native window",
  );
  await write("during", "Hub edit while offline");
  const online = await launch("reconnected", "--reconnect");
  assert.equal(online.board, board);
  assert.equal(online.key, offline.key);
  assert(!online.offline);
  assert.equal(online.state.cards.length, 3);
  assert.deepEqual(
    online.state.cards.find((c) => c.id === local.id),
    local,
  );
  await until(async () => {
    const hub = await snapshot(ts, board);
    assert.deepEqual(online.state, hub.state);
    assert.equal(online.hash, hub.hash);
    assert.deepEqual(
      online.operations.map((r) => r.id).toSorted(),
      hub.operations.toSorted(),
    );
  }, "reopened project converges with TypeScript");
  console.log(
    "PASS  Relaunch restored the signing key and reconciled concurrent work with identical operation IDs, state and hash",
  );
} finally {
  await ts.close();
  await rm(root, { recursive: true, force: true });
}
