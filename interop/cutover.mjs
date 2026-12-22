// Disposable one-drive rehearsal. Use a private host pair with no writers
// outside the pilot during the freeze and no live effects or object storage.
import { mkdtemp, rm, writeFile, readFile } from "node:fs/promises";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execFile, spawn } from "node:child_process";
import { promisify } from "node:util";
import assert from "node:assert/strict";
import { startServer } from "./server.ts";
import { equivalent, rust, snapshot, until } from "./mesh-peer.mjs";

const dir = await mkdtemp(join(tmpdir(), "ph-pilot-"));
const active = [];
const hold = async (promise) => {
  const peer = await promise;
  active.unshift(peer);
  return peer;
};
try {
  const driveModel = loadRustModel(
    await readFile(
      new URL(
        "../target/wasm32-unknown-unknown/release/examples/reactor_drive_model.wasm",
        import.meta.url,
      ),
    ),
  );
  const type = driveModel.definition.model.documentType;
  const ts = await hold(startServer([driveModel], type));
  const target = await hold(rust());
  const drive = ts.driveId;
  const id = (await ts.create("lab/sprint")).header.id;
  const profile = {
    drive,
    models: { [type]: [1], "lab/sprint": [1] },
    pageSize: 1,
  };
  const common = {
    journal: join(dir, "cutover.sqlite"),
    primary: ts.url,
    candidate: target.url,
    scope: profile,
  };
  function pilot(op, fields = {}) {
    return new Promise((resolve, reject) => {
      const proc = spawn("target/debug/examples/pilot", [], {
        stdio: ["pipe", "pipe", "pipe"],
        timeout: 16000,
      });
      let output = "",
        error = "";
      proc.on("error", reject);
      proc.stdout.on("data", (chunk) => (output += chunk));
      proc.stderr.on("data", (chunk) => (error += chunk));
      proc.on("close", (code) => {
        if (code !== 0)
          return reject(new Error(error || "pilot exited " + code));
        try {
          resolve(JSON.parse(output));
        } catch (err) {
          reject(err);
        }
      });
      proc.stdin.end(JSON.stringify({ ...common, op, ...fields }));
    });
  }
  const sync = () => target.sync("bridge", ts, drive);
  const write = (kind, input, async = false) =>
    pilot("write", { id, kind, input, async });
  const base = await write("ADD_TASK", {
    id: "ticket",
    title: "Initial snapshot",
  });
  assert.equal(base.route, "primary");
  await sync();
  const first = await pilot("compare");
  assert.equal(first.documents.length, 2);
  // Before serving new traffic, prove that a signed write in the shadow
  // instance reaches this exact old server and is materialized there.
  await target.apply(id, "SET_GOAL", { goal: "Reverse rehearsal" });
  await sync();
  const reverse = await until(() => pilot("compare"), "reverse rehearsal");
  const reverseHash = reverse.documents.find(
    (d) => d.key.documentId === id,
  ).history;
  assert.notEqual(
    reverseHash,
    first.documents.find((d) => d.key.documentId === id).history,
  );
  const primaryTail = await write("SET_GOAL", { goal: "Primary tail" }, true);
  assert.equal(primaryTail.route, "primary");
  assert.equal(primaryTail.global.goal, "Primary tail");
  assert.equal(await pilot("freeze", { epoch: 0 }), 0);
  await assert.rejects(write("SET_GOAL", { goal: "racing" }), /WritesFrozen/);
  await assert.rejects(pilot("compare"), /mismatch/);
  const drained = async () => {
    const exchange = await sync();
    assert.equal(
      exchange.pushed +
        exchange.applied +
        exchange.rejected +
        exchange.pending +
        exchange.deadLetters,
      0,
    );
    const report = await pilot("compare");
    // Fixed by construction in this isolated public fixture. Deployments
    // supply the hashes from their real storage and policy inventories.
    const summary = {
      pendingJobs: 0,
      pendingMessages: exchange.pending,
      held: exchange.held ?? 0,
      failed: exchange.deadLetters,
      externalWritersFenced: true,
      effectsPaused: true,
      attachmentInventory: "empty",
      authorizationEvidence: "public",
      purgeFences: "none",
    };
    const checkpoint = report.documents.find(
      (d) => d.key.documentId === id,
    ).history;
    return {
      primary: { ...summary, checkpoint },
      candidate: { ...summary, checkpoint },
      reverseRehearsal: reverseHash,
    };
  };
  await sync();
  const evidence = await drained();
  const promoted = await pilot("switch", { epoch: 0, evidence });
  assert.equal(promoted.to, "candidate");
  assert.equal(promoted.documents, 2);
  assert.equal((await pilot("status")).last.checkpoint, promoted.checkpoint);
  await assert.rejects(pilot("freeze", { epoch: 0 }), /stale pilot epoch/);
  console.log(
    "PASS  TypeScript snapshot, reverse rehearsal, signed asynchronous tail, ingress freeze, two stable reads and Rust activation",
  );

  const edited = await write("COMPLETE_TASK", { id: "ticket" }, true);
  assert.equal(edited.route, "candidate");
  assert.equal(edited.global.tasks[0].done, true);
  assert.equal((await snapshot(ts, id)).state.tasks[0].done, false);
  assert.equal(await pilot("freeze", { epoch: 1 }), 0);
  await assert.rejects(pilot("switch", { epoch: 1, evidence }), /mismatch/);
  assert.equal((await pilot("status")).frozen, true);
  await sync();
  await until(
    () => equivalent(ts, target, id),
    "reverse replay after Rust-only write",
  );
  const rolled = await pilot("switch", { epoch: 1, evidence: await drained() });
  assert.equal(rolled.to, "primary");
  assert.equal(rolled.operations, promoted.operations + 1);
  assert.equal((await snapshot(ts, id)).state.tasks[0].done, true);
  const final = await write("SET_GOAL", { goal: "Restored" });
  assert.equal(final.route, "primary");
  await sync();
  const profilePath = join(dir, "profile.json");
  await writeFile(profilePath, JSON.stringify(profile));
  const { stdout } = await promisify(execFile)(
    "target/debug/ph-cutover",
    ["--profile", profilePath, "--primary", ts.url, "--candidate", target.url],
    { timeout: 16000 },
  );
  assert.deepEqual(JSON.parse(stdout), await pilot("compare"));
  console.log(
    "PASS  Stale rollback rejected, frozen across coordinator restarts, Rust-only signed tail replayed, TypeScript reopened and CLI matched",
  );
} finally {
  for (const peer of active) await peer.close();
  await rm(dir, { recursive: true, force: true });
}
