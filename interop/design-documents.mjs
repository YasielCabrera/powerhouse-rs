// Vetra keeps the design of a document model in a document. Rust has no model
// for that type. The other documents of its drive synchronize in both
// directions, before and after the design changes.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { driveDocumentModelModule } from "@powerhousedao/shared/document-drive";
import { documentModelDocumentModelModule, setModelName } from "document-model";
import { until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";
import { Sprint } from "./sprint.ts";

const root = mkdtempSync(join(tmpdir(), "ph-design-"));
const settings = join(root, "node.json");
const node = { documentDrive: true, protocol: { featureFlags: {} } };
writeFileSync(settings, JSON.stringify({ node }));
const ph = async (...args) => {
  const common = ["--switchboard-config", settings, "--examples"];
  const { stdout } = await promisify(execFile)(
    "target/debug/ph-rs",
    [...common, "--data-dir", join(root, "data"), ...args],
    { timeout: 60000 },
  );
  return JSON.parse(stdout);
};
let hub;
try {
  hub = await startServer(
    [driveDocumentModelModule, documentModelDocumentModelModule],
    "powerhouse/document-drive",
  );
  const { driveId, read, url, write } = hub;
  const add = async (type, name) => {
    const draft = await read.newDocument(type);
    draft.header.name = name;
    const handle = await write.drives.addFile(driveId, draft);
    return (await handle.document()).header.id;
  };
  const edit = async (id, action) =>
    (await write.execute(id, "main", [action])).readable;
  const goal = async (id) =>
    (await ph("document", "get", id)).state.global.goal;
  const sync = async (letters) => {
    const { result } = await ph("sync", url, driveId);
    assert.deepEqual([result.pending, result.deadLetters], [0, letters]);
  };

  const design = await add("powerhouse/document-model", "Invoice");
  const plan = await add("lab/sprint", "Plan");
  await edit(design, setModelName({ name: "Invoice" }));
  await edit(plan, Sprint.actions.setGoal({ goal: "From TypeScript" }));
  await sync(1);
  assert.equal(await goal(plan), "From TypeScript");
  const [channel] = await ph("channels");
  const [letter] = channel.deadLetters;
  assert.equal(letter.documentId, design);
  assert.equal(letter.errorType, "MODEL_UNAVAILABLE");
  assert.match(letter.error, /powerhouse\/document-model/);

  await ph(
    "document",
    "apply",
    plan,
    "SET_GOAL",
    JSON.stringify({ goal: "From Rust" }),
  );
  await edit(design, setModelName({ name: "Bill" }));
  await sync(1);
  await until(async () => {
    const { state } = await read.get(plan);
    assert.equal(state.global.goal, "From Rust");
  }, "the change from Rust");

  const later = await add("lab/sprint", "Later");
  await edit(plan, Sprint.actions.setGoal({ goal: "Again" }));
  await sync(1);
  assert.equal(await goal(plan), "Again");
  assert.equal((await ph("document", "get", later)).header.id, later);
  assert.equal((await read.get(design)).state.global.name, "Bill");
  console.log(
    "PASS a drive with the design of a document model synchronized its other documents in both directions",
  );
} finally {
  await hub?.close();
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
process.exit(0);
