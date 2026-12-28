// Two documents of a TypeScript server have the same slug. Both arrive at a
// Rust peer, and the slug leads to the same one on both sides.
import assert from "node:assert/strict";
import { startServer } from "./server.ts";
import { agree } from "./histories.ts";
import { rust } from "./mesh-peer.mjs";

const ts = await startServer();
const native = await rust();
try {
  const ids = [];
  for (let n = 0; n < 2; n++) {
    const { id } = (await ts.create("lab/sprint")).header;
    const action = {
      id: crypto.randomUUID(),
      type: "SET_SLUG",
      scope: "header",
      timestampUtcMs: new Date().toISOString(),
      input: { slug: "plan" },
    };
    await (
      await ts.write.execute(id, "main", [action])
    ).readable;
    ids.push(id);
  }
  const { deadLetters } = await native.call("sync", {
    peer: { id: "office", url: ts.url, drive: ts.driveId },
  });
  assert.equal(deadLetters, 0);
  for (const id of ids) await agree(id, ts, native);
  assert.equal(await ts.read.resolveIdOrSlug("plan"), ids[1]);
  assert.equal((await native.get("plan")).id, ids[1]);
  console.log("PASS  Two documents with one slug arrive at a Rust peer");
} finally {
  await native.close();
  await ts.close();
}
