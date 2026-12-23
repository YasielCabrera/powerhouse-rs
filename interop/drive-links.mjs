// Exercise the exact link a Connect user shares with someone running a
// Rust desktop app or ph-rs CLI. All peers and stores are isolated.
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { startServer } from "./server.ts";
import { rust } from "./mesh-peer.mjs";

const exec = promisify(execFile);
const root = await mkdtemp(join(tmpdir(), "ph-link-"));
let ts, rs;
try {
  rs = await rust("--lab");
  ts = await startServer();
  const drive = await rs.create("lab/drive", "Plans");
  const file = await rs.create("lab/sprint", "Week one", drive);
  await rs.apply(drive, "SET_SLUG", { slug: "plans" });
  const tsDoc = await ts.create("lab/sprint");
  for (const [label, p, canonical, provided, member] of [
    ["Rust", rs, drive, "plans", file],
    ["TypeScript", ts, ts.driveId, ts.driveId, tsDoc.header.id],
  ]) {
    const link = new URL("/d/" + provided, p.url).href;
    const response = await fetch(link);
    assert.equal(response.status, 200);
    const discovery = await response.json();
    assert.equal(discovery.id, canonical);
    assert.equal(discovery.graphqlEndpoint, p.url);
    assert.ok(discovery.meta);
    const ph = async (...args) =>
      JSON.parse(
        (
          await exec(
            "target/debug/ph-rs",
            ["--data-dir", join(root, label), ...args],
            { timeout: 40_000 },
          )
        ).stdout,
      );
    const report = await ph("sync", link);
    assert.equal(report.result.deadLetters, 0);
    const doc = await ph("document", "get", member);
    assert.equal(doc.header.id, member);
    assert.equal(doc.header.documentType, "lab/sprint");
    assert.equal((await ph("sync", p.url, canonical)).channel, report.channel);
    await assert.rejects(ph("sync", link, "other-document"), /does not match/);
    console.log(
      "PASS  Shared " +
        label +
        " drive URL resolves and synchronizes through the Rust CLI with one persistent channel",
    );
  }
} finally {
  await Promise.allSettled([ts?.close(), rs?.close()]);
  await rm(root, { recursive: true, force: true });
}
