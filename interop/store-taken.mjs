// A supervisor starts a server again only after an exit code other than 0. So
// a server that loses its store to another one must not end with 0, and one
// that somebody stops must.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { requestStop } from "@powerhousedao/host-core";
import { takeStore } from "./generated-project.mjs";

const root = mkdtempSync(join(tmpdir(), "ph-store-taken-"));
const settings = join(root, "switchboard.json");
// It renews its lease each second.
writeFileSync(settings, JSON.stringify({ node: { leaseMs: 3000 } }));

async function run(program, end) {
  const store = mkdtempSync(join(root, program + "-"));
  const args = ["--config", settings, "--data-dir", store, "--port", "0"];
  const child = spawn(resolve("target/debug", program), args, {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let errors = "";
  child.stderr.on("data", (text) => (errors += text));
  const closed = once(child, "close").then(([code]) => code);
  try {
    const signal = AbortSignal.timeout(60000);
    await Promise.race([
      once(createInterface({ input: child.stdout }), "line", { signal }),
      closed.then((code) => {
        throw Error(`${program} exited with ${code}: ${errors}`);
      }),
    ]);
    await end(store, child.pid);
    const late = setTimeout(() => child.kill("SIGKILL"), 60000);
    const code = await closed;
    clearTimeout(late);
    return { code, errors };
  } finally {
    child.kill("SIGKILL");
    await closed;
  }
}
try {
  const check = async (program) => {
    const taken = await run(program, takeStore);
    assert.equal(taken.code, 1, taken.errors);
    assert.match(taken.errors, /the writer lease of the store is lost/);
    const stopped = await run(program, async (_, pid) =>
      assert(await requestStop(pid)),
    );
    assert.equal(stopped.code, 0, stopped.errors);
  };
  await Promise.all(["ph-switchboard", "service"].map(check));
  console.log("PASS a server that lost its store ended with an error");
} finally {
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
