// Stop a running Rust host the way the TypeScript command does: `ph run
// <host> --stop` calls stopRun from the project directory.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { readRunRecord, requestStop, stopRun } from "@powerhousedao/host-core";

const root = mkdtempSync(join(tmpdir(), "ph-stop-"));
const name = "stop-check";
const env = { ...process.env, PH_USER_DATA_DIR: join(root, "profile") };
delete env.PH_DATA_DIR;
writeFileSync(join(root, "package.json"), JSON.stringify({ name }));
writeFileSync(
  join(root, "server.json"),
  JSON.stringify({
    format: "ph-host-export",
    version: 1,
    project: { name, root },
    name: "server",
    host: {
      name: "server",
      runner: { module: "@powerhousedao/ph-cli/runners/switchboard" },
    },
    members: {},
  }),
);

async function check(stop) {
  const child = spawn(
    resolve("target/debug/ph-rs"),
    ["run", "server.json", "--port", "0"],
    { cwd: root, env, stdio: ["ignore", "pipe", "pipe"] },
  );
  try {
    let errors = "";
    child.stderr.on("data", (text) => (errors += text));
    const exited = once(child, "exit").then(([code, signal]) => ({
      code,
      signal,
    }));
    const [line] = await Promise.race([
      once(createInterface({ input: child.stdout }), "line", {
        signal: AbortSignal.timeout(60000),
      }),
      exited.then((exit) => {
        throw Error(`ph-rs run exited ${JSON.stringify(exit)} ${errors}`);
      }),
    ]);
    const { url } = JSON.parse(line);
    assert((await fetch(url + "/health")).ok);
    assert.equal(readRunRecord(root, "server", env).pid, child.pid);
    await stop(child.pid);
    // A clean exit shows that the host drained and was not killed.
    assert.deepEqual(await exited, { code: 0, signal: null }, errors);
    assert(!existsSync(join(root, "profile/.ph/run/server.json")));
    await assert.rejects(fetch(url + "/health"));
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill();
      await once(child, "exit");
    }
  }
}
try {
  await check(async (pid) => {
    const options = { env, timeoutMs: 30000 };
    assert.deepEqual(await stopRun(root, "server", options), {
      status: "stopped",
      pid,
    });
  });
  // stopRun also deletes a record that the host left behind. The request alone
  // shows that the host removes its own.
  await check(async (pid) => assert(await requestStop(pid)));
  console.log("PASS the TypeScript stop request drained a Rust host");
} finally {
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
