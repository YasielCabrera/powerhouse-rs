import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import assert from "node:assert/strict";

export async function withSwitchboard(run, args = [], env = {}) {
  const proc = spawn(
    process.env.PH_MANAGED ?? "target/debug/examples/managed",
    args,
    { env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "inherit"] },
  );
  const done = once(proc, "close");
  const lines = createInterface({ input: proc.stdout })[Symbol.asyncIterator]();
  const timeout = setTimeout(() => proc.kill("SIGKILL"), 90000);
  try {
    const start = await lines.next();
    assert.ok(!start.done, "missing managed server address");
    const host = JSON.parse(start.value);
    await run({
      ...host,
      revoke: async () => {
        proc.stdin.write("revoke\n");
        assert.equal((await lines.next()).value, "ok");
      },
    });
  } finally {
    proc.stdin.end();
    const [status] = await done;
    clearTimeout(timeout);
    assert.equal(status, 0);
  }
}
