import assert from "node:assert/strict";
import { once } from "node:events";
import { requestStop } from "@powerhousedao/host-core";

/**
 * Stop a server that this test started, as `ph run <host> --stop` does.
 * Windows has no signals, so `child.kill()` would end it without its shutdown.
 */
export async function stopServer(child) {
  if (child.exitCode === null && child.signalCode === null) {
    const exited = once(child, "exit");
    const timer = setTimeout(() => child.kill("SIGKILL"), 30000);
    if (!(await requestStop(child.pid))) child.kill("SIGKILL");
    await exited;
    clearTimeout(timer);
  }
  assert.deepEqual(
    [child.exitCode, child.signalCode],
    [0, null],
    "the server did not stop cleanly",
  );
}
