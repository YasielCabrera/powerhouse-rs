import assert from "node:assert/strict";
import { isDeepStrictEqual } from "node:util";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";

export function firstDiff(expected, actual, path = "$") {
  if (isDeepStrictEqual(actual, expected)) return null;
  if (
    expected !== null &&
    typeof expected === "object" &&
    actual !== null &&
    typeof actual === "object" &&
    Array.isArray(expected) === Array.isArray(actual)
  ) {
    if (Array.isArray(expected) && expected.length !== actual.length)
      return firstDiff(expected.length, actual.length, path + ".length");
    const keys = [
      ...new Set([...Object.keys(expected), ...Object.keys(actual)]),
    ].sort();
    for (const key of keys) {
      const diff = firstDiff(
        expected[key],
        actual[key],
        path + (Array.isArray(expected) ? "[" + key + "]" : "." + key),
      );
      if (diff) return diff;
    }
  }
  return { path, expected, actual: actual === undefined ? "<absent>" : actual };
}

/** The request that a driver gets for the `send` of an operation case. */
export function expand({ repeat, ...send }) {
  if (!repeat) return send;
  const [action] = send.actions;
  const actions = Array.from({ length: repeat.count }, (_, index) => ({
    ...action,
    offset: action.offset + index * repeat.every,
  }));
  return { ...send, actions };
}

// A driver loads its whole runtime before its first answer. On a busy computer
// that takes longer than any later step.
const START_MS = 120000;
const STEP_MS = 30000;
function bounded(promise, label) {
  const starts = label === "start" || label === "resume";
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(
        () => reject(Error("driver timeout during " + label)),
        starts ? START_MS : STEP_MS,
      );
    }),
  ]).finally(() => clearTimeout(timer));
}
export function open(argv, store) {
  const child = spawn(argv[0], argv.slice(1), {
    stdio: ["pipe", "pipe", "inherit"],
    env: { ...process.env, PH_CASE_STORE: store },
  });
  const stopped = once(child, "close");
  stopped.catch(() => {});
  const lines = createInterface({ input: child.stdout, terminal: false })[
    Symbol.asyncIterator
  ]();
  let failure;
  child.on("error", (err) => (failure = err));
  child.stdin.on("error", (err) => (failure = err));
  return {
    async call(request) {
      if (failure) throw failure;
      child.stdin.write(JSON.stringify(request) + "\n");
      const response = await bounded(lines.next(), request.op);
      if (failure) throw failure;
      if (response.done) throw Error("driver stopped during " + request.op);
      const msg = JSON.parse(response.value);
      assert.equal(msg.step, request.step, "driver reply step mismatch");
      if (msg.driverError) throw Error(msg.driverError);
      return msg;
    },
    async close(kill) {
      if (kill) child.kill("SIGKILL");
      else child.stdin.end();
      try {
        const [code, signal] = await bounded(stopped, "shutdown");
        if (kill) assert.equal(signal, "SIGKILL");
        else assert.equal(code, 0, "driver failed on shutdown");
      } catch (err) {
        child.kill("SIGKILL");
        throw err;
      }
    },
  };
}
