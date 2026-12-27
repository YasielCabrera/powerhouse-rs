// Public protocol matrix. All stores, transports and keys are independent.
// Run after cargo build -p ph-switchboard --example mesh and npm run build.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { hashDocumentStateForScope } from "document-model";
import { agree } from "./histories.mjs";

export async function until(fn, label, ms = 16000) {
  const deadline = Date.now() + ms;
  for (;;) {
    try {
      return await fn();
    } catch (err) {
      if (Date.now() >= deadline)
        throw new Error("waiting for " + label, { cause: err });
    }
    await delay(80);
  }
}
async function deadline(task, ms) {
  let timer;
  try {
    return await Promise.race([
      task,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(Error("peer control timed out")), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
export async function rust(...authorities) {
  const bind = typeof authorities[0] === "object" ? authorities.shift() : null;
  if (bind) authorities.push("--bindings=" + bind.address);
  const proc = spawn(
    process.env.PH_MESH ?? "target/debug/examples/mesh",
    authorities,
    { stdio: ["pipe", "pipe", "inherit"] },
  );
  const done = once(proc, "close");
  const lines = createInterface({ input: proc.stdout })[Symbol.asyncIterator]();
  async function next() {
    const reply = await deadline(lines.next(), 60000);
    assert.ok(!reply.done, "Rust peer exited");
    const msg = JSON.parse(reply.value);
    if (msg.error) throw Error(msg.error);
    return msg;
  }
  const close = async () => {
    proc.stdin.end();
    try {
      const [code] = await deadline(done, 10000);
      assert.equal(code, 0, "peer exit");
    } catch (e) {
      proc.kill("SIGKILL");
      throw e;
    }
  };
  let ready;
  try {
    if (bind)
      proc.stdin.write(JSON.stringify(await bind.proofs(await next())) + "\n");
    ready = await next();
  } catch (e) {
    proc.kill("SIGKILL");
    throw e;
  }
  async function call(op, fields = {}) {
    proc.stdin.write(JSON.stringify({ op, ...fields }) + "\n");
    return (await next()).data;
  }
  async function sync(id, server, drive) {
    const exchange = await call("sync", {
      peer: { id, url: server.url, drive },
    });
    assert.equal(exchange.deadLetters, 0);
    assert.equal(exchange.pending, 0);
    return exchange;
  }
  return {
    ...ready,
    close,
    call,
    sync,
    create: (type, name, parent) => call("create", { type, name, parent }),
    apply: (id, kind, input) => call("apply", { id, kind, input }),
    get: (id) => call("get", { id }),
    marker: (id) => call("marker", { id }),
    operations: (id) => call("operations", { id }),
  };
}

export async function snapshot(ts, id) {
  const doc = await ts.read.get(id);
  const ops = await ts.module.reactor.getOperations(id);
  const ids = [...ops.document.results, ...(ops.global?.results ?? [])].map(
    (r) => r.id,
  );
  return {
    id,
    state: doc.state.global,
    hash: hashDocumentStateForScope(doc),
    operations: [...new Set(ids)],
  };
}

export async function equivalent(ts, node, id) {
  const expected = await snapshot(ts, id);
  const native = await node.get(id);
  assert.deepEqual(native?.state, expected.state);
  assert.equal(native.hash, expected.hash);
  assert.deepEqual(
    native.operations.toSorted(),
    expected.operations.toSorted(),
  );
  await agree(id, ts, node);
  return native;
}
