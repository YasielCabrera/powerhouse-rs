// No shared modules or stores across revisions. Control requests travel over
// IPC. Every signed edit still has to make the trip over GraphQL.
import assert from "node:assert/strict";
import { fork, execFile } from "node:child_process";
import { once } from "node:events";
import { join } from "node:path";
import { promisify } from "node:util";
import { rust, until } from "../mesh-peer.mjs";
import {
  currentTag,
  previousTag,
  previous,
  root,
  prepare,
} from "./prepare.mjs";

const current = { root, tag: currentTag };
const prior = { root: previous, tag: previousTag };
const active = [];
async function hold(v) {
  const peer = await v;
  active.unshift(peer);
  return peer;
}
async function cleanup() {
  const errors = [];
  for (const peer of active.splice(0))
    try {
      await peer.close();
    } catch (error) {
      errors.push(error);
    }
  if (errors.length) throw new AggregateError(errors, "failed to stop peers");
}
async function typescript(build, server) {
  const proc = fork(
    join(build.root, "interop/versions/peer.mjs"),
    [build.tag],
    { execArgv: [], stdio: ["ignore", "inherit", "inherit", "ipc"] },
  );
  const done = once(proc, "exit");
  const pending = new Map();
  let sequence = 0;
  proc.on("message", (msg) => {
    const request = pending.get(msg.seq);
    if (!request) return;
    if (msg.error) request.reject(new Error(msg.error));
    else request.resolve(msg.result);
  });
  proc.on("exit", () => {
    for (const req of pending.values()) req.reject(Error("TS peer exited"));
  });
  async function call(method, fields = {}) {
    const seq = ++sequence;
    let timer;
    try {
      return await new Promise((resolve, reject) => {
        timer = setTimeout(
          () => reject(Error("TS peer timed out on " + method)),
          25000,
        );
        pending.set(seq, { resolve, reject });
        proc.send({ seq, method, ...fields });
      });
    } finally {
      pending.delete(seq);
      clearTimeout(timer);
    }
  }
  async function close() {
    const stop = setTimeout(() => proc.kill("SIGKILL"), 12000);
    try {
      if (proc.connected) await call("close");
      const [code] = await done;
      assert.equal(code, 0, "TS peer shutdown");
    } finally {
      clearTimeout(stop);
    }
  }
  try {
    const started = server
      ? await call("connect", { url: server.url, drive: server.drive })
      : await call("hub");
    assert.equal(started.revision, build.tag);
    return {
      ...started,
      call,
      close,
      get: (id) => call("read", { id }),
      append: (id, value) => call("append", { id, value }),
    };
  } catch (error) {
    proc.kill("SIGKILL");
    await done;
    throw error;
  }
}
function state(doc) {
  assert.ok(doc?.state);
  return {
    id: doc.id,
    state: doc.state,
    hash: doc.hash,
    operations: doc.operations.toSorted(),
  };
}
async function converge(hub, peers, expected) {
  await until(async () => {
    const ref = state(await hub.get(hub.id));
    assert.equal(ref.state.tasks.length, expected);
    for (const peer of peers)
      assert.deepEqual(state(await peer.get(hub.id)), ref);
  }, "state, signed operation IDs and scope hashes");
}
async function cross(h, c) {
  try {
    const hub = await hold(typescript(h));
    const ts = await hold(typescript(c, hub));
    const rs = await hold(rust());
    const sync = () => rs.sync("cross", hub, hub.drive);
    await sync();
    await converge(hub, [ts, rs], 0);
    await ts.append(hub.id, "client");
    await converge(hub, [ts], 1);
    await sync();
    await converge(hub, [ts, rs], 1);
    await rs.apply(hub.id, "ADD_TASK", { id: "native", title: "Edit native" });
    await sync();
    await converge(hub, [ts, rs], 2);
    await hub.append(hub.id, "server");
    await sync();
    await converge(hub, [ts, rs], 3);
    assert.equal((await sync()).pushed, 0);
    console.log(
      "PASS  Rust and TS " +
        c.tag +
        " clients ↔ TS " +
        h.tag +
        " server • signed edits in all directions",
    );
  } finally {
    await cleanup();
  }
}
await prepare(process.argv.includes("--reuse"));
if (!process.argv.includes("--cross-only")) {
  for (const dir of [root, previous]) {
    const result = await promisify(execFile)(
      process.execPath,
      [join(dir, "interop/mesh.mjs"), "native"],
      { cwd: root, timeout: 180000 },
    );
    process.stdout.write(result.stdout);
  }
}
await cross(prior, current);
await cross(current, prior);
try {
  const server = await hold(rust());
  const drive = await server.create("lab/drive", "Hub");
  const id = await server.create("lab/sprint", "Shared", drive);
  const hub = { ...server, drive, id };
  const a = await hold(typescript(prior, hub));
  const b = await hold(typescript(current, hub));
  const rs = await hold(rust());
  const sync = () => rs.sync("mixed", hub, drive);
  await sync();
  await converge(hub, [a, b, rs], 0);
  await Promise.all([
    a.append(id, "prior"),
    b.append(id, "current"),
    rs.apply(id, "ADD_TASK", { id: "native", title: "Edit native" }),
  ]);
  await sync();
  await converge(hub, [a, b], 3);
  await sync();
  await converge(hub, [a, b, rs], 3);
  await hub.call("undo", { id });
  await sync();
  await converge(hub, [a, b, rs], 2);
  await hub.call("redo", { id });
  await sync();
  await converge(hub, [a, b, rs], 3);
  console.log(
    "PASS  TS " +
      prior.tag +
      " + " +
      current.tag +
      " and Rust clients ↔ Rust server • concurrent inserts, undo, redo and identical effective history",
  );
} finally {
  await cleanup();
}
