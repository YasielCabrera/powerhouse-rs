// Keep stdio in the parent. A synchronous document-model reducer can then
// wait on its own reply without blocking the pipes or consuming other replies.
import { Worker, MessageChannel } from "node:worker_threads";
import { createInterface } from "node:readline";
import { writeSync } from "node:fs";
import { inspect } from "node:util";
// Opening the stream makes writes to it fail instead of wait. The code of the
// package writes to the same file.
void process.stderr;
if (process.report) process.report.excludeEnv = true;
function run(source, modules) {
  const { port1, port2 } = new MessageChannel();
  const shared = new SharedArrayBuffer(4);
  const wake = new Int32Array(shared);
  // The request of each call that blocks the worker, and the open requests.
  const pending = new Map();
  const requests = new Map();
  const reply = (packet) => {
    pending.delete(packet.call);
    port1.postMessage(packet);
    Atomics.add(wake, 0, 1);
    Atomics.notify(wake, 0);
  };
  const worker = new Worker(source, {
    eval: true,
    execArgv: [
      "--disable-warning=ExperimentalWarning",
      "--experimental-import-meta-resolve",
    ],
    workerData: { shared, replies: port2, modules },
    transferList: [port2],
  });
  const input = createInterface({ input: process.stdin });
  worker.on("message", (packet) => {
    const { id, call } = packet;
    if (call === undefined) requests.delete(id);
    // The server answers no call of a request that it ended. A worker that
    // waits for such an answer would stop all other requests, too.
    if (packet.sync && requests.get(id)?.cancelled)
      return reply({ id, call, cancelled: true });
    if (packet.sync) pending.set(call, id);
    process.stdout.write(packet.line);
  });
  input.on("line", (line) => {
    const packet = JSON.parse(line);
    if (packet.call !== undefined && pending.has(packet.call))
      return reply(packet);
    if (packet.request) requests.set(packet.id, { cancelled: false });
    // The worker first sees the end of the request, and then its last call.
    worker.postMessage(packet);
    const request = packet.cancel && requests.get(packet.id);
    if (!request) return;
    request.cancelled = true;
    for (const [call, id] of pending)
      if (id === packet.id) reply({ id, call, cancelled: true });
  });
  input.on("close", () => worker.terminate());
  let outOfMemory = false;
  worker.on("error", (error) => {
    outOfMemory = error?.code === "ERR_WORKER_OUT_OF_MEMORY";
    const text = "\n" + inspect(error).slice(0, 65536).replaceAll("\x01", "");
    try {
      writeSync(2, text.replaceAll("\n", "\n\x01e") + "\n");
    } catch {}
  });
  worker.on("exit", (code) => {
    port1.close();
    input.close();
    process.exitCode = outOfMemory ? 134 : code;
  });
}
