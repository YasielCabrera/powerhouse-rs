// Keep stdio in the parent. A synchronous document-model reducer can then
// wait on its own reply without blocking the pipes or consuming other replies.
import { Worker, MessageChannel } from "node:worker_threads";
import { createInterface } from "node:readline";
function run(source) {
  const { port1, port2 } = new MessageChannel();
  const shared = new SharedArrayBuffer(4);
  const wake = new Int32Array(shared);
  const pending = new Set();
  const worker = new Worker(source, {
    eval: true,
    execArgv: [
      "--disable-warning=ExperimentalWarning",
      "--experimental-import-meta-resolve",
    ],
    workerData: { shared, replies: port2 },
    transferList: [port2],
  });
  const input = createInterface({ input: process.stdin });
  worker.on("message", (packet) => {
    if (packet.sync) pending.add(packet.call);
    process.stdout.write(packet.line);
  });
  input.on("line", (line) => {
    const packet = JSON.parse(line);
    if (packet.call !== undefined && pending.delete(packet.call)) {
      port1.postMessage(packet);
      Atomics.add(wake, 0, 1);
      Atomics.notify(wake, 0);
    } else worker.postMessage(packet);
  });
  input.on("close", () => worker.terminate());
  worker.on("exit", (code) => {
    port1.close();
    input.close();
    process.exitCode = code;
  });
}
