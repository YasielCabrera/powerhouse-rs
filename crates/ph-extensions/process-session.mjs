// The connection of a process of Node to the server. It is combined with
// ph-model-js/loader.mjs and session.mjs in the project directory.
import {
  parentPort,
  workerData,
  receiveMessageOnPort,
} from "node:worker_threads";
import { getHeapStatistics, setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
const invalid = (message) => new TypeError(message);
outputLog.part = () => {
  const part = local.getStore()?.part;
  return part === undefined ? "" : `@${part};`;
};
let runtime;
/** Only the first part installs the hooks. They hold for the whole process. */
function prepareSources(entry, approvedSources) {
  runtime ??= { path: installSourceLoader(entry, approvedSources) };
  return runtime.path;
}
/** A bundled package has its libraries as files, and no folder node_modules. */
const bundled = (name) => {
  const file = join(process.cwd(), "library", name + ".js");
  return existsSync(file) ? pathToFileURL(file).href : undefined;
};
const library = (name) => import(bundled(name) ?? name);
/** Prints a schema with the library of the package. */
const printer = async (entry) =>
  bundled("graphql")
    ? (await library("graphql")).print
    : createRequire(entry)("graphql").print;
process.on("unhandledRejection", (error) => {
  if (!inBackground.has(Object(error)) && !(error instanceof RequestEnded)) {
    // Node forgets whose promise it was with the next error.
    nameFailed();
    throw error;
  }
  console.error("Work that no request waits for failed:", error);
});
function transmit(packet, line) {
  if (parentPort)
    return parentPort.postMessage({
      line: line + "\n",
      id: packet.id,
      sync: packet.sync,
      call: packet.call,
    });
  output(line + "\n");
}
function synchronous(method, args) {
  const request = local.getStore();
  if (!request?.active || request.controller.signal.aborted)
    throw new RequestEnded();
  if (!workerData?.replies) throw new Error("No active model service");
  const call = nextNumber();
  const wake = new Int32Array(workerData.shared);
  const expected = Atomics.load(wake, 0);
  send({ id: request.id, call, method, args, sync: true });
  if (Atomics.wait(wake, 0, expected, 30_000) === "timed-out")
    throw new Error("Model host timed out");
  const response = receiveMessageOnPort(workerData.replies)?.message;
  if (response?.id !== request.id || response.call !== call)
    throw new Error("Invalid model reply");
  if (response.cancelled) throw new RequestEnded();
  if (response.error) throw serverError(response.error, response.code);
  return response.value;
}
/** Gives the function that runs a model of the server at once. */
const hostModels = () => (args) => synchronous("invokeModel", args);
/** A process has the tables of its package through a socket. */
const tables = () => undefined;
/** Open or close a listener of documents. */
const documentFeed = (method, args) => void synchronous(method, args);
/** The work of a listener, for which no request waits. */
const track = () => {};
/** The host can then name the part whose code ended the process. */
function nameFailed() {
  const part = local.getStore()?.part;
  if (parentPort && part !== undefined) send({ id: 0, part, method: "failed" });
}
process.on("uncaughtExceptionMonitor", nameFailed);
process.on("exit", nameFailed);
// The start of a package leaves much garbage, and V8 keeps its memory until the
// process needs it for something else.
let collection;
function collectSoon() {
  clearTimeout(collection);
  collection = setTimeout(() => {
    if (active.size) return collectSoon();
    // The package itself does not see this function.
    setFlagsFromString("--expose-gc");
    const collect = runInNewContext("gc");
    setFlagsFromString("--no-expose-gc");
    collect({ type: "major", flavor: "last-resort" });
  }, 1000);
  collection.unref();
}
// The connection to the host is a port. Another one belongs to the package, such
// as that of a worker thread.
const ports = () =>
  process.getActiveResourcesInfo().filter((name) => name === "MessagePort")
    .length;
let hostPorts;
const platform = {
  /** Whether the code of the package works on nothing and waits for nothing. */
  resting: () =>
    active.size === 1 &&
    pending.size === 0 &&
    ports() <= hostPorts &&
    process.getActiveResourcesInfo().length === ports(),
  used: () => (hostPorts ??= ports()),
  opened: () => parentPort && collectSoon(),
  heap: () => getHeapStatistics().used_heap_size,
};
/** Answer the server until the last part has closed. */
function serveProcess(load) {
  const receive = serve(load, () => stop());
  const stop = parentPort
    ? () => parentPort.close()
    : readLines(process.stdin, (line) => receive(JSON.parse(line)));
  parentPort?.on("message", receive);
}
export { serveProcess };
