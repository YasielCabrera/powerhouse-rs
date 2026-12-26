// The connection of a process to its host. Combined with ph-model-js/loader.mjs
// in the project directory. Only a per-call capability is sent to JavaScript.
// There is no exported DB handle.
import { AsyncLocalStorage } from "node:async_hooks";
import {
  parentPort,
  workerData,
  receiveMessageOnPort,
} from "node:worker_threads";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
const invalid = (message) => new TypeError(message);
const local = new AsyncLocalStorage();
const pending = new Map();
const active = new Map();
/** The parts of a package that run in this process, by their number. */
const parts = new Map();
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
/** The client or the server ended the request that a service call needs. */
class RequestEnded extends Error {
  constructor() {
    super("No active request");
  }
}
/** The most text that the extensions of one error may have. */
const MAX_EXTENSIONS = 16384;
/** Errors that a listener got. They do not end the process, if it ignores them. */
const inBackground = new WeakSet();
process.on("unhandledRejection", (error) => {
  if (!inBackground.has(Object(error))) {
    // Node forgets whose promise it was with the next error.
    nameFailed();
    throw error;
  }
  console.error("A listener failed:", error);
});
/** The errors of the services of the server, with their text and code. */
const fromServer = new WeakMap();
function serverError(text, code, error = new Error(text)) {
  fromServer.set(error, { text, code });
  return error;
}
/** What the server needs to know about an error that ends a request. */
function describeError(error) {
  // The server shortens it after it replaced the values of variables.
  const text = String(error?.message ?? error).slice(0, 16384);
  const { extensions } = Object(error);
  const own = extensions ? undefined : fromServer.get(Object(error));
  if (own && own.text === error.message)
    return { error: text, server: own.code ?? true };
  const code = extensions?.code;
  const described = {
    error: text,
    name: String(error?.name ?? "Error").slice(0, 256),
    code: typeof code === "string" ? code.slice(0, 256) : undefined,
  };
  if (!extensions || typeof extensions !== "object") return described;
  let fields;
  try {
    fields = JSON.stringify(extensions, (_, value) =>
      typeof value === "bigint" ? value.toString() : value,
    );
  } catch (cause) {
    console.error("The extensions of an error are not JSON:", cause);
    return described;
  }
  if (fields?.length <= MAX_EXTENSIONS) return { ...described, fields };
  console.error(
    `The extensions of an error have more than ${MAX_EXTENSIONS} characters. Only the code is sent.`,
  );
  return described;
}
let sequence = 0;
/** A number that no other call or listener of the process has. */
const nextNumber = () => ++sequence;
function send(packet) {
  // A reducer may be holding an Immer draft. Serialize it while the draft
  // is still valid. Structured clone rejects proxies and class accessors.
  const line =
    JSON.stringify(packet, (_, v) =>
      typeof v === "bigint" ? v.toString() : v,
    ) + "\n";
  if (parentPort)
    return parentPort.postMessage({
      line,
      id: packet.id,
      sync: packet.sync,
      call: packet.call,
    });
  output(line);
}
function synchronous(method, args) {
  const request = local.getStore();
  if (!request?.active || request.controller.signal.aborted)
    throw new RequestEnded();
  if (!workerData?.replies) throw new Error("No active model service");
  const call = ++sequence;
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
function call(method, args = {}) {
  const request = local.getStore();
  if (!request?.active || request.controller.signal.aborted)
    throw new RequestEnded();
  const call = ++sequence;
  const entry = { id: request.id, method, background: !!request.background };
  const reply = new Promise((resolve, reject) =>
    Object.assign(entry, { resolve, reject }),
  );
  entry.settled = reply.catch(() => {});
  pending.set(call, entry);
  send({ id: request.id, call, method, args });
  return reply;
}
/** Answer a request once. Its code can use no host service after that. */
function finish(scope, answer) {
  if (!scope.active) return;
  send({ id: scope.id, ...answer });
  scope.active = false;
  active.delete(scope.id);
  for (const [seq, pc] of pending) if (pc.id === scope.id) pending.delete(seq);
}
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
/** Whether the code of the package works on nothing and waits for nothing. */
const resting = () =>
  active.size === 1 &&
  pending.size === 0 &&
  ports() <= hostPorts &&
  process.getActiveResourcesInfo().length === ports();
/** Answer the host. `load` gives the function that runs requests of a part. */
function serve(load) {
  async function run(envelope) {
    const { request, part } = envelope;
    if (request.method === "resting") return resting();
    hostPorts ??= ports();
    if (request.method === "open")
      parts.set(part, { kind: request.kind, dispatch: await load(part) });
    const found = parts.get(part);
    if (!found) throw new Error("This part of the package has ended");
    let opened = request.method !== "open";
    try {
      const value = await found.dispatch(envelope);
      opened = true;
      return value;
    } finally {
      if (!opened || request.method === "close") parts.delete(part);
      if (request.method === "open" && parentPort) collectSoon();
    }
  }
  const input = parentPort ?? createInterface({ input: process.stdin });
  input.on(parentPort ? "message" : "line", (packet) => {
    const envelope = parentPort ? packet : JSON.parse(packet);
    const { id, call } = envelope;
    if (envelope.cancel) {
      const scope = active.get(id);
      if (scope) {
        scope.controller.abort();
        for (const [seq, pc] of pending) {
          if (pc.id !== id) continue;
          pending.delete(seq);
          if (pc.method === "http.read") pc.resolve(null);
          else pc.reject(new Error("Request cancelled"));
        }
        // One slow request must not end the others, and a plugin never starts
        // again. For other kinds the host ends the process, because the old call
        // could still work while its next try runs.
        if (["subgraph", "plugin"].includes(scope.kind))
          setTimeout(() => finish(scope, { error: "Request cancelled" }), 250);
        else send({ id: 0, part: scope.part, method: "kept", request: id });
      }
      return;
    }
    if (call !== undefined) {
      const pc = pending.get(call);
      if (!pc && (!active.has(id) || active.get(id).controller.signal.aborted))
        return;
      if (!pc || pc.id !== id) throw new Error("Unexpected service response");
      pending.delete(call);
      if (envelope.error) {
        const error = serverError(envelope.error, envelope.code);
        if (pc.background) inBackground.add(error);
        pc.reject(error);
      } else pc.resolve(envelope.value);
      return;
    }
    const scope = {
      id,
      part: envelope.part,
      kind: parts.get(envelope.part)?.kind ?? envelope.request.kind,
      stream: envelope.request.stream,
      write: envelope.write,
      user: envelope.user,
      access: envelope.access,
      active: true,
      controller: new AbortController(),
    };
    active.set(id, scope);
    local.run(scope, async () => {
      try {
        const value = await run(envelope);
        for (const [seq, pc] of pending) {
          if (pc.id === id && pc.method === "http.read") {
            pending.delete(seq);
            pc.resolve(null);
          }
        }
        if ([...pending.values()].some((item) => item.id === id))
          throw new Error("Unawaited service call");
        finish(scope, { value: value ?? null });
      } catch (error) {
        finish(scope, describeError(error));
      }
      if (envelope.request.method === "close" && !parts.size) input.close();
    });
  });
}
export {
  serve,
  local,
  pending,
  nextNumber,
  send,
  synchronous,
  call,
  serverError,
  RequestEnded,
  createRequire,
  resolveEntry,
  prepareSources,
};
