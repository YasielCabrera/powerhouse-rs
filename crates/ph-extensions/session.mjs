// The requests of the server and the calls of the package during them, wherever
// the package runs. Only a per-call capability is sent to JavaScript. There is
// no exported DB handle.
//
// `process-session.mjs` or `isolate-session.mjs` comes before this file and has
// what depends on the place:
// - `transmit(packet, line)` sends one message to the server.
// - `platform.opened()` and `platform.settled()` run after the start of a part,
//   and before the answer of each request.
// - `platform.heap()` gives the bytes that the code uses, if the place knows.
import { AsyncLocalStorage } from "node:async_hooks";
const local = new AsyncLocalStorage();
const pending = new Map();
const active = new Map();
/** The parts of a package that run in this process, by their number. */
const parts = new Map();
/** The client or the server ended the request that a service call needs. */
class RequestEnded extends Error {
  /** `kind` is the one of the part whose code used a client after its end. */
  constructor(kind) {
    super(
      kind === "piece"
        ? "This ctx.reactor belongs to a step that has finished; use the ctx.reactor of the running step"
        : "No active request",
    );
    if (kind === "piece") this.name = "ReactorRequestClosedError";
  }
}
/** The most text that the extensions of one error may have. */
const MAX_EXTENSIONS = 16384;
/** The kinds of parts that run several requests of clients at once. */
const SHARED = ["subgraph", "scalars", "plugin"];
/** Errors that the code may ignore. They do not end the process then. */
const inBackground = new WeakSet();
/** As in TypeScript, package code tells these errors by their name. */
const NAMED = new Set([
  "RelationshipNotFoundError",
  "ReactorAccessDeniedError",
  "ReactorActionsFailedError",
  "ReactorJobFailedError",
  "ReactorJobPendingError",
  "DocumentModelUnavailableError",
]);
/** The errors of the services of the server, with their text, their code, and the
 * job and the new documents that a client has to look for. */
const fromServer = new WeakMap();
function serverError(text, code, error = new Error(text), known = {}) {
  if (NAMED.has(code)) error.name = code;
  if (code === "ReactorActionsFailedError")
    error.rejected = [{ kind: "reducer-error", message: text }];
  const { jobId, documentIds } = known;
  fromServer.set(error, { text, code, known: { jobId, documentIds } });
  return error;
}
/** What the server needs to know about an error that ends a request. */
function describeError(error) {
  // The server shortens it after it replaced the values of variables.
  const text = String(error?.message ?? error).slice(0, 16384);
  const { extensions } = Object(error);
  const own = extensions ? undefined : fromServer.get(Object(error));
  if (own && own.text === error.message)
    return { error: text, server: own.code ?? true, ...own.known };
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
  const line = JSON.stringify(packet, (_, v) =>
    typeof v === "bigint" ? v.toString() : v,
  );
  return transmit(packet, line);
}
function call(method, args = {}) {
  const request = local.getStore();
  if (!request?.active || request.controller.signal.aborted)
    throw new RequestEnded(
      method.startsWith("piece.") ? undefined : parts.get(request?.part)?.kind,
    );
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
/** The calls of a request that the server did not answer yet. */
const waiting = (id) => [...pending.values()].filter((item) => item.id === id);
/** Wait for them, whatever their outcome. */
async function drain(id) {
  for (let calls; (calls = waiting(id)).length;)
    await Promise.allSettled(calls.map((item) => item.settled));
}
/** Answer a request once. Its code can use no host service after that. */
function finish(scope, answer) {
  if (!scope.active) return;
  // The server ends a process of a piece that keeps too much.
  const heap = scope.kind === "piece" ? platform.heap?.() : undefined;
  send({ id: scope.id, heap, ...answer });
  scope.active = false;
  active.delete(scope.id);
  for (const [seq, pc] of pending) if (pc.id === scope.id) pending.delete(seq);
}
/** End all requests without an answer, because the server that sent them is
 * gone. The next one uses the same numbers. */
function abandon() {
  for (const scope of active.values()) {
    scope.active = false;
    scope.controller.abort();
  }
  active.clear();
  for (const call of pending.values()) call.reject(new RequestEnded());
  pending.clear();
}
/**
 * Gives the function that takes the messages of the server. `load` gives the
 * function that runs the requests of a part, and `end` runs after the last one
 * has closed.
 */
function serve(load, end = () => {}) {
  // Parts can close at the same time, and each one still needs its answer.
  let closing = 0;
  async function run(envelope) {
    const { request, part } = envelope;
    if (request.method === "resting") return platform.resting();
    platform.used?.();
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
      if (request.method === "open") platform.opened?.();
    }
  }
  return (envelope) => {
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
        if (SHARED.includes(scope.kind))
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
        const { error: text, code } = envelope;
        const error = serverError(text, code, undefined, envelope);
        // The other requests of these kinds share the process.
        const { kind } = active.get(id) ?? pc;
        if (pc.background || SHARED.includes(kind)) inBackground.add(error);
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
    const closes = envelope.request.method === "close";
    if (closes) closing++;
    local.run(scope, async () => {
      try {
        const value = await run(envelope);
        await platform.settled?.(scope);
        for (const [seq, pc] of pending) {
          if (pc.id === id && pc.method === "http.read") {
            pending.delete(seq);
            pc.resolve(null);
          }
        }
        const calls = waiting(id).map((item) => item.method);
        if (calls.length) {
          console.warn(
            `The package answered before a call of the server ended: ${calls.join(", ")}. The answer waits for it. Use \`await\` to see its errors.`,
          );
          await drain(id);
        }
        finish(scope, { value: value ?? null });
      } catch (error) {
        finish(scope, describeError(error));
      }
      if (closes && !--closing && !parts.size) end();
    });
  };
}
export {
  serve,
  abandon,
  local,
  pending,
  nextNumber,
  send,
  hostModels,
  documentFeed,
  call,
  drain,
  serverError,
  RequestEnded,
  resolveEntry,
  printer,
  library,
  tables,
  track,
  prepareSources,
};
