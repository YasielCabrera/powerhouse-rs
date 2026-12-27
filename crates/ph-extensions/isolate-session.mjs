// The connection of an isolate to the server. It is combined with session.mjs
// into the main module of the isolate. `isolate-host.mjs` is the other side.
//
// The platform can drop an isolate at any time and start it again. So each
// message names the session that opened the part, and a new isolate knows none.
// A timer or a request that no call waits for ends with its call.
import { WorkerEntrypoint, env } from "cloudflare:workers";
import { ClientRequest } from "node:http";
import { format } from "node:util";

// Another package could read what this one puts there.
for (let on = globalThis; on; on = Object.getPrototypeOf(on))
  if (Object.hasOwn(on, "caches"))
    Object.defineProperty(on, "caches", { value: undefined });

// The platform leaves `rawHeaders` of an answer empty, and node-fetch reads no
// others. Clients of Google get their JSON as text then.
const { emit } = ClientRequest.prototype;
ClientRequest.prototype.emit = function (event, ...values) {
  const [answer] = values;
  if (event === "response" && !answer.rawHeaders.length)
    answer.rawHeaders = Object.entries(answer.headersDistinct).flatMap(
      ([name, all]) => all.flatMap((value) => [name, value]),
    );
  return emit.call(this, event, ...values);
};

/** What belongs to the call that runs now: the server gives each request an
 * object of its own, and only that one accepts the calls of the request. */
const carrier = new AsyncLocalStorage();
/** The session that opened the part of this isolate. */
let session;
let receive;
/** The functions that end the open calls of the session. */
const open = new Set();
/** The code gets this time to clean up after the server ended its call. */
const GRACE = 500;
const { setTimeout: later } = globalThis;

const refused = (what, instead) => {
  throw new Error(
    `${what} is not supported by this host, because an isolate cannot wait inside a function that is not asynchronous. ${instead} See the package contract in docs/packages.md`,
  );
};
const hostModels = () =>
  refused(
    "getDocumentModelModule",
    "Import the model from the package, or change the document with its actions.",
  );
/** Open or close a listener of documents. The function that asked for it does
 * not wait, so an error ends the stream or the request. */
function documentFeed(method, args, fail) {
  const scope = local.getStore();
  const done = call(method, args).catch((error) => {
    if (error instanceof RequestEnded) return;
    if (!fail) throw error;
    fail(error);
  });
  (scope.settling ??= []).push(done);
  done.catch(() => {});
}
/** The entry to the tables of the package, if the server has a database. */
const tables = () => env.PH_TABLES;
/** The call that runs now must not end before this. */
const track = (work) => void carrier.getStore().work.push(work);
const platform = {
  async settled(scope) {
    await Promise.all(scope.settling?.splice(0) ?? []);
  },
};
/** Each file of the package is in this folder. */
const resolveEntry = (path) => "./package/" + path;
const prepareSources = () => undefined;
/** A library that this program shares with the package. */
const library = (name) =>
  import(name).catch((cause) => {
    throw new Error(
      `The package has no file library/${name}.js, and this call needs the library. See the package code in docs/worker.md`,
      { cause },
    );
  });
const printer = async () => (await library("graphql")).print;

function transmit(packet, line) {
  const own = carrier.getStore();
  const { id, call } = packet;
  if (call === undefined) {
    if (id) own.answer(line);
    else own.work.push(own.server.note(line));
    return;
  }
  const lost = (error) => {
    const waiting = pending.get(call);
    pending.delete(call);
    waiting?.reject(error);
  };
  // An answer has its own way back, so nothing else can take it.
  own.server.call(line).then((answer) => receive(JSON.parse(answer)), lost);
}

for (const level of ["debug", "log", "info", "warn", "error", "trace"])
  console[level] = (...values) => {
    const own = carrier.getStore();
    // The platform has the output of code that no call runs.
    own?.work.push(own.server.log(level, format(...values)).catch(() => {}));
  };

export default class extends WorkerEntrypoint {
  /** Runs one request. Gives the text of the answer, or nothing if this isolate
   * does not have the part of the session. */
  async run(server, name, line) {
    const envelope = JSON.parse(line);
    const { id, request } = envelope;
    if (request.method !== "open" && session !== name) {
      // The code that should clean up is gone.
      if (request.method === "close")
        return JSON.stringify({ id, value: true });
      return undefined;
    }
    receive ??= serve(async () => (await import("./part.js")).dispatch);
    const work = [];
    let end;
    const answer = await new Promise((answer) => {
      end = () => answer(JSON.stringify({ id, error: "The call has ended" }));
      carrier.run({ server, answer, work }, async () => {
        if (request.method === "open") {
          // The program of the server started again and knows nothing of the
          // earlier session. A request that comes meanwhile waits for this one.
          session = undefined;
          abandon();
          for (const end of open) end();
          open.clear();
          const old = parts.get(envelope.part);
          parts.clear();
          await old
            ?.dispatch({ request: { method: "close" } })
            .catch((error) =>
              console.error("The package did not close:", error),
            );
        }
        open.add(end);
        receive(envelope);
        const cancelled = await server.cancelled().catch(() => false);
        if (!cancelled || !open.has(end)) return;
        receive({ id, cancel: true });
        // Its timers and requests end with the call, also if the code goes on.
        later(end, GRACE);
      });
    });
    open.delete(end);
    if (request.method === "open" && parts.has(envelope.part)) session = name;
    while (work.length) await work.shift();
    return answer;
  }
}
