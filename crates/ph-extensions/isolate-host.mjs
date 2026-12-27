// Runs the code of packages in isolates that the platform loads while the
// server runs (Dynamic Workers). The Rust side is src/isolate.rs, and the code
// in the isolate is isolate-session.mjs.
import { RpcTarget } from "cloudflare:workers";

const COMPATIBILITY = "2026-12-01";
/** The most characters that one request may write into the log. */
const OUTPUT = 256 * 1024;

/** What the code of a package can reach during one request. It holds the number
 * of the request, so a call can only use the rights of its own request. */
class Server extends RpcTarget {
  #isolate;
  #request;
  #left = OUTPUT;
  constructor(isolate, request) {
    super();
    this.#isolate = isolate;
    this.#request = request;
  }
  /** A call to the server. Gives the text of the answer. */
  call(line) {
    return this.#isolate.ask(this.#request, String(line));
  }
  /** A message that needs no answer. */
  note(line) {
    this.#isolate.note(String(line));
  }
  log(level, text) {
    if (this.#left <= 0) return;
    text = String(text).slice(0, this.#left);
    this.#left -= text.length + 1;
    this.#isolate.sink.log(String(level), text);
  }
  /** Answers when the server ends the request, or at its end. */
  cancelled() {
    return this.#isolate.requests.get(this.#request)?.end.promise ?? false;
  }
}

/** One export of a package. `sink` is the part of the server that gets its
 * messages, and `code` describes the isolate. */
class Isolate {
  /** The open requests. */
  requests = new Map();
  /** The calls that wait for the server, by their number. */
  #calls = new Map();
  #closed = false;
  #opening;
  constructor({ loader, outbound, tables }, code, sink) {
    this.loader = loader;
    this.outbound = outbound;
    this.tables = tables;
    this.code = code;
    this.sink = sink;
  }
  #stub() {
    const { code } = this;
    // The platform keeps the isolate with this name, or asks for its code.
    const worker = this.loader.get(code.name, async () => ({
      compatibilityDate: COMPATIBILITY,
      compatibilityFlags: ["nodejs_compat"],
      mainModule: "main.js",
      modules: Object.fromEntries(code.modules()),
      env: {
        ...JSON.parse(code.environment),
        ...(code.tables && { PH_TABLES: this.tables(code) }),
      },
      globalOutbound: this.outbound(code),
      limits: { cpuMs: code.compute },
    }));
    return worker.getEntrypoint();
  }
  /** Starts a request of the server. */
  async request(id, line) {
    const end = Promise.withResolvers();
    const calls = new Set();
    this.requests.set(id, { end, calls });
    const stub = this.#stub();
    try {
      const run = () => stub.run(new Server(this, id), this.code.session, line);
      let answer = await run();
      if (answer === undefined && !this.#closed) {
        // The isolate is a new one and did nothing yet.
        await (this.#opening ??= this.sink.reopen().finally(() => {
          this.#opening = undefined;
        }));
        answer = await run();
      }
      if (this.#closed) return;
      if (answer === undefined) throw Error("the platform ended it again");
      this.sink.receive(id, answer);
    } catch (error) {
      if (!this.#closed) this.sink.lost(String(error?.message ?? error));
    } finally {
      this.requests.delete(id);
      end.resolve(false);
      for (const call of calls) this.#refuse(call);
      stub[Symbol.dispose]?.();
    }
  }
  /** Nobody waits for the answer of the request any more. */
  cancel(id) {
    this.requests.get(id)?.end.resolve(true);
  }
  /** The answer of the server to a call. */
  answer(call, line) {
    const waiting = this.#calls.get(call);
    this.#calls.delete(call);
    waiting?.resolve(line);
  }
  #refuse(call) {
    const waiting = this.#calls.get(call);
    this.#calls.delete(call);
    waiting?.reject(Error("the request has ended"));
  }
  ask(request, line) {
    const own = this.requests.get(request);
    if (this.#closed || !own) throw Error("the request has ended");
    // The server answers later, and never before this function ends.
    const call = this.sink.call(request, line);
    if (this.#calls.has(call)) throw Error("the call exists already");
    const waiting = Promise.withResolvers();
    this.#calls.set(call, waiting);
    own.calls.add(call);
    waiting.promise.finally(() => own.calls.delete(call)).catch(() => {});
    return waiting.promise;
  }
  note(line) {
    if (!this.#closed) this.sink.note(line);
  }
  /** The code cannot reach the server any more. */
  close() {
    this.#closed = true;
    for (const { end } of this.requests.values()) end.resolve(true);
    for (const call of [...this.#calls.keys()]) this.#refuse(call);
  }
}

/** The isolates of one server. `loader` is the binding of the Worker Loader,
 * `outbound` gives the network of the package of a code, and `tables` the entry
 * to its tables. */
export class Isolates {
  constructor(loader, outbound, tables) {
    this.loader = loader;
    this.outbound = outbound;
    this.tables = tables;
  }
  open(code, sink) {
    return new Isolate(this, code, sink);
  }
}
