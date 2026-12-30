// The Worker in front, which has no state, and the class of the object, which
// is one Switchboard. build.mjs puts both into one file.
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import {
  Companion as Processes,
  dialer,
  open,
} from "../../ph-extensions/companion-host.mjs";
import { Isolates } from "../../ph-extensions/isolate-host.mjs";
import { Busy, Files, receive } from "./files.mjs";
import { instance } from "./instance.js";
import * as log from "./log.mjs";
import { direct, isMade, isMoved, names, others, route } from "./objects.mjs";
import { missingPage } from "./page.mjs";
import module from "./ph_worker.wasm";
import quickjs from "./quickjs.wasm";
import { Engines } from "./quickjs.mjs";
import * as site from "./site.mjs";
import { Connections } from "./tables.mjs";

export { Companion } from "./companion.mjs";
export { Tables } from "./tables.mjs";

/** What the Worker in front gets instead of the reason. After it come the names
 * of what the deployment did not give, which are no secret. */
const NOT_STARTED = "the server did not start:";

/**
 * The version of the calls between the Worker in front and the object: the
 * headers and orders in this file, and the methods. During a deployment, each
 * of the two can be older for some minutes. So both take this version and the
 * one before, and a change of a call increases the number. Without a number it
 * is 0. A method cannot carry it, so one such as `connection`, which `Tables`
 * calls, keeps its arguments and its result.
 */
const CALLS = "ph-calls";
const VERSION = 1;
/** Whether the other side has a version that this one can work with. */
const known = (headers) => {
  const version = Number(headers.get(CALLS) ?? 0);
  return version === VERSION || version === VERSION - 1;
};
const unavailable = (code, message, wait, more) =>
  Response.json(
    { errors: [{ message, extensions: { code, ...more } }] },
    { status: 503, headers: { "retry-after": wait } },
  );
const updates = () =>
  unavailable(
    "SERVER_UPDATES",
    "A new version of the server is not everywhere yet. Ask again.",
    "5",
  );

/**
 * Why the last program of an object ended itself, and the work that ran then.
 * One that only gave its memory back is no crash, and has `renewed` here. The
 * next one starts in the same isolate and then reads it. A kill, a move and a
 * new version begin an isolate without it, so they never count as a crash. The
 * database could not keep it, because the platform undoes the writes of a turn
 * that ends so.
 */
const crashes = new Map();

/** A program never gives memory back, and the platform ends an object that has
 * 128 MB. So one with more than this starts again when nobody needs it. */
const FULL_MEMORY = 80 * 2 ** 20;
/** A program that is large from its start would do so again and again. */
const GROWTH = 24 * 2 ** 20;

/** The platform takes so much of an answer at once. */
const SMALL = 64 * 1024;

/** The processes of Node for this object, if the deployment has a container or
 * another program for them. */
function companion(env, name) {
  const own = env.COMPANION;
  const token = env.PH_COMPANION_TOKEN;
  // The object of the container has the token. A service also seems to have
  // each method.
  if (own?.constructor.name === "DurableObjectNamespace")
    return new Processes((protocol) =>
      open(own.get(own.idFromName(name)), protocol),
    );
  return own && token ? new Processes(dialer(own, token)) : undefined;
}

/** Where the store of an object moved to, without the program. */
function movedTo({ sql }) {
  const all = (text) => sql.exec(text).toArray();
  const table = "SELECT 1 FROM sqlite_master WHERE name='ph_store_kv'";
  if (!all(table).length) return;
  const [row] = all(
    "SELECT payload FROM ph_store_kv WHERE namespace='runtime.moved' AND entry_key='store'",
  );
  return row?.payload && JSON.parse(row.payload).to;
}

/** One Switchboard. Its store is the SQLite database of the object. */
export class Switchboard extends DurableObject {
  /** The program and its raw functions, for a class that extends this one. */
  server;
  exports;
  /** Takes the place of the server while an archive fills the store. */
  restore;
  /** Answers in place of the server while the store goes back. */
  #returns;
  /** The work that runs now, for the next start after a crash. */
  #current;
  /** Runs the models in JavaScript. */
  engines = new Engines(quickjs);
  /** After a start that failed, in milliseconds. */
  pause = 10 * 60_000;
  /** The calls of the platform that still run. */
  #running = 0;
  /** All of them until now. */
  #calls = 0;
  /** The object starts again when it has more bytes and nothing to do. */
  #most = FULL_MEMORY;
  /** The processes of Node beside this object. */
  #processes;
  /** The program wants to start again. */
  #stale = false;
  /** Of the packages to their tables. */
  #connections = new Connections();

  constructor(ctx, env) {
    super(ctx, env);
    // The platform answers the ping of a client, so the object can sleep on.
    ctx.setWebSocketAutoResponse(
      new WebSocketRequestResponsePair('{"type":"ping"}', '{"type":"pong"}'),
    );
    ctx.blockConcurrencyWhile(() => this.#open());
  }

  /** Starts the program on the store of this object. */
  async #open() {
    const { ctx, env } = this;
    if (env.PH_RETURN_TO) {
      this.#returns = await this.#return(Number(env.PH_RETURN_TO));
      return;
    }
    const name = ctx.id.toString();
    // Waiting requests then fail at once, and the next one starts a new object.
    const abort = (reason) => {
      log.error(`The server ended: ${reason}`);
      // The errors that follow the first one are only its result.
      if (!crashes.has(name))
        crashes.set(name, { crash: String(reason), work: this.#current });
      ctx.abort(reason);
    };
    const alarm = await ctx.storage.getAlarm();
    try {
      // Objects of one class can share an isolate, and a task of one must
      // never use the storage of another. So each has its own instance.
      const { Server, Restore, exports } = instance(module, abort);
      this.exports = exports;
      const settings = JSON.stringify(env.PH_CONFIG ?? {});
      this.#processes = companion(env, name);
      const { home, ...objects } = others(env, ctx.id, named(env));
      const host = {
        ...objects,
        sockets: ctx
          .getWebSockets()
          .filter((socket) => socket.readyState === WebSocket.OPEN)
          .map((socket) => [ctx.getTags(socket)[0], socket]),
        accept(name) {
          const pair = new WebSocketPair();
          ctx.acceptWebSocket(pair[1], [name]);
          return [pair[0], pair[1]];
        },
        abort,
        restart: () => ctx.abort("the server starts again for an archive"),
        name,
        // The program must not wait for a call that comes back into it.
        wake: () => this.#work(),
        renew: () => (this.#stale = true),
        quickjs: this.engines,
        isolates:
          env.LOADER &&
          new Isolates(env.LOADER, this.#network(name), this.#tables(name)),
        tables: Boolean(ctx.exports.Tables),
        // It connects when a call needs it, and only if the settings ask for it.
        companion: this.#processes,
        packages: await this.packages(),
        site: await site.published(env),
        runs: (now) => (this.#current = now),
        alarm: alarm ?? undefined,
        files: env.PH_ATTACHMENTS && new Files(env.PH_ATTACHMENTS, name),
        uploads:
          env.PH_ATTACHMENTS &&
          new Files(
            env.PH_ATTACHMENTS,
            objects.objects > 1 ? home : name,
            "packages",
          ),
        segments:
          env.PH_ATTACHMENTS && new Files(env.PH_ATTACHMENTS, name, "segments"),
        renewed: false,
        ...crashes.get(name),
      };
      crashes.delete(name);
      const storage = this.storage(ctx.storage);
      const start = (kind) => kind.open(storage, settings, env, host);
      this.restore = undefined;
      try {
        this.server = await start(Server);
        this.#most = Math.max(FULL_MEMORY, this.#memory() + GROWTH);
      } catch (error) {
        if (!error?.unfinished) throw error;
        this.restore = await start(Restore);
      }
    } catch (error) {
      log.error(`The server did not start: ${error?.message ?? error}`);
      // The platform gives up an alarm after some errors. The work must go on
      // when somebody has corrected the settings.
      if (alarm !== null) {
        await ctx.storage.setAlarm(Date.now() + this.pause);
        await ctx.storage.sync();
      }
      throw Error([NOT_STARTED, ...(error?.missing ?? [])].join(" "));
    }
  }

  /**
   * `ph-rs cloud rollback` deploys this with a moment, in milliseconds since
   * 1970. The platform takes the store back to it before the next start of the
   * object, which is the one of the earlier version. This one starts nothing
   * and writes nothing, because it would change the form of the store again.
   */
  async #return(to) {
    const recovery = this.recovery();
    let [code, message] = [
      "SERVER_RETURNS",
      "The operator takes the server back to an earlier version. Ask again later.",
    ];
    const moved = movedTo(this.ctx.storage);
    if (moved) {
      // The new server has the store since then, and both would take changes.
      const message = `The store moved to ${moved}. Move it back with \`ph-rs cloud move\` first.`;
      log.error(message);
      return () => unavailable("SERVER_CANNOT_RETURN", message, "60", { to });
    }
    if (names(this.env, named(this.env)).length > 1) {
      // One after the other, they could end at different moments.
      const message =
        "The stores of several objects cannot go back together. Deploy the newer version again.";
      log.error(message);
      return () => unavailable("SERVER_CANNOT_RETURN", message, "60", { to });
    }
    try {
      const undo = await recovery.set(await recovery.find(to));
      log.warn(
        `The store goes back to ${new Date(to).toISOString()} with the next start. The bookmark of the present store is ${undo}`,
      );
    } catch (error) {
      code = "SERVER_CANNOT_RETURN";
      message = `The platform does not have the store of this moment: ${error?.message ?? error}`;
      log.error(message);
    }
    return () => unavailable(code, message, "60", { to });
  }
  /** The point-in-time recovery of the platform. A local one has none, so a
   * test puts its own in place of it. */
  recovery() {
    const { storage } = this.ctx;
    return {
      find: (time) => storage.getBookmarkForTime(time),
      set: (bookmark) => storage.onNextSessionRestoreBookmark(bookmark),
    };
  }

  /** Whether the object still waits for its archive. The first call after the
   * end of the archive starts the server. */
  async #restores() {
    if (this.restore?.ended())
      await this.ctx.blockConcurrencyWhile(async () => {
        if (this.restore) await this.#open();
      });
    return this.restore !== undefined;
  }

  /**
   * The packages that the deployment brings with it, for a class that extends
   * this one. Each has the bytes of its `powerhouse.json` as `manifest`, and
   * `file(path)` gives the bytes of a file. Administrators upload the others.
   */
  async packages() {
    return [];
  }

  /** The network of the isolates of this object. */
  #network(object) {
    const { Gateway } = this.ctx.exports;
    return ({ package: name, network }) =>
      Gateway({ props: { object, package: name, network } });
  }

  /** The tables of the packages, for the isolates of this object. */
  #tables(object) {
    const { Tables } = this.ctx.exports;
    return ({ package: name, tables }) =>
      Tables({ props: { ...JSON.parse(tables), object, package: name } });
  }

  /** `Tables` asks this for each connection, and gives it back. */
  connection(name) {
    return this.#connections.take(name);
  }

  /** `Gateway` asks this. The program has the rules for the addresses. */
  refusal(url, network) {
    return this.server.refusal(url, network);
  }

  /** Another object asks this, or the Worker in front, where a drive is. The
   * platform gives this method to nobody else. */
  async ask(question) {
    if (this.#returns || (await this.#restores()))
      throw Error("the object has no store at the moment");
    const answer = await this.#during(() => this.server.answer(question));
    this.#work();
    return answer;
  }

  /** The Worker in front asks this for the configuration of the Connect site.
   * Without an answer, a request tells the client why. */
  async configuration() {
    if (this.#returns || (await this.#restores())) return;
    const text = this.server.configuration();
    this.#work();
    return text && JSON.parse(text);
  }

  /** The bytes that the program and the models in JavaScript hold. */
  #memory() {
    return this.exports.memory.buffer.byteLength + this.engines.size;
  }

  /** Nothing would miss this program if it ended now. */
  #idle() {
    const open = ({ readyState }) => readyState === WebSocket.OPEN;
    // Clients can keep their sockets open for ever, and they connect again.
    const watched = !this.#stale && this.ctx.getWebSockets().some(open);
    const used = this.#running || watched;
    return !used && this.server.idle();
  }

  /** Runs something that the end of the program would cut off. */
  async #during(run) {
    this.#running++;
    this.#calls++;
    try {
      return await run();
    } finally {
      this.#running--;
    }
  }

  /** The work that a request leaves goes on after its answer. */
  #work() {
    const work = this.#during(() => this.server.work());
    this.ctx.waitUntil(work.then(() => this.#rest()));
  }

  /** What comes before a sleep. */
  #rest() {
    const rest = this.server.rest();
    this.ctx.waitUntil(rest.then(() => this.#renew()));
  }

  /** Ends the object if it holds too much memory, or if the program wants that.
   * The next call starts it. */
  async #renew() {
    // An object that restores an archive needs little memory for each part.
    if (this.restore || this.#returns) return;
    if (!this.#stale && this.#memory() <= this.#most) return;
    // The end of that rest comes here again.
    this.server.hurry();
    if (!this.#idle()) return;
    // The next program must find everything, also the alarm. And the last bytes
    // of an answer can still be on their way. A call that comes meanwhile does
    // all of this again at its end.
    const calls = this.#calls;
    await this.ctx.storage.sync();
    await new Promise((go) => setTimeout(go, 1000));
    // A server with many clients is never quiet for so long.
    const quiet = this.#stale || calls === this.#calls;
    if (!quiet || !this.#idle()) return;
    await this.#processes?.leave();
    if (!this.#idle()) return;
    const size = Math.round(this.#memory() / 2 ** 20);
    const reason = this.#stale ? "has new host plugins" : `holds ${size} MB`;
    log.info(`The server starts again, because it ${reason}`);
    crashes.set(this.ctx.id.toString(), { renewed: true });
    this.ctx.abort(`the server starts again, because it ${reason}`);
  }

  /** The same answer. The object counts as used until the client has it. */
  #sending(answer, method) {
    const { status, headers } = answer;
    const length = headers.get("content-length");
    if (!answer.body || method === "HEAD" || (length && length <= SMALL))
      return answer;
    const { readable, writable } = length
      ? new FixedLengthStream(Number(length))
      : new IdentityTransformStream();
    const sent = this.#during(() => answer.body.pipeTo(writable));
    // A client that leaves is no mistake.
    this.ctx.waitUntil(sent.catch(() => {}).then(() => this.#renew()));
    return new Response(readable, { status, headers, encodeBody: "manual" });
  }

  /** The storage for the program. A test puts its own functions around it. */
  storage(storage) {
    return storage;
  }

  /** The platform calls this, also when no request comes. */
  async alarm(info) {
    if (this.#returns || (await this.#restores())) return;
    await this.#during(() => this.server.alarm(info?.scheduledTime));
    this.#rest();
  }

  async fetch(request) {
    if (this.#returns) return this.#returns();
    if (!known(request.headers)) return updates();
    if (await this.#restores()) {
      // The server can take its place before the end of this call.
      const { restore } = this;
      const answer = await restore.fetch(request);
      // The server has work to do, also if nobody asks it.
      if (restore.ended()) await this.ctx.storage.setAlarm(Date.now() + 1000);
      return answer;
    }
    const answer = await this.#during(() => this.server.fetch(request));
    this.#work();
    const { headers } = answer;
    if (headers.has(STREAM) || headers.has(FILE)) headers.set(CALLS, VERSION);
    return this.#sending(answer, request.method);
  }

  async webSocketMessage(socket, message) {
    if (this.#returns || (await this.#restores())) return socket.close(1012);
    // The object sleeps only after the end of this.
    const [name] = this.ctx.getTags(socket);
    await this.#during(() => this.server.message(name, message));
    this.#work();
  }

  webSocketClose(socket, code, reason) {
    this.webSocketError(socket);
    // The platform does not answer the client, whose socket would stay open.
    try {
      // This code says that the client named none, and nobody can send it.
      if (code === 1005) socket.close();
      else socket.close(code, reason);
    } catch {
      // The connection is gone already.
    }
  }

  webSocketError(socket) {
    this.server?.closed(this.ctx.getTags(socket)[0]);
    this.ctx.waitUntil(this.#renew());
  }
}

/**
 * The only way of package code to the network. The platform also calls it again
 * for each redirect that the code follows.
 */
export class Gateway extends WorkerEntrypoint {
  async fetch(request) {
    const { object, package: name, network } = this.ctx.props;
    const objects = this.env.SWITCHBOARD;
    const server = objects.get(objects.idFromString(object));
    const refused = await server.refusal(request.url, network);
    // A path or a query can have a secret.
    const line = `${name} sent ${request.method} to ${new URL(request.url).host}`;
    if (refused) {
      log.warn(`${line}, refused: ${refused}`);
      throw Error(`Egress denied: ${refused}`);
    }
    // The package may not choose how the platform sends the request.
    const answer = await fetch(
      new Request(request, { redirect: "manual", cf: {} }),
    );
    log.info(`${line}: ${answer.status}`);
    return answer;
  }
  /** A socket shows only an address, and no request. */
  connect() {
    throw Error("Egress denied: a package cannot open a socket in a Worker");
  }
}

/** A caller can send these headers too, so nobody may believe them. */
const PROXY =
  /^(forwarded|x-forwarded-.*|x-real-ip|ph-stream|ph-file|ph-calls)$/;

/** The object gives the ticket of an event stream in this header. */
const STREAM = "ph-stream";
/** How often a silent event stream says that it is still alive. Only such a
 * write shows that the client left. */
const KEEP_ALIVE = 15_000;
/** The object waits with more events while a client has so many bytes to take. */
const FULL = 1024 * 1024;

/**
 * The body of an event stream. It ends here, and not in the object, because an
 * open answer would keep the object awake. A socket does not.
 */
async function events(object, ticket) {
  const { webSocket: socket, headers } = await object.fetch("https://object/", {
    headers: { upgrade: "websocket", [STREAM]: ticket, [CALLS]: VERSION },
  });
  if (!socket) throw Error("the object does not know the event stream");
  const { readable, writable } = new TransformStream();
  const writer = writable.getWriter();
  const encoder = new TextEncoder();
  let [waiting, full] = [0, false];
  const write = async (text) => {
    const block = encoder.encode(text);
    waiting += block.length;
    if (!full && waiting > FULL) {
      full = true;
      socket.send("slow");
    }
    try {
      await writer.write(block);
    } catch {
      // The client left.
      clearInterval(alive);
      socket.close(1000);
    }
    waiting -= block.length;
    if (full && !waiting) {
      full = false;
      if (socket.readyState === WebSocket.OPEN) socket.send("ready");
    }
  };
  const alive = setInterval(() => waiting || write(":\n\n"), KEEP_ALIVE);
  socket.addEventListener("message", ({ data }) => void write(data));
  socket.addEventListener("close", ({ code }) => {
    clearInterval(alive);
    // The answer began before its operation ran.
    isMade("POST", 200);
    // Without a good end, the client has to know that it missed something.
    const end = code === 1000 ? writer.close() : writer.abort("restarted");
    end.catch(() => {});
  });
  socket.accept();
  // The call for this message lasts until the end of the stream.
  if (headers.has(STREAM)) socket.send("ready");
  return readable;
}

/** The Worker in front asks for an order about a file in this header and gets
 * it there, and it tells about the upload with it. */
const FILE = "ph-file";
/** The routes whose bytes go between the client and the bucket. */
const FILES = {
  PUT: {
    path: /\/attachments\/reservations\/[^/]+$/,
    route: "/attachments/reservations/{id}",
  },
  GET: { path: /\/attachments\/[^/]+$/, route: "/attachments/{hash}" },
};

/** Asks the object about a file, and moves the bytes as it says. */
async function file(objects, id, request, headers, files) {
  const { url, method } = request;
  const upload = method === "PUT";
  const began = Date.now();
  const told = (answer) => {
    log.request(method, FILES[method].route, answer.status, began);
    return answer;
  };
  const length = Number(headers.get("content-length") ?? NaN);
  if (upload)
    for (const name of ["content-length", "transfer-encoding", "expect"])
      headers.delete(name);
  const ask = (report) => {
    headers.set(FILE, JSON.stringify(report));
    return objects.get(id).fetch(new Request(url, { method, headers }));
  };
  /** The object can end while the bytes move. The next one knows the order. */
  const tell = async (report) => {
    for (let n = 1; ; n++) {
      try {
        const answer = await ask(report);
        if (answer.status !== 503 || n === 4) return answer;
        await answer.body?.cancel();
      } catch (error) {
        if (n === 4) throw error;
      }
      await new Promise((go) => setTimeout(go, n * 500));
    }
  };
  const answer = await ask({
    kind: "ask",
    length: upload && Number.isSafeInteger(length) ? length : null,
  });
  const order = JSON.parse(answer.headers.get(FILE));
  if (!order) return answer;
  if (!known(answer.headers)) return told(updates());
  if (upload) {
    const { name } = order;
    let done;
    try {
      done = await receive(files, request.body, order, async () => {
        const { status } = await tell({ kind: "moves", name });
        if (status === 404) throw Error("the reservation ended");
      });
    } catch (error) {
      log.error(`An upload ended early: ${error?.message ?? error}`);
      await tell({ kind: "failed", name });
      const [status, message] =
        error instanceof Busy
          ? [503, "Too many uploads without a size. Announce it, or wait"]
          : [408, "The upload ended early"];
      return told(
        Response.json(
          { error: message },
          { status, headers: { "cache-control": "no-store" } },
        ),
      );
    }
    return told(await tell({ kind: "done", name, ...done }));
  }
  const found = await files.open(order.name);
  if (found?.size !== order.size) {
    log.error(`The bucket does not have the file ${order.name}`);
    await found?.body.cancel();
    return told(
      Response.json(
        { error: "Internal error" },
        { status: 500, headers: { "cache-control": "no-store" } },
      ),
    );
  }
  const own = new Headers(answer.headers);
  own.delete(FILE);
  own.delete(CALLS);
  return told(new Response(found.body, { headers: own }));
}

/** Gives the request to the object with this name. */
export async function forward(request, env, name, ctx) {
  const url = new URL(request.url);
  const began = Date.now();
  const headers = new Headers(request.headers);
  for (const name of [...headers.keys()])
    if (PROXY.test(name)) headers.delete(name);
  // The platform writes the address of the client, also over one of a caller.
  const address = headers.get("cf-connecting-ip");
  if (address) headers.set("x-forwarded-for", address);
  headers.set(CALLS, VERSION);
  headers.set("x-forwarded-host", url.host);
  headers.set("x-forwarded-proto", url.protocol.slice(0, -1));
  const objects = env.SWITCHBOARD;
  try {
    const ids = names(env, name).map((name) => objects.idFromName(name));
    let id = ids[0];
    let place = {};
    const chosen = ids.length > 1 && direct(url, ids);
    if (chosen instanceof Response) return chosen;
    if (chosen) {
      id = ids[chosen.object];
      url.pathname = chosen.path;
      request = new Request(url, request);
    } else {
      const found = await site.answer(request, env, name, () =>
        objects.get(id).configuration(),
      );
      if (found) return found;
      if (ids.length > 1) {
        place = await route(request, url, headers, objects, ids);
        if (place instanceof Response) return place;
        id = ids[place.to];
      }
    }
    const bucket = env.PH_ATTACHMENTS;
    if (bucket && FILES[request.method]?.path.test(url.pathname)) {
      const files = new Files(bucket, id.toString());
      const answer = file(objects, id, request, headers, files);
      // The object also has to know it if the client left.
      ctx.waitUntil(answer.catch(() => {}));
      const moved = await isMoved(place, (await answer).status, objects, ids);
      return moved ?? (await answer);
    }
    const object = objects.get(id);
    // The bodies are streams in both directions.
    const answer = await object.fetch(new Request(request, { headers }));
    const moved = await isMoved(place, answer.status, objects, ids);
    if (moved) return moved;
    isMade(request.method, answer.status);
    const ticket = answer.headers.get(STREAM);
    if (!ticket) return answer;
    if (!known(answer.headers)) return updates();
    const own = new Headers(answer.headers);
    own.delete(STREAM);
    own.delete(CALLS);
    return new Response(await events(object, ticket), { headers: own });
  } catch (error) {
    // The reason is for the operator, and the object wrote it into the log.
    const text = String(error?.message ?? error);
    log.error(`No answer from the object: ${text}`);
    log.request(request.method, "(no answer)", 503, began);
    const stopped = text.startsWith(NOT_STARTED);
    const names = stopped ? text.slice(NOT_STARTED.length) : "";
    const missing = names.split(" ").filter(Boolean);
    if (missing.length && request.headers.get("accept")?.includes("text/html"))
      return missingPage(missing, url.origin);
    const [code, message, wait] = missing.length
      ? [
          "SERVER_NOT_STARTED",
          `The server did not start. The deployment needs ${missing.join(", ")}.`,
          "60",
        ]
      : stopped
        ? [
            "SERVER_NOT_STARTED",
            "The server did not start. Its log has the reason.",
            "60",
          ]
        : [
            "SERVER_RESTARTED",
            "The server ended before it answered. Ask again, and read the document first if this was an edit.",
            "1",
          ];
    return unavailable(code, message, wait);
  }
}

/** The name of the first object. It comes from the deployment, and never from a
 * caller. */
const named = (env) => env.PH_SWITCHBOARD_NAME || "switchboard";

export default {
  fetch: (request, env, ctx) => forward(request, env, named(env), ctx),
};
