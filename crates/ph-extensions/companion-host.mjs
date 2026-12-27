// Runs the code of packages that needs Node, in processes of the program
// ph-extension-host. That is a companion container of a Worker, or a program
// beside it. The Rust side is src/isolate.rs, and src/companion.rs describes
// the messages.

const PROTOCOL = "ph-extension-host.2";
/** A process without a call ends after this time, and the connection with the
 * last one. Then nothing keeps the container awake. */
const PAUSE = 10_000;
/** A container that sleeps needs a few seconds. */
const CONNECT = 15_000;

/** One export of a package in a process of its own. `sink` is the part of the
 * server that gets its messages. */
class Session {
  used = Date.now();
  #send;
  #end;
  constructor(code, sink, send, end) {
    this.code = code;
    this.sink = sink;
    this.#send = send;
    this.#end = end;
  }
  request(_id, line) {
    this.#send(line);
  }
  answer(_call, line) {
    this.#send(line);
  }
  cancel(id) {
    this.#send(JSON.stringify({ id, cancel: true }));
  }
  close() {
    this.#end();
  }
}

/** The processes of one server. `dial` gives an open WebSocket for a protocol,
 * and it is only called while a call needs a process. */
export class Companion {
  #dial;
  #pause;
  #sessions = new Map();
  #next = 1;
  #socket;
  /** The connection that opens now, and what it has to send first. */
  #opening;
  #waiting = [];
  #timer;
  constructor(dial, pause = PAUSE) {
    this.#dial = dial;
    this.#pause = pause;
  }
  open(code, sink) {
    const number = this.#next++;
    const session = new Session(
      code,
      sink,
      (line) => {
        if (!this.#sessions.has(number)) return;
        session.used = Date.now();
        this.#send(`${number} ${line}`);
      },
      () => {
        if (!this.#sessions.delete(number)) return;
        if (this.#sessions.size)
          this.#send(JSON.stringify({ op: "stop", session: number }));
        else this.#leave();
      },
    );
    this.#sessions.set(number, session);
    this.#send(
      JSON.stringify({
        op: "start",
        session: number,
        package: code.digest,
        kind: code.kind,
        environment: JSON.parse(code.environment),
        heapMb: code.heapMb,
        limit: code.limit,
        log: code.log,
      }),
    );
    this.#timer ??= setTimeout(() => this.#rest(), this.#pause);
    return session;
  }
  #send(message) {
    if (this.#socket) return this.#socket.send(message);
    this.#waiting.push(message);
    if (!this.#opening) void this.#connect();
  }
  async #connect() {
    const opening = (this.#opening = {});
    const dialed = this.#dial(PROTOCOL);
    let late;
    let socket;
    try {
      const limit = new Promise((_, fail) => {
        const seconds = CONNECT / 1000;
        const text = `it did not answer in ${seconds} seconds`;
        late = setTimeout(() => fail(Error(text)), CONNECT);
      });
      socket = await Promise.race([dialed, limit]);
    } catch (error) {
      // It can still open after the limit.
      dialed.then(
        (socket) => socket.close(1000),
        () => {},
      );
      if (this.#opening === opening)
        this.#lost(`no companion: ${error?.message ?? error}`);
      return;
    } finally {
      clearTimeout(late);
    }
    // Nobody waits for it any more.
    if (this.#opening !== opening) return socket.close(1000);
    this.#opening = undefined;
    this.#socket = socket;
    const guard = (run) => {
      try {
        if (this.#socket === socket) run();
      } catch (error) {
        this.#lost(`the companion failed: ${error?.message ?? error}`);
      }
    };
    const lost = (why) => guard(() => this.#lost(why));
    socket.addEventListener("message", ({ data }) =>
      guard(() => this.#receive(data)),
    );
    socket.addEventListener("close", ({ code }) =>
      lost(`the connection to the companion ended (${code})`),
    );
    socket.addEventListener("error", () =>
      lost("the connection to the companion broke"),
    );
    guard(() => {
      for (const message of this.#waiting.splice(0)) socket.send(message);
    });
  }
  #receive(data) {
    if (!data.startsWith("{")) {
      const end = data.indexOf(" ");
      const session = this.#sessions.get(Number(data.slice(0, end)));
      if (!session) return;
      session.used = Date.now();
      return session.sink.message(data.slice(end + 1));
    }
    const message = JSON.parse(data);
    if (message.op === "leaving") return this.#farewell();
    if (message.op === "read") return this.#read(message);
    const session = this.#sessions.get(message.session);
    if (message.op === "log") session?.sink.log(message.level, message.text);
    if (message.op !== "ended") return;
    if (message.away) session?.sink.away(message.reason);
    else session?.sink.lost(message.reason);
  }
  #farewell() {
    for (const { sink } of [...this.#sessions.values()]) sink.leave();
  }
  /** Ends the processes that no call uses, before the server ends. A host plugin
   * can clean up first. */
  async leave(limit = 7000) {
    const end = Date.now() + limit;
    this.#farewell();
    while (this.#sessions.size && Date.now() < end)
      await new Promise((go) => setTimeout(go, 50));
  }
  /** Sends a file of a package: its digest, and then its content. */
  #read({ package: digest, file }) {
    const all = [...this.#sessions.values()];
    // Without one, the program has not heard yet that nobody needs it.
    const session = all.find(({ code }) => code.digest === digest);
    if (!session) return;
    session.used = Date.now();
    const content = session.code.file(file);
    const message = new Uint8Array(32 + content.length);
    message.set(file.match(/../g).map((byte) => parseInt(byte, 16)));
    message.set(content, 32);
    this.#socket.send(message);
  }
  /** Ends the processes that no call has used for some time. */
  #rest() {
    const now = Date.now();
    let next = this.#pause;
    for (const { used, sink } of this.#sessions.values()) {
      const left = used + this.#pause - now;
      if (left > 0) next = Math.min(next, left);
      // The server then closes the session.
      else sink.rest();
    }
    this.#timer = this.#sessions.size
      ? setTimeout(() => this.#rest(), next)
      : undefined;
  }
  /** Closes the connection, and with it all processes. */
  #leave() {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    this.#waiting = [];
    this.#opening = undefined;
    const socket = this.#socket;
    this.#socket = undefined;
    socket?.close(1000);
  }
  /** Every call that has no answer fails now, and the next one connects. */
  #lost(reason) {
    const sessions = [...this.#sessions.values()];
    this.#sessions.clear();
    this.#leave();
    for (const { sink } of sessions) sink.away(reason);
  }
}

/** Connects to the program through `fetcher`. Both have the same `token`, which
 * is never sent: the program gets a proof that works once. */
export function dialer(fetcher, token) {
  let last = 0;
  return async (protocol) => {
    last = Math.max(last + 1, Date.now());
    const text = new TextEncoder();
    const key = await crypto.subtle.importKey(
      "raw",
      text.encode(token),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"],
    );
    const code = new Uint8Array(
      await crypto.subtle.sign("HMAC", key, text.encode(String(last))),
    );
    const hex = [...code].map((byte) => byte.toString(16).padStart(2, "0"));
    return open(fetcher, protocol, `Bearer ${last}.${hex.join("")}`);
  };
}

/** Opens a WebSocket through `fetcher`. */
export async function open(fetcher, protocol, authorization) {
  const answer = await fetcher.fetch("http://companion/", {
    headers: {
      upgrade: "websocket",
      "sec-websocket-protocol": protocol,
      ...(authorization && { authorization }),
    },
  });
  const socket = answer.webSocket;
  if (!socket) {
    const why = (await answer.text()).slice(0, 200);
    const { status } = answer;
    throw Object.assign(Error(`it answered with ${status}. ${why}`), {
      status,
    });
  }
  socket.accept();
  return socket;
}
