// The Worker, with a class that also shows its inside and breaks on request.
// Only the tests have this entry. A test gives the names of the bindings
// `TEST_...` to its host.
import { RpcTarget } from "cloudflare:workers";
import worker, {
  Companion as Container,
  Switchboard as Base,
  Tables as Entry,
  forward,
} from "../js/worker.mjs";
import { forward as before } from "./front-0.mjs";

export { Gateway } from "../js/worker.mjs";

/** With `TEST_CUT`, the object ends each time that its tables have this many
 * more batches. Nobody then gets the answer of the last one. The next start
 * does not wait for the processors of the last object, which are gone. */
export class Tables extends Entry {
  async begin(options) {
    const begun = await super.begin(options);
    if (!options?.batch || begun.error) return begun;
    return { value: new Counted(begun.value, this) };
  }
}
let commits = 0;
class Counted extends RpcTarget {
  constructor(inner, { env, ctx }) {
    super();
    this.inner = inner;
    this.object = env.SWITCHBOARD.get(
      env.SWITCHBOARD.idFromString(ctx.props.object),
    );
    this.every = Number(env.TEST_CUT ?? Infinity);
  }
  statement(...args) {
    return this.inner.statement(...args);
  }
  settle(good) {
    return this.inner.settle(good);
  }
  async end(good) {
    const ended = await this.inner.end(good);
    if (ended.value?.command !== "COMMIT") return ended;
    console.log("tables commit");
    if (++commits % this.every === 0) await this.object.cut().catch(() => {});
    return ended;
  }
  [Symbol.dispose]() {
    this.inner[Symbol.dispose]();
  }
}

/** `TEST_SLEEP` has the milliseconds until its container sleeps. With
 * `TEST_CONTAINER`, a server at this address plays the container. */
export class Companion extends Container {
  sleepAfter = Number(this.env.TEST_SLEEP ?? 300_000);
  #fake = this.env.TEST_CONTAINER && new FakeContainer(this.env.TEST_CONTAINER);
  get container() {
    return this.#fake || super.container;
  }
}
class FakeContainer {
  running = false;
  #last = Promise.resolve();
  #address;
  constructor(address) {
    this.#address = address;
  }
  start(options) {
    if (this.running) throw Error("start() for a container that runs");
    this.running = true;
    this.#call("start", { method: "POST", body: JSON.stringify(options) });
  }
  async destroy() {
    await this.#call("destroy");
    this.running = false;
  }
  async setInactivityTimeout(time) {
    if (!(time > 0)) throw Error("not a time");
  }
  getTcpPort(port) {
    return {
      fetch: async (_, options) => {
        try {
          return await fetch(await this.#call(`port/${port}`), options);
        } finally {
          // The platform sees the end of a container without a call.
          this.running = (await this.#call("running")) === "true";
        }
      },
    };
  }
  /** Nobody waits for the start, but the calls after it do. */
  #call(name, options) {
    const call = async () =>
      (await fetch(`${this.#address}/${name}`, options)).text();
    return (this.#last = this.#last.then(call));
  }
}

// Equal for all objects of one isolate.
const isolate = Math.random();
/** The memory of each instance of the program. */
const memories = [];
let started = 0;

// An object with an open timer cannot sleep.
const timers = new Set();
const { setTimeout, clearTimeout } = globalThis;
globalThis.setTimeout = (run, ...rest) => {
  const id = setTimeout(
    (...values) => {
      timers.delete(id);
      run(...values);
    },
    ...rest,
  );
  timers.add(id);
  return id;
};
globalThis.clearTimeout = (id) => {
  timers.delete(id);
  clearTimeout(id);
};

// A package must not choose how the platform sends a request.
const { fetch } = globalThis;
globalThis.fetch = (request, ...rest) => {
  if (request.cf && Object.keys(request.cf).length)
    console.log("options of the platform:", JSON.stringify(request.cf));
  return fetch(request, ...rest);
};

/** `TEST_CLOCK` has a moment, the time that the clock of the program shows
 * then, and how fast it runs. The timers of the program do not change. */
const real = Date.now;
let [since, shown, factor] = [0, 0, 1];
Date.now = () => Math.floor(shown + (real() - since) * factor);
/** When the platform has this time of the program. */
const platform = (at) => since + (at - shown) / factor;

/** An edit with this name ends the program each time that it runs. With
 * `TEST_BUSY` it only fails, and then its job stays on the disk. */
const POISON = "Ends the program";

/** Work with a pause, as a step of a workflow has. Its state is on the disk. */
const DUTIES = {
  /** Ends five seconds after the commit that it sees first. */
  step(sql) {
    const row = sql.exec("SELECT at FROM test_steps").toArray()[0];
    const now = Date.now();
    if (!row) {
      sql.exec("INSERT INTO test_steps(at) VALUES (?)", now + 5000);
      console.log("step began");
    } else if (row.at === 0) return null;
    else if (row.at <= now) {
      sql.exec("UPDATE test_steps SET at = 0");
      console.log("step ended");
      return null;
    }
    return (row?.at ?? now + 5000) - now;
  },
  broken() {
    console.log("broken ran");
    throw Error("no luck");
  },
  often() {
    console.log("often ran");
    return 500;
  },
  /** Keeps the first round after each start busy for a while. */
  async slow() {
    await new Promise((done) => setTimeout(done, 1000));
    return null;
  },
  /** Needs more memory than there is. */
  fill(_, object) {
    console.log("fill ran");
    for (;;) object.exports.__wbindgen_malloc(2 ** 20, 8);
  },
  trap: (sql, object) => {
    console.log("trap ran");
    object.trap();
  },
};

/** What the log says when a run of a workflow has this status in the store. */
const RUN = [
  ['"WAITING"', "run waits"],
  ['"SUCCEEDED"', "run ended"],
];

/** The first call of this kind for a segment does its work and then never ends,
 * so that a test can kill the process there. */
function stopping(bucket, kind) {
  let stopped = false;
  const call = (name) =>
    async function (key, ...rest) {
      if (name === kind && key.startsWith("segments/") && !stopped) {
        stopped = true;
        const result = await bucket[name](key, ...rest);
        await result?.arrayBuffer?.();
        console.log("bucket stopped");
        await new Promise(() => {});
      }
      return bucket[name](key, ...rest);
    };
  const calls = ["put", "get", "delete"].map((name) => [name, call(name)]);
  const others = ["head", "list", "createMultipartUpload"];
  return {
    ...Object.fromEntries(calls),
    ...Object.fromEntries(
      others.map((n) => [n, (...args) => bucket[n](...args)]),
    ),
  };
}

export class Switchboard extends Base {
  constructor(ctx, env) {
    const { PH_ATTACHMENTS: bucket, TEST_BUCKET: kind } = env;
    if (bucket && kind)
      env = { ...env, PH_ATTACHMENTS: stopping(bucket, kind) };
    super(ctx, env);
  }
  number = ++started;
  begun = false;
  pause = 2000;
  /** With `TEST_PURGE`, the background work waits for `/test/purge`. The page
   * of a purge with this number then never ends, so that a test can kill the
   * process in the middle of its transaction. With `TEST_PAGE`, a page is
   * instead what writes a record with this text. */
  pages = 0;
  gate = new Promise((open) => (this.open = open));
  /** The models that a test gives in place of a storage. */
  async packages() {
    const bytes = (text) => Uint8Array.from(atob(text), (c) => c.charCodeAt(0));
    return (this.env.TEST_PACKAGES ?? []).map(({ manifest, files }) => ({
      manifest: bytes(manifest),
      file: (path) => files[path] && bytes(files[path]),
    }));
  }
  /** The platform of the tests has no recovery. This one only tells. */
  recovery() {
    const kind = this.env.TEST_RECOVERY;
    if (!kind) return super.recovery();
    return {
      async find(time) {
        if (kind === "gone") throw Error("no such moment");
        return `bookmark of ${time}`;
      },
      async set(bookmark) {
        console.log("next start:", bookmark);
        return "undo";
      },
    };
  }
  /** Called before the program starts. */
  storage(storage) {
    console.log("start");
    const { sql } = storage;
    sql.exec("CREATE TABLE IF NOT EXISTS test_steps(at INTEGER)");
    const [old] = sql.exec(
      "SELECT 1 FROM sqlite_master WHERE name = 'ph_store_kv'",
    );
    if (old && this.env.TEST_CUT)
      sql.exec(`UPDATE ph_store_kv
        SET payload = json_set(payload, '$.expiresAtMs', 0)
        WHERE namespace = '$ph/lease' AND payload LIKE '%expiresAtMs%'`);
    const soon = Number(this.env.TEST_ALARM ?? Infinity);
    const clock = this.env.TEST_CLOCK ?? "0 0 1";
    [since, shown, factor] = clock.split(" ").map(Number);
    const { TEST_SIZE } = this.env;
    return {
      sql: {
        get databaseSize() {
          return Number(TEST_SIZE ?? sql.databaseSize);
        },
        exec: (text, ...params) => {
          // The start that runs a kept subscription again ends the program.
          if (this.env.TEST_RESUME && text.startsWith("SELECT part"))
            this.trap();
          const has = (part) => params.some((p) => String(p).includes(part));
          const { TEST_PURGE, TEST_PAGE } = this.env;
          const page = TEST_PAGE
            ? text.startsWith("INSERT") && has(TEST_PAGE)
            : text.startsWith("DELETE FROM ph_store_events");
          if (TEST_PURGE && page && ++this.pages === TEST_PURGE) {
            sql.exec(text, ...params);
            console.log("page stopped");
            // For some minutes, in case nobody kills it.
            for (let n = 0; n < 1e11; n++);
          }
          if (text.startsWith("INSERT INTO ph_store_events") && has(POISON)) {
            if (!this.env.TEST_BUSY) this.trap();
            throw Error("The disk is busy");
          }
          if (has("workflow.runs"))
            for (const [status, line] of RUN)
              if (has(status))
                // A test can end the server when it sees the line.
                void Promise.resolve()
                  .then(() => storage.sync())
                  .then(() => console.log(line));
          return sql.exec(text, ...params);
        },
      },
      transactionSync: (work) => storage.transactionSync(work),
      sync: () => storage.sync(),
      // An alarm may come too early, so a test need not wait.
      setAlarm: (at) => {
        console.log("alarm set");
        return storage.setAlarm(Math.min(platform(at), real() + soon));
      },
      deleteAlarm: () => storage.deleteAlarm(),
    };
  }
  /** Adds the duties of the test after each start. */
  begin() {
    if (this.restore || !this.server) return;
    const names = this.begun ? undefined : this.env.TEST_DUTIES;
    if (!this.begun && this.env.TEST_PURGE) {
      const work = this.server.work.bind(this.server);
      this.server.work = () => this.gate.then(work);
    }
    this.begun = true;
    for (const name of names?.split(" ") ?? [])
      this.server.duty(`test/${name}`, async () =>
        DUTIES[name](this.ctx.storage.sql, this),
      );
  }
  async alarm(info) {
    console.log("alarm began");
    this.begin();
    if (this.env.TEST_PURGE) await this.gate;
    await super.alarm(info);
    console.log("alarm ended");
  }
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/test/usage")
      return Response.json({
        ...JSON.parse((this.restore ?? this.server).usage()),
        database: this.ctx.storage.sql.databaseSize,
        number: this.number,
        timers: timers.size,
        // The ones that the platform holds.
        held: this.ctx.getWebSockets().length,
        alarm: await this.ctx.storage.getAlarm(),
        isolate,
        engines: this.engines.size,
        instance: this.instance(),
      });
    if (pathname === "/test/body") {
      const { value } = await request.body.getReader().read();
      return new Response(value);
    }
    if (pathname === "/test/request")
      return Response.json({
        object: this.ctx.id.toString(),
        headers: Object.fromEntries(request.headers),
      });
    if (pathname === "/test/cases") {
      const suite = new Uint8Array(await request.arrayBuffer());
      return new Response(await this.server.cases(suite));
    }
    if (pathname === "/test/panic") return this.server.panic();
    if (pathname === "/test/invalidate") {
      await this.server.invalidate(await request.text());
      this.ctx.waitUntil(this.server.work());
      return new Response();
    }
    if (pathname === "/test/trap") return this.trap();
    if (pathname === "/test/purge") {
      this.open();
      this.ctx.waitUntil(this.server.work());
      return new Response();
    }
    if (pathname === "/test/grow") {
      // The program keeps what it once had.
      const { memory, __wbindgen_malloc, __wbindgen_free } = this.exports;
      const [parts, size] = [[], 2 ** 20];
      while (memory.buffer.byteLength < 88 * size)
        parts.push(__wbindgen_malloc(size, 8));
      for (const part of parts) __wbindgen_free(part, size, 8);
    }
    this.begin();
    return super.fetch(request);
  }
  instance() {
    const { memory } = this.exports;
    if (!memories.includes(memory)) memories.push(memory);
    return memories.indexOf(memory);
  }
  /** The platform moves the object, for example. */
  cut() {
    console.log("cut");
    this.ctx.abort("the test ends the object");
  }
  /** No memory has this alignment, so the module ends itself. */
  trap() {
    this.exports.__wbindgen_malloc(1, 3);
  }
}
export default {
  fetch(request, env, ctx) {
    if (request.headers.has("x-test-front"))
      return before(request, env, "switchboard", ctx);
    const name = request.headers.get("x-test-object");
    if (name) return forward(request, env, name, ctx);
    return worker.fetch(request, env, ctx);
  },
};
