// The database process of one package. It alone opens the storage, so the
// processes of a package can share a PGlite directory that allows one owner.
// `database.rs` writes the settings to stdin. The process ends with stdin.
import { createServer } from "node:net";
import { createInterface } from "node:readline";
import { once } from "node:events";
import { mkdirSync, readdirSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { DatabaseSync } from "node:sqlite";
import { deserialize, serialize } from "node:v8";

/** A transaction that sends nothing for this long blocks the others. */
const IDLE_MS = 60_000;
/** Another server can still be closing the same directory. */
const LOCK_MS = 15_000;
/** Then the process ends even if a query or the opening hangs. */
const CLOSE_MS = 30_000;
const MAX_FRAME = 256 * 1024 * 1024;

// The server may be gone, so remove the folder of the socket here too.
process.on("exit", () => {
  if (process.platform !== "win32" && config)
    rmSync(dirname(config.path), { recursive: true, force: true });
});
const lines = createInterface({ input: process.stdin });
let config, database;
let closing = false;
// The host can go while the storage still opens. Nobody else would end this
// process then, and it would keep the directory.
lines.on("close", () => {
  closing = true;
  setTimeout(() => process.exit(1), CLOSE_MS).unref();
  if (database) close();
});
const [first] = await once(lines, "line");
config = JSON.parse(first);

/** The package may only have the library through the Reactor packages. */
async function load(name) {
  try {
    return await import(name);
  } catch (error) {
    if (error.code !== "ERR_MODULE_NOT_FOUND") throw error;
    const reactor = import.meta.resolve("@powerhousedao/reactor");
    return import(import.meta.resolve(name, reactor));
  }
}

async function take(lock) {
  const last = Date.now() + LOCK_MS;
  for (;;) {
    if (closing) process.exit();
    try {
      return lock.exec("BEGIN EXCLUSIVE");
    } catch (error) {
      const SQLITE_BUSY = 5;
      if (error.errcode !== SQLITE_BUSY || Date.now() > last) throw error;
    }
    await sleep(100);
  }
}
async function openDirectory(directory) {
  const { PGlite } = await load("@electric-sql/pglite");
  let data;
  if (directory) {
    data = join(directory, "data");
    mkdirSync(data, { recursive: true, mode: 0o700 });
    // The system drops the lock when this process ends, however it ends.
    const lock = new DatabaseSync(join(directory, "lock.sqlite"));
    await take(lock);
    process.on("exit", () => lock.close());
    // PGlite leaves these files, and they can stop the next start.
    rmSync(join(data, "postmaster.pid"), { force: true });
    const logs = join(data, "pg_wal");
    for (const name of readdirSync(data).includes("pg_wal")
      ? readdirSync(logs)
      : [])
      if (name.startsWith("xlogtemp.")) rmSync(join(logs, name));
  }
  const db = new PGlite({
    dataDir: data,
    // PGlite writes a Date in UTC, so a `timestamp` must be read as UTC.
    parsers: { 1114: (text) => new Date(text.replace(" ", "T") + "Z") },
  });
  await db.waitReady;
  let last = Promise.resolve();
  return {
    // PGlite has one session. A caller has it until the end of its transaction.
    async acquire() {
      const before = last;
      let release;
      last = new Promise((resolve) => (release = resolve));
      await before;
      return {
        async query(text, values) {
          try {
            // COMMIT after a failed statement would roll back without an error.
            if (/^\s*commit\s*;?\s*$/i.test(text)) {
              await db.exec("select 1; commit");
              return { command: "COMMIT", rows: [] };
            }
            const { rows, affectedRows } = await db.query(text, values);
            const command = affectedRows ? "UPDATE" : "SELECT";
            return { command, rowCount: affectedRows ?? 0, rows };
          } catch (error) {
            if (!error?.code) await alive(db, error);
            throw error;
          }
        },
        async release() {
          try {
            if (db.isInTransaction()) await db.exec("rollback");
          } catch (error) {
            broken(error);
          }
          release();
        },
      };
    },
    close: () => db.close(),
  };
}
function broken(error) {
  console.error("The database failed and starts again:", error);
  process.exit(1);
}
/** An error without an SQL code can be a bad parameter or a dead database. */
async function alive(db, error) {
  try {
    await db.query("select 1");
  } catch (failure) {
    if (failure?.code !== "25P02") broken(error);
  }
}

/**
 * Read `sslmode` as the Reactor does for the same URL. `pg` alone would use no
 * TLS without it, and check a certificate for every other mode.
 */
function connection(url) {
  const plain = { connectionString: url };
  if (!URL.canParse(url)) return { target: plain };
  const parsed = new URL(url);
  const mode =
    parsed.searchParams.get("sslmode") ?? process.env.PGSSLMODE ?? "prefer";
  if (parsed.searchParams.has("sslrootcert") || mode.startsWith("verify-"))
    return { target: plain };
  parsed.searchParams.delete("sslmode");
  const encrypted = ["prefer", "require"].includes(mode);
  return {
    target: {
      connectionString: parsed.href,
      ssl: encrypted && { rejectUnauthorized: false },
    },
    optional: mode === "prefer",
  };
}
/** Statements that change the connection for its next user. */
const settings = /(^|;)\s*(set|reset|discard)\b|\b(set_config|search_path)\b/i;
async function openServer({ url, schema, name }) {
  const { default: pg } = await load("pg");
  const { target, optional } = connection(url);
  const pool = new pg.Pool({
    ...target,
    max: 4,
    connectionTimeoutMillis: 5000,
    application_name: "powerhouse-package/" + name,
  });
  pool.on("error", (error) => console.error("A connection closed:", error));
  async function connect() {
    try {
      return await pool.connect();
    } catch (error) {
      if (!optional || !/not support SSL/.test(error.message)) throw error;
      pool.options.ssl = false;
      return pool.connect();
    }
  }
  const known = new WeakMap();
  async function prepare(client) {
    const state = { status: undefined };
    client.on("error", () => {});
    client.connection?.on("readyForQuery", (message) => {
      state.status = message.status;
    });
    try {
      await client.query(`create schema if not exists "${schema}"`);
    } catch (error) {
      // Another server created it at the same moment.
      if (!["23505", "42P06"].includes(error.code)) throw error;
    }
    await client.query(`set search_path to "${schema}"`);
    known.set(client, state);
    return state;
  }
  return {
    async acquire() {
      let client, state;
      try {
        client = await connect();
        state = known.get(client) ?? (await prepare(client));
      } catch (error) {
        client?.release(true);
        console.error("The database is not available:", error);
        throw new Error(
          "The database of the package is not available. The log of the server has the reason",
        );
      }
      let changed = false;
      return {
        async query(text, values) {
          // The next user of this connection must not get these settings.
          changed ||= settings.test(text);
          const result = await client.query(text, values);
          const { command, rowCount, rows } = [result].flat().at(-1);
          return { command, rowCount, rows };
        },
        async release() {
          client.release(changed || state.status !== "I");
        },
      };
    },
    close: () => pool.end(),
  };
}

const errorFields = [
  "code",
  "detail",
  "hint",
  "severity",
  "position",
  "schema",
  "table",
  "column",
  "dataType",
  "constraint",
  "where",
  "routine",
];
function describe(error) {
  const known = { message: String(error?.message ?? error) };
  for (const field of errorFields)
    if (typeof error?.[field] === "string") known[field] = error[field];
  return known;
}

/** One client session: at most one leased connection, used in order. */
class Session {
  #tail = Promise.resolve();
  #lease;
  #timer;
  #ended;
  constructor(database) {
    this.database = database;
  }
  #next(work) {
    const result = this.#tail.then(work);
    this.#tail = result.catch(() => {});
    return result;
  }
  query({ text, values }) {
    clearTimeout(this.#timer);
    return this.#next(async () => {
      clearTimeout(this.#timer);
      if (this.#ended) throw new Error(this.#ended);
      this.#lease ??= await this.database.acquire();
      try {
        return await this.#lease.query(text, values);
      } finally {
        this.#timer = setTimeout(() => {
          this.end("The transaction was idle for too long");
        }, IDLE_MS).unref();
      }
    });
  }
  end(reason = "The connection was released") {
    clearTimeout(this.#timer);
    return this.#next(async () => {
      clearTimeout(this.#timer);
      this.#ended ??= reason;
      const lease = this.#lease;
      this.#lease = undefined;
      await lease?.release();
    });
  }
}

const live = new Set();
function serve(socket, database) {
  const sessions = new Map();
  let trusted = false,
    received = [],
    size = 0,
    wanted = 4;
  live.add(sessions);
  function send(message) {
    const body = serialize(message);
    const head = Buffer.alloc(4);
    head.writeUInt32BE(body.length);
    socket.write(Buffer.concat([head, body]));
  }
  async function handle({ id, session, query, token }) {
    if (!trusted) {
      trusted = token === config.token;
      if (!trusted) socket.destroy();
      return;
    }
    if (!query) {
      const ended = sessions.get(session);
      sessions.delete(session);
      return ended?.end();
    }
    if (!sessions.has(session)) sessions.set(session, new Session(database));
    try {
      const value = await sessions.get(session).query(query);
      send({ id, value });
    } catch (error) {
      send({ id, error: describe(error) });
    }
  }
  let head = true;
  socket.on("data", (chunk) => {
    received.push(chunk);
    size += chunk.length;
    while (size >= wanted) {
      const bytes = Buffer.concat(received);
      const frame = bytes.subarray(0, wanted);
      received = [bytes.subarray(wanted)];
      size -= wanted;
      if (head) {
        wanted = frame.readUInt32BE();
        if (wanted > MAX_FRAME) return socket.destroy();
      } else {
        wanted = 4;
        void handle(deserialize(frame));
      }
      head = !head;
    }
  });
  socket.on("error", () => {});
  socket.on("close", () => {
    const ends = [...sessions.values()].map((session) => session.end());
    void Promise.all(ends).then(() => live.delete(sessions));
  });
}

const storage = config.url
  ? await openServer(config)
  : await openDirectory(config.directory);
const server = createServer((socket) => {
  if (closing) return socket.destroy();
  sockets.add(socket);
  socket.on("close", () => sockets.delete(socket));
  serve(socket, storage);
});
const sockets = new Set();
async function close() {
  try {
    server.close();
    for (const socket of sockets) socket.destroy();
    while (live.size) await sleep(10);
    await database.close();
    process.exit(0);
  } catch (error) {
    console.error("The database did not close:", error);
    process.exit(1);
  }
}
database = storage;
if (closing) await close();
server.listen(config.path, () => process.stdout.write("ready\n"));
