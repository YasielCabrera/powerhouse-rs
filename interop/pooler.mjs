// A pooler in transaction mode in front of a PostgreSQL of postgres.mjs: the
// program PgBouncer, or a stand-in where it is not installed. Both give a
// connection of the database to a client only until the end of its transaction.
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import pg from "pg";
import { free } from "./postgres.mjs";

/** Connections for each role and database. The servers of a fleet want more. */
const SIZE = 6;

/** Starts one. `kind` is `pgbouncer` or `stand-in`. */
export function pooler(kind, postgres) {
  const kinds = { pgbouncer, "stand-in": standIn };
  if (!kinds[kind])
    throw Error(`A pooler is pgbouncer or stand-in, and not ${kind}`);
  return kinds[kind](postgres);
}

async function pgbouncer({ port: server, password }) {
  const folder = mkdtempSync(join(tmpdir(), "ph-pooler-"));
  const port = await free();
  const users = join(folder, "users.txt");
  writeFileSync(users, `"postgres" "${password}"\n`, { mode: 0o600 });
  const settings = join(folder, "pgbouncer.ini");
  const lines = [
    "[databases]",
    `* = host=127.0.0.1 port=${server}`,
    "[pgbouncer]",
    "listen_addr = 127.0.0.1",
    `listen_port = ${port}`,
    "unix_socket_dir =",
    "auth_type = scram-sha-256",
    `auth_file = ${users}`,
    "pool_mode = transaction",
    `default_pool_size = ${SIZE}`,
    "max_client_conn = 1000",
  ];
  writeFileSync(settings, lines.join("\n") + "\n");
  const child = spawn("pgbouncer", [settings], {
    stdio: ["ignore", "ignore", "pipe"],
  });
  let log = "";
  child.stderr.on("data", (data) => (log += data));
  const kill = () => child.kill("SIGKILL");
  process.once("exit", kill);
  let ended;
  const end = new Promise((done) => {
    child.once("error", (error) => done((ended = error)));
    child.once("close", () => done((ended ??= Error("it ended"))));
  });
  const stop = async () => {
    kill();
    await end;
    process.off("exit", kill);
    rmSync(folder, { recursive: true, force: true });
  };
  for (let left = 300; ; left--) {
    const socket = connect(port, "127.0.0.1");
    const open = await once(socket, "connect").then(
      () => true,
      () => false,
    );
    socket.destroy();
    if (open) break;
    if (ended || !left) {
      await stop();
      throw Error(`PgBouncer did not start: ${log}`, { cause: ended });
    }
    await delay(100);
  }
  return { port, stop };
}

/** Cuts a stream of the protocol into its messages. The first one of a client
 * has no kind. */
function messages(socket, start, on) {
  let rest = Buffer.alloc(0);
  socket.on("data", (data) => {
    rest = rest.length ? Buffer.concat([rest, data]) : data;
    for (;;) {
      const head = start ? 0 : 1;
      if (rest.length < head + 4) return;
      const size = head + rest.readUInt32BE(head);
      if (rest.length < size) return;
      const message = rest.subarray(0, size);
      rest = rest.subarray(size);
      on(message, start);
      start = false;
    }
  });
}
const packet = (kind, body) => {
  const head = Buffer.alloc(5);
  head.write(kind);
  head.writeUInt32BE(body.length + 4, 1);
  return Buffer.concat([head, body]);
};
const AUTHENTICATED = packet("R", Buffer.alloc(4));
const ASK_PASSWORD = packet("R", Buffer.from([0, 0, 0, 3]));
const READY = packet("Z", Buffer.from("I"));
/** Takes everything of the session away, so that a client that needs it in its
 * next transaction fails here. */
const DISCARD = packet("Q", Buffer.from("DISCARD ALL\0"));
const IDLE = "I".charCodeAt(0);

async function standIn(postgres) {
  const pools = new Map();
  const sockets = new Set();
  /** The connections to one database, and the clients that wait for one. */
  const pool = (role, database) => {
    const name = `${role}/${database}`;
    if (!pools.has(name))
      pools.set(name, {
        url: postgres.url(role, database),
        idle: [],
        waiting: [],
        open: 0,
        said: undefined,
      });
    return pools.get(name);
  };
  /** One more connection. The driver signs in and then passes on messages.
   * Gives what the database said about itself. */
  async function open(own) {
    own.open++;
    const said = [];
    const client = new pg.Client(own.url);
    client.on("error", () => {});
    client.connection.on("parameterStatus", (status) => {
      const { parameterName, parameterValue } = status;
      said.push(
        packet("S", Buffer.from(`${parameterName}\0${parameterValue}\0`)),
      );
    });
    try {
      await client.connect();
    } catch (error) {
      own.open--;
      throw error;
    }
    const { stream } = client.connection;
    stream.removeAllListeners("data");
    const backend = { stream, client: undefined, cleaning: false };
    sockets.add(stream);
    stream.on("close", () => {
      sockets.delete(stream);
      own.open--;
      own.idle = own.idle.filter((other) => other !== backend);
      backend.client?.socket.destroy();
      next(own);
    });
    messages(stream, false, (message) => {
      const { client } = backend;
      const ready = message[0] === READY[0];
      if (backend.cleaning) {
        if (!ready) return;
        backend.cleaning = false;
        own.idle.push(backend);
        return next(own);
      }
      if (!client) return;
      if (ready) client.asked--;
      client.socket.write(message);
      // One client can send several requests before it reads an answer.
      if (ready && message[5] === IDLE && !client.asked) release(client);
    });
    own.idle.push(backend);
    next(own);
    return said;
  }
  function release(client) {
    const { backend } = client;
    client.backend = backend.client = undefined;
    backend.cleaning = true;
    backend.stream.write(DISCARD);
  }
  /** Gives a connection to the client that waits longest. */
  function next(own) {
    while (own.waiting.length && own.idle.length) {
      const client = own.waiting.shift();
      if (client.socket.destroyed) continue;
      const backend = own.idle.pop();
      client.backend = backend;
      backend.client = client;
      for (const message of client.held.splice(0))
        backend.stream.write(message);
    }
    if (own.waiting.length && own.open < SIZE)
      open(own).catch(() => own.waiting.shift()?.socket.destroy());
  }
  const server = createServer((socket) => {
    socket.setNoDelay(true);
    sockets.add(socket);
    const client = { socket, held: [], asked: 0, backend: undefined };
    let own;
    let known = false;
    socket.on("error", () => {});
    socket.on("close", () => {
      sockets.delete(socket);
      // Nobody ends its transaction, so the connection ends with it.
      client.backend?.stream.destroy();
    });
    messages(socket, true, async (message, first) => {
      if (first) {
        const words = message.subarray(8).toString().split("\0");
        const said = {};
        for (let n = 0; n + 1 < words.length; n += 2)
          said[words[n]] = words[n + 1];
        own = pool(said.user, said.database ?? said.user);
        return socket.write(ASK_PASSWORD);
      }
      if (!known) {
        if (message.subarray(5, -1).toString() !== postgres.password)
          return socket.destroy();
        known = true;
        try {
          const said = await (own.said ??= open(own));
          socket.write(Buffer.concat([AUTHENTICATED, ...said, READY]));
        } catch {
          own.said = undefined;
          socket.destroy();
        }
        return;
      }
      const kind = String.fromCharCode(message[0]);
      if (kind === "X") return socket.end();
      if (kind === "Q" || kind === "S" || kind === "F") client.asked++;
      if (client.backend) return client.backend.stream.write(message);
      client.held.push(message);
      if (!own.waiting.includes(client)) own.waiting.push(client);
      next(own);
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    port: server.address().port,
    async stop() {
      server.close();
      for (const socket of sockets) socket.destroy();
    },
  };
}
