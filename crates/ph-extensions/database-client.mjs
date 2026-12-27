// The default database of a package. The host starts its process at the first
// query. A session has the methods that Kysely uses of a `pg` connection.
import { connect as connectSocket } from "node:net";
import { deserialize, serialize } from "node:v8";

/** A call of the process itself, which needs no active request. */
function hostCall(method) {
  const call = nextNumber();
  return new Promise((resolve, reject) => {
    pending.set(call, { id: 0, method, resolve, reject });
    send({ id: 0, part: background.part, call, method });
  });
}

/** What `pg` and PGlite both read as the same value. */
function databaseValue(value) {
  if (value === undefined || value === null) return null;
  if (typeof value !== "object") return value;
  if (value instanceof Date || ArrayBuffer.isView(value)) return value;
  if (typeof value.toPostgres === "function")
    return databaseValue(value.toPostgres(databaseValue));
  if (Array.isArray(value))
    return value.map((item) =>
      item && typeof item === "object" && !Array.isArray(item)
        ? databaseItem(item)
        : databaseValue(item),
    );
  return JSON.stringify(value);
}
function databaseItem(item) {
  if (item instanceof Date || ArrayBuffer.isView(item)) return item;
  return JSON.parse(JSON.stringify(item));
}

class DatabaseLink {
  #waiting = new Map();
  #socket;
  #sequence = 0;
  closed = false;
  constructor({ path, token }) {
    network.own.add(path);
    const socket = (this.#socket = connectSocket(path));
    let received = [],
      size = 0,
      wanted = 4,
      head = true;
    socket.on("data", (chunk) => {
      received.push(chunk);
      size += chunk.length;
      while (size >= wanted) {
        const bytes = Buffer.concat(received);
        const frame = bytes.subarray(0, wanted);
        received = [bytes.subarray(wanted)];
        size -= wanted;
        wanted = head ? frame.readUInt32BE() : 4;
        if (!head) this.#receive(deserialize(frame));
        head = !head;
      }
    });
    // Only a query that waits is work. Otherwise an idle process can end.
    socket.unref();
    socket.on("error", () => {});
    socket.on("close", () => {
      this.closed = true;
      for (const { reject } of this.#waiting.values())
        reject(new Error("The database of the package stopped"));
      this.#waiting.clear();
    });
    this.#send({ token });
  }
  #send(message) {
    const body = serialize(message);
    const head = Buffer.alloc(4);
    head.writeUInt32BE(body.length);
    this.#socket.write(Buffer.concat([head, body]));
  }
  #receive({ id, value, error }) {
    const waiting = this.#waiting.get(id);
    this.#waiting.delete(id);
    if (!this.#waiting.size) this.#socket.unref();
    if (!error) return waiting?.resolve(value);
    const { message, ...fields } = error;
    waiting?.reject(Object.assign(new Error(message), fields));
  }
  session() {
    const session = ++this.#sequence;
    let released = false;
    return {
      query: (text, values = []) =>
        new Promise((resolve, reject) => {
          if (this.closed)
            throw new Error("The database of the package stopped");
          if (released) throw new Error("The connection was released");
          const id = ++this.#sequence;
          this.#waiting.set(id, { resolve, reject });
          this.#socket.ref();
          const query = { text, values: values.map(databaseValue) };
          this.#send({ id, session, query });
        }),
      release: () => {
        if (!released && !this.closed) this.#send({ session });
        released = true;
      },
    };
  }
  close() {
    this.#socket.destroy();
  }
}

/** Kysely uses this as a pool. The database process has the real one. */
const databasePool = {
  link: undefined,
  /** The link when it is open. Until then, all queries wait for one call. */
  open: undefined,
  async session() {
    if (tables()) return tablesSession();
    if (!this.link || this.open?.closed) {
      this.open = undefined;
      const link = hostCall("database").then(
        (at) => (this.open = new DatabaseLink(at)),
      );
      this.link = link;
      link.catch(() => {
        if (this.link === link) this.link = undefined;
      });
    }
    return (await this.link).session();
  },
  async connect() {
    const signal = local.getStore()?.controller?.signal;
    const session = await this.session();
    // A call that is over its limit must not keep its transaction open.
    if (signal?.aborted) session.release();
    signal?.addEventListener("abort", session.release, { once: true });
    const release = () => {
      signal?.removeEventListener("abort", session.release);
      session.release();
    };
    return { query: session.query, release };
  },
  async end() {
    (await this.link)?.close();
  },
};

/** The names of a package in a PostgreSQL database that others use too. */
function insideSchema(db, schema, hash) {
  const named = (method) => {
    const create = db[method];
    db[method] = (namespace, options) => {
      const plain = schema + "_" + namespace;
      const name =
        options?.hashNamespace === false && Buffer.byteLength(plain) < 64
          ? plain
          : schema + "_" + hash(namespace);
      return create(name, { hashNamespace: false });
    };
  };
  named("createNamespace");
  named("queryNamespace");
  return db;
}
async function openDefaultDatabase({ schema }) {
  const load = async (name) => {
    // The host looked at the files of the package before it gave it tables.
    if (tables()) return library(name);
    try {
      return await import(name);
    } catch (error) {
      if (error.code !== "ERR_MODULE_NOT_FOUND") throw error;
      const reactor = import.meta.resolve("@powerhousedao/reactor");
      return import(import.meta.resolve(name, reactor));
    }
  };
  const [{ Kysely, PostgresDialect }, { createRelationalDb, hashNamespace }] =
    await Promise.all([
      load("kysely"),
      load("@powerhousedao/shared/processors"),
    ]);
  const dialect = withAccess(new PostgresDialect({ pool: databasePool }));
  if (!schema) return createRelationalDb(new Kysely({ dialect }));
  // A migration looks for its own tables by name, in every schema it sees.
  const introspect = dialect.createIntrospector.bind(dialect);
  dialect.createIntrospector = (db) => {
    const all = introspect(db);
    const own = (name) => name === schema || name.startsWith(schema + "_");
    return {
      getSchemas: async () =>
        (await all.getSchemas()).filter((item) => own(item.name)),
      getTables: async (options) =>
        (await all.getTables(options)).filter((item) => own(item.schema)),
      getMetadata: async (options) => ({
        tables: (await all.getTables(options)).filter((t) => own(t.schema)),
      }),
    };
  };
  const db = createRelationalDb(new Kysely({ dialect }));
  return insideSchema(db, schema, hashNamespace);
}
