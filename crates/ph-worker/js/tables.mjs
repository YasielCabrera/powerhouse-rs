// The tables of packages, in a PostgreSQL server outside of the platform. The
// isolate of a package has no connection of its own. It calls `Tables`, which
// runs in the Worker in front, so the rows do not go through the object.
//
// A pool of the platform gives a connection to another caller after each
// transaction. So everything runs in a transaction, and it sets its own schema.
import { RpcTarget, WorkerEntrypoint } from "cloudflare:workers";
import Client from "pg/lib/client.js";
import Query from "pg/lib/query.js";
import types from "pg-types";
import { describe } from "../../ph-extensions/database-errors.mjs";
import * as log from "./log.mjs";

/** The most time that a transaction holds its connection. */
const TIME = 30_000;
/** The most bytes in the rows of one answer. */
const ANSWER = 8 * 1024 * 1024;
/** The connections of one package, as on a native server, and of the object. */
const OWN = 4;
const ALL = 16;
/** A call waits so long for one of them, and for the server. */
const WAIT = 10_000;
/** How PostgreSQL names the interval and a list of it. */
const INTERVALS = [1186, 1187];
/** Bytes and a list of them. A message does not keep the class `Buffer`. */
const BYTES = [17, 1001];

/** The transactions that hold a connection, for one object. */
export class Connections {
  #open = new Set();
  #ended = Promise.withResolvers();
  /** Gives a lease, or nothing if all places stay taken. */
  async take(name) {
    const end = Date.now() + WAIT;
    while (!this.#fits(name)) {
      const left = end - Date.now();
      if (left <= 0) return undefined;
      let timer;
      const pause = new Promise((go) => {
        timer = setTimeout(go, Math.min(left, 1000));
      });
      await Promise.race([this.#ended.promise, pause]);
      clearTimeout(timer);
    }
    const lease = { name, until: Date.now() + TIME + WAIT };
    this.#open.add(lease);
    return new Lease(() => {
      if (!this.#open.delete(lease)) return;
      this.#ended.resolve();
      this.#ended = Promise.withResolvers();
    });
  }
  #fits(name) {
    // Nobody hears of a holder that the platform ended.
    for (const lease of this.#open)
      if (lease.until < Date.now()) this.#open.delete(lease);
    const own = [...this.#open].filter((lease) => lease.name === name);
    return own.length < OWN && this.#open.size < ALL;
  }
}
class Lease extends RpcTarget {
  #free;
  constructor(free) {
    super();
    this.#free = free;
  }
  [Symbol.dispose]() {
    this.#free();
  }
}

/** An error that says nothing about the statement. The caller can try again. */
class Lost extends Error {}
/** The operator has to change something first. */
class Refused extends Lost {}
const UNAVAILABLE =
  "The database of the package is not available. The log of the server has the reason";

const plain = (value) =>
  Array.isArray(value) ? value.map(plain) : value && { ...value };
const parsers = {
  getTypeParser(type, format) {
    const parse = types.getTypeParser(type, format);
    if (!INTERVALS.includes(type)) return parse;
    // A message takes no object of a class.
    return (text) => plain(parse(text));
  },
};

/** The savepoint in front of the next statement of a batch. An error of one
 * statement then does not end the others, as without a transaction. */
const KEEP = "release savepoint ph_batch; savepoint ph_batch";
const UNDO = "rollback to savepoint ph_batch";

/** One statement. With `kept`, the savepoint moves behind it in the same
 * message, so it needs no answer of its own. */
class Statement extends Query {
  #kept;
  #done = false;
  constructor(text, values, kept, callback) {
    const joined = kept && !values.length;
    super({ text: joined ? `${text}\n;${KEEP}` : text, values, callback });
    this.#kept = kept && !joined;
  }
  handleCommandComplete(message, connection) {
    if (this.#kept && this.#done) return;
    this.#done = true;
    super.handleCommandComplete(message, connection);
  }
  _getRows(connection, rows) {
    if (!this.#kept) return super._getRows(connection, rows);
    connection.execute({ portal: this.portal, rows });
    for (const text of KEEP.split(";")) {
      connection.parse({ text, name: "", types: undefined });
      connection.bind({ portal: "", statement: "", values: [] });
      connection.execute({ portal: "", rows: 0 });
    }
    connection.sync();
  }
}

/** The address of the setting. A secret has a URL, and the pool of the platform
 * (Hyperdrive) is an object with one. */
function target(binding) {
  const pool = typeof binding === "object" && binding?.connectionString;
  const text = pool || binding;
  if (typeof text !== "string" || !URL.canParse(text))
    throw Error("its binding has no URL of PostgreSQL");
  const url = new URL(text);
  const mode = url.searchParams.get("sslmode");
  url.searchParams.delete("sslmode");
  // The way to the pool stays inside of the platform. Every other one is
  // encrypted, unless the URL says that it is not.
  const open = pool || mode === "disable";
  return { connectionString: url.href, ssl: !open };
}

const SCHEMA = /^package_[a-z0-9_]{1,55}$/;
const MODE =
  /^(isolation level (serializable|repeatable read|read committed|read uncommitted))? ?(read only|read write)?$/i;

/** One transaction with its connection. The code of a package has it. */
class Transaction extends RpcTarget {
  #client;
  #props;
  #lease;
  #batch;
  #timer;
  /** Why the connection ended. */
  #gone;
  #closed = false;
  /** What the server sent since the last statement began. */
  #bytes = 0;
  /** The state that PostgreSQL told last: I without a transaction, T inside of
   * one, and E after an error in it. */
  #status = "I";

  constructor(props) {
    super();
    this.#props = props;
  }
  /** Gives nothing if `create` is false and the tables are not there. The code
   * of a package has the object, but cannot call this. */
  static async open(props, env, options) {
    const transaction = new Transaction(props);
    try {
      if (await transaction.#begin(env, options)) return transaction;
    } catch (error) {
      await transaction.close();
      throw error;
    }
    await transaction.close();
  }
  async #begin(env, { mode = "", batch, create = true }) {
    const { object, package: name, binding, schema } = this.#props;
    mode = String(mode).trim();
    if (!SCHEMA.test(schema) || !MODE.test(mode))
      throw Error("This transaction is not supported by this host");
    const objects = env.SWITCHBOARD;
    const server = objects.get(objects.idFromString(object));
    this.#lease = await server.connection(name);
    if (!this.#lease)
      throw new Lost(
        `All connections to the database are in use. A package can have ${OWN} open transactions, and all packages together ${ALL}`,
      );
    this.#timer = setTimeout(
      () =>
        this.#fail(
          `The transaction took more than ${TIME / 1000} seconds, which is the limit, and was rolled back`,
          { late: true },
        ),
      TIME,
    );
    try {
      this.#client = new Client({
        ...target(env[binding]),
        connectionTimeoutMillis: WAIT,
        application_name: "powerhouse-package/" + name,
        types: parsers,
      });
      this.#client.on("error", (error) => (this.#gone ??= error));
      this.#client.on("end", () => (this.#gone ??= Error("it ended")));
      this.#client.connection.on("readyForQuery", ({ status }) => {
        this.#status = status;
      });
      await this.#connect();
      let found = await this.#enter(mode);
      if (!found.schema || !found.positions) {
        if (!create) return false;
        await this.#create(found);
        found = await this.#enter(mode);
      }
    } catch (error) {
      if (error instanceof Refused || this.#gone?.late)
        throw this.#gone ?? error;
      // The text can have the address, and only the operator may read it.
      log.error(
        `The database of ${name} is not available: ${this.#hidden(error, env[binding])}`,
      );
      throw new Lost(UNAVAILABLE);
    }
    if (batch) await this.#claim(batch);
    return true;
  }
  /** A server that does not answer at all does not end the attempt. */
  async #connect() {
    let timer;
    const late = new Promise((_, fail) => {
      timer = setTimeout(
        () => fail(Error(`no answer in ${WAIT / 1000} seconds`)),
        WAIT,
      );
    });
    const connected = this.#client.connect();
    connected.catch(() => {});
    try {
      await Promise.race([connected, late]);
    } catch (error) {
      this.#gone ??= error;
      throw error;
    } finally {
      clearTimeout(timer);
    }
    // One row can be larger than the memory, and the client collects it whole.
    this.#client.connection.stream.on("data", ({ length }) => {
      this.#bytes += length;
      if (this.#bytes > ANSWER)
        this.#fail(
          `The answer has more than ${ANSWER / 2 ** 20} MiB, which is the limit. Ask for fewer rows or columns`,
          { full: true },
        );
    });
  }
  #hidden(error, binding) {
    let text = String(error?.message ?? error);
    for (const url of [binding, binding?.connectionString]) {
      if (typeof url !== "string") continue;
      const { password } = URL.canParse(url) ? new URL(url) : {};
      const all = [url, password, password && decodeURIComponent(password)];
      for (const part of all.filter(Boolean)) text = text.replaceAll(part, "…");
    }
    return text;
  }
  /** Everything here ends with the transaction. */
  async #enter(mode) {
    const { schema } = this.#props;
    const me = "(select oid from pg_roles where rolname = current_user)";
    const inside = `(nspname = '${schema}' or starts_with(nspname, '${schema}_'))`;
    const answers = await this.#client.query(`begin ${mode};
      set local search_path to "${schema}", pg_temp;
      set local statement_timeout = ${TIME};
      set local idle_in_transaction_session_timeout = ${TIME};
      select exists (select from pg_namespace where nspname = '${schema}') as schema,
        exists (select from pg_tables where schemaname = '${schema}'
          and tablename = 'ph_positions') as positions,
        exists (select from pg_namespace where ${inside} and nspowner <> ${me}) as foreign,
        exists (select from pg_roles where rolname = current_user
          and (rolsuper or rolcreaterole or rolreplication or rolbypassrls))
        or exists (select from pg_auth_members where member = ${me})
        or exists (select from pg_namespace where starts_with(nspname, 'package_')
          and not ${inside} and nspowner = ${me}) as wide`);
    const found = answers.at(-1).rows[0];
    this.#check(found);
    return found;
  }
  async #create({ schema: exists }) {
    const { schema } = this.#props;
    // Another call of the package can do the same now.
    await this.#client.query(`rollback; begin;
      select pg_advisory_xact_lock(hashtextextended('powerhouse ${schema}', 0));
      ${exists ? "" : `create schema if not exists "${schema}";`}
      create table if not exists "${schema}".ph_positions (
        key text primary key, run text not null, ordinal bigint not null);
      commit`);
  }
  #check({ foreign, wide }) {
    const { package: name, schema, own, setting } = this.#props;
    const refuse = (reason) => {
      log.error(`The tables of ${name} are not safe: ${reason}`);
      throw new Refused(
        `The server does not use the database of the package: ${reason}`,
      );
    };
    if (foreign)
      refuse(
        `a schema with the name ${schema} or below it belongs to another role`,
      );
    if (own && wide)
      refuse(
        `the role in ${setting} can also reach the tables of other packages or act as another role. Give this package a role of its own, as docs/worker.md describes, or use extensionDatabase`,
      );
  }
  /** Take the position of a processor. A second batch of the same processor
   * waits here for the end of the first one, and then sees its position. */
  async #claim(batch) {
    this.#batch = batch;
    const [key, run] = [batch.key, this.#run(batch)].map((text) =>
      this.#client.escapeLiteral(String(text)),
    );
    let stored;
    try {
      const answers = await this.#client.query(`
        insert into ph_positions (key, run, ordinal) values (${key}, ${run}, 0)
          on conflict (key) do update set key = excluded.key
          returning run, ordinal;
        savepoint ph_batch`);
      stored = answers[0].rows[0];
    } catch (error) {
      log.warn(
        `A batch of ${this.#props.package} begins again: ${error.message}`,
      );
      throw new Lost(UNAVAILABLE);
    }
    if (
      stored.run === this.#run(batch) &&
      Number(stored.ordinal) >= batch.first
    )
      throw new Lost("The tables of the package have this batch already");
  }
  /** Another object has other operations at the same positions. */
  #run({ run }) {
    return `${this.#props.object} ${run}`;
  }
  /** The position of an earlier batch, or zero. */
  async position(batch) {
    const { rows } = await this.#client.query(
      "select ordinal from ph_positions where key = $1 and run = $2",
      [String(batch.key), this.#run(batch)],
    );
    return Number(rows[0]?.ordinal ?? 0);
  }
  /** End the connection, and with it the transaction. */
  #fail(message, fields) {
    if (this.#closed || this.#gone) return;
    this.#gone = Object.assign(new Error(message), fields);
    this.#client?.connection.stream.destroy();
  }
  #answer(work) {
    return answered(async () => {
      try {
        if (this.#closed) throw Error("The transaction has ended");
        if (this.#gone) throw this.#gone;
        return await work();
      } catch (error) {
        const gone = this.#gone;
        if (!gone) throw error;
        if (gone.late || gone.full) throw gone;
        log.error(
          `The database of ${this.#props.package} ended a connection: ${gone.message}`,
        );
        throw new Lost(UNAVAILABLE);
      }
    });
  }
  /** Run one statement. `alone` is one that belongs to no transaction of the
   * code itself. */
  statement(text, values = [], alone = false) {
    const kept = Boolean(alone && this.#batch);
    return this.#answer(async () => {
      let results;
      this.#bytes = 0;
      try {
        results = await new Promise((resolve, reject) => {
          const done = (error, value) =>
            error ? reject(error) : resolve(value);
          this.#client.query(new Statement(String(text), values, kept, done));
        });
      } catch (error) {
        // Its answer also has the state after the error.
        if (!this.#gone) await this.#client.query(kept ? UNDO : "");
        throw error;
      }
      if (this.#status === "I") {
        this.#fail(
          "The statement ended the transaction of the server. Use the transactions of relationalDb",
          { full: true },
        );
        throw this.#gone;
      }
      const all = [results].flat();
      if (kept && !values.length) all.splice(-2);
      const { command, rowCount, rows = [], fields = [] } = all.at(-1) ?? {};
      const bytes = fields.filter(({ dataTypeID }) =>
        BYTES.includes(dataTypeID),
      );
      return {
        command,
        rowCount,
        rows,
        bytes: bytes.map(({ name }) => name),
      };
    });
  }
  /** End a transaction of the code inside of its batch. */
  settle(commit) {
    return this.#answer(async () => {
      const good = commit && this.#status !== "E";
      await this.#client.query(good ? KEEP : UNDO);
      return { command: good ? "COMMIT" : "ROLLBACK", rows: [] };
    });
  }
  /** End the transaction, and the connection with it. */
  async end(commit) {
    try {
      return await this.#answer(async () => {
        const good = commit && this.#status !== "E";
        await this.#client.query(good ? this.#commit() : "rollback");
        return { command: good ? "COMMIT" : "ROLLBACK", rows: [] };
      });
    } finally {
      await this.close();
    }
  }
  #commit() {
    const { schema } = this.#props;
    const position = this.#batch
      ? `update "${schema}".ph_positions set run = ${this.#client.escapeLiteral(this.#run(this.#batch))},
          ordinal = ${Number(this.#batch.last)}
          where key = ${this.#client.escapeLiteral(String(this.#batch.key))};`
      : "";
    // Another role could have made a schema with a name of this package since
    // the start, and would then own what is in it.
    return `${position} do $ph$ begin
      if exists (select from pg_namespace
        where (nspname = '${schema}' or starts_with(nspname, '${schema}_'))
        and nspowner <> (select oid from pg_roles where rolname = current_user))
      then raise exception 'a schema of this package belongs to another role';
      end if; end $ph$; commit`;
  }
  async close() {
    if (this.#closed) return;
    this.#closed = true;
    clearTimeout(this.#timer);
    let timer;
    try {
      // A server that does not answer must not keep the place of others.
      const soon = new Promise((go) => (timer = setTimeout(go, 1000)));
      const ended = this.#gone ? undefined : this.#client?.end();
      await Promise.race([ended, soon]);
    } catch {
      // It is gone already.
    } finally {
      clearTimeout(timer);
      this.#client?.connection.stream.destroy();
      this.#lease?.[Symbol.dispose]();
    }
  }
  /** The code of the package left without an end. */
  [Symbol.dispose]() {
    void this.close();
  }
}

/** An error of an entry would lose its fields on the way. */
async function answered(work) {
  try {
    return { value: await work() };
  } catch (error) {
    const { late } = Object(error);
    return { error: describe(error), lost: error instanceof Lost, late };
  }
}

/**
 * The only way of package code to its tables. The properties name the package,
 * its schema and the binding with the address, and the code cannot change them.
 */
export class Tables extends WorkerEntrypoint {
  #open(options) {
    return Transaction.open(this.ctx.props, this.env, options);
  }
  /** Give a transaction. `mode` is its isolation. With `batch` it is the one of
   * a processor, which moves the position with the commit. */
  begin({ mode, batch } = {}) {
    return answered(() => this.#open({ mode, batch }));
  }
  /** Run a statement in a transaction of its own. */
  async run(text, values) {
    const begun = await this.begin();
    if (begun.error) return begun;
    const answer = await begun.value.statement(text, values);
    const ended = await begun.value.end(!answer.error);
    return answer.error || !ended.error ? answer : ended;
  }
  /** Up to where the tables have the operations of this processor. */
  position(batch) {
    return answered(async () => {
      const open = await this.#open({ create: false });
      if (!open) return 0;
      try {
        return await open.position(batch);
      } finally {
        await open.close();
      }
    });
  }
}
