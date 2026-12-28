// The tables of a package in a host without Node. The code has no connection.
// `tables()` gives the entry of the host, which runs each statement in a
// transaction of its schema. crates/ph-worker/js/tables.mjs is that entry.

/** The reason why the host cannot use the database now. It is not the fault of
 * the code, so a processor gets the same operations again. */
const unavailable = new WeakSet();
/** A transaction took too long. */
const overdue = new WeakSet();
/** Another transaction was in the way, and PostgreSQL chose this one to end.
 * These are its codes of a failed serialization and of a deadlock. */
const CONFLICTS = ["40001", "40P01"];
/** What an answer of the entry has, or its error. */
function answered({ value, error, lost, late }) {
  if (!error) return value;
  const { message, ...fields } = error;
  const failed = Object.assign(new Error(message), fields);
  if (lost) unavailable.add(failed);
  if (late) overdue.add(failed);
  throw failed;
}
/** The entry itself can end, for example with the program of the server. */
const reached = (call) =>
  call.then(answered, (cause) => {
    const error = new Error("The connection to the database ended", { cause });
    unavailable.add(error);
    throw error;
  });

const buffers = (value) =>
  Array.isArray(value)
    ? value.map(buffers)
    : value && Buffer.from(value.buffer, value.byteOffset, value.byteLength);
/** The result as `pg` gives it. */
function result({ bytes = [], ...rest }) {
  for (const name of bytes)
    for (const row of rest.rows) row[name] = buffers(row[name]);
  return rest;
}

/** Statements outside of the open transaction of a batch wait this long. It is
 * less than the 20 seconds that one operation has, so the code sees why. */
const TURN = 15_000;
/** The statements of a processor for one batch of operations. They share one
 * transaction, which also moves the position of the processor. */
class Batch {
  #position;
  #opening;
  #mode;
  #turn = Promise.resolve();
  /** Why the tables did not get the batch, whatever its handler did then. */
  failure;
  closed = false;
  constructor(position) {
    this.#position = position;
  }
  /** Only the first statement opens the transaction. It writes the position,
   * so it cannot be one that only reads. */
  open(mode = "") {
    mode = mode.replace(/,? *read (?:only|write)$/i, "");
    this.#mode ??= mode;
    if (mode && mode !== this.#mode)
      throw new Error(
        `The operations of a processor share one transaction, and it began without "${mode}"`,
      );
    this.#opening ??= this.run(() =>
      tables().begin({ mode, batch: this.#position }),
    );
    return this.#opening;
  }
  async run(call) {
    try {
      return await reached(call());
    } catch (error) {
      if (unavailable.has(error) || overdue.has(error)) this.failure ??= error;
      throw error;
    }
  }
  /** Wait until no other statement or transaction runs. Gives its end. */
  async turn() {
    const before = this.#turn;
    const { promise, resolve } = Promise.withResolvers();
    this.#turn = before.then(() => promise);
    let timer;
    const late = new Promise((_, fail) => {
      timer = setTimeout(
        () =>
          fail(
            new Error(
              "A statement waited too long for the open transaction of its processor. Inside of a transaction, use only the object of this transaction",
            ),
          ),
        TURN,
      );
    });
    try {
      await Promise.race([before, late]);
      return resolve;
    } catch (error) {
      resolve();
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }
  /** Keep everything, or nothing. */
  async end(good) {
    const end = await this.turn();
    this.closed = true;
    try {
      if (!this.#opening) return;
      const open = await this.#opening.catch(() => {});
      if (!open) return;
      try {
        const { command } = await this.run(() => open.end(good));
        if (good && command !== "COMMIT")
          throw new Error("A statement of the processor failed");
      } finally {
        open[Symbol.dispose]?.();
      }
    } finally {
      end();
    }
  }
}

/** Kysely starts and ends its transactions with these texts. The savepoints
 * inside of one are statements like others. */
const CONTROL =
  /^\s*(?:(begin|start transaction)\b([^;]*)|(commit|rollback))\s*;?\s*$/i;
/** What Kysely uses of a connection of `pg`. */
function tablesSession() {
  const scope = local.getStore();
  /** The transaction that the code has open. */
  let own;
  let released = false;
  const batch = () => (scope?.batch?.closed ? undefined : scope?.batch);
  async function begin(mode) {
    const inside = batch();
    if (!inside) {
      const open = await reached(tables().begin({ mode }));
      own = {
        run: (text, values) => reached(open.statement(text, values)),
        async end(good) {
          try {
            return await reached(open.end(good));
          } finally {
            open[Symbol.dispose]?.();
          }
        },
      };
    } else {
      const end = await inside.turn();
      try {
        const open = await inside.open(mode);
        own = {
          run: (text, values) => inside.run(() => open.statement(text, values)),
          end: (good) => inside.run(() => open.settle(good)).finally(end),
        };
      } catch (error) {
        end();
        throw error;
      }
    }
    // The call ended while the transaction began.
    if (released) await finish(false);
    return { command: "BEGIN", rowCount: null, rows: [] };
  }
  async function finish(good) {
    const open = own;
    own = undefined;
    return open?.end(good);
  }
  async function alone(text, values) {
    const inside = batch();
    if (!inside) return result(await reached(tables().run(text, values)));
    const end = await inside.turn();
    try {
      const open = await inside.open();
      return result(await inside.run(() => open.statement(text, values, true)));
    } finally {
      end();
    }
  }
  return {
    async query(text, values = []) {
      if (typeof text !== "string")
        throw new Error("This host has no cursor of a query. Use limit");
      if (released) throw new Error("The connection was released");
      const [, start, mode, end] = CONTROL.exec(text) ?? [];
      if (start && !own) return begin(mode.trim());
      if (end && own) return finish(end.toLowerCase() === "commit");
      values = values.map(databaseValue);
      return own ? result(await own.run(text, values)) : alone(text, values);
    },
    release() {
      released = true;
      finish(false).catch(() => {});
    },
  };
}

/** For `processorSession`. */
const tableBatches = {
  position: (position) => reached(tables().position(position)),
  /** Run a handler. Gives its error, with `late` if fewer operations can help,
   * and with `conflict` if the same ones can succeed at once. Fails if the
   * database is not there now. */
  async run(position, work) {
    const scope = local.getStore();
    const batch = (scope.batch = new Batch(position));
    let failed;
    try {
      await work();
      await batch.end(true);
    } catch (error) {
      failed = { error };
      if (!batch.closed) await batch.end(false).catch(() => {});
    } finally {
      scope.batch = undefined;
    }
    const { failure } = batch;
    if (failure && unavailable.has(failure)) throw failure;
    if (CONFLICTS.includes(failed?.error?.code))
      return { ...failed, conflict: true };
    if (failure) return { error: failure, late: true };
    return failed ?? {};
  },
};
