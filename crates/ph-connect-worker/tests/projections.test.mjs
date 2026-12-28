// The database of the processors stays small while they replace their rows.
import { after, before, test } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { ProcessorOwner } from "../js/processors.mjs";

const MIB = 1024 * 1024;
const drive = { id: "drive", branch: "main" };
let owner, host, table;
// Random text, because the database compresses a value.
const text = (bytes) => randomBytes((bytes * 3) / 4).toString("base64");
const operation = (ordinal) => ({
  operation: { action: { type: "SET" } },
  context: { documentId: "a", branch: "main", scope: "global", ordinal },
});
before(async () => {
  const processor = {
    name: "rows",
    revision: "1",
    create: (module) => async () => {
      table = await module.relationalDb.createNamespace("rows");
      await table.schema
        .createTable("goals")
        .ifNotExists()
        .addColumn("id", "text", (column) => column.primaryKey())
        .addColumn("goal", "text")
        .execute();
      return [
        {
          filter: {},
          processor: {
            async onOperations(operations) {
              for (const { context } of operations) {
                const goal = context.ordinal + text(256 * 1024);
                await table
                  .insertInto("goals")
                  .values({ id: "a", goal })
                  .onConflict((row) => row.column("id").doUpdateSet({ goal }))
                  .execute();
              }
            },
            async onDisconnect() {},
          },
        },
      ];
    },
  };
  owner = new ProcessorOwner(
    {
      options: { storage: { directory: "memory://" }, processors: [processor] },
      info: { key: "key" },
      instance: {
        async installProcessors(specs) {
          [{ host }] = JSON.parse(specs);
        },
        async runProcessor() {},
        stopProcessors() {},
      },
      authorize() {},
      call: async () => ({ state: "{}" }),
    },
    () => ({ id: "rows", port: new MessageChannel().port1, close() {} }),
  );
  await owner.start();
  const open = { method: "openDrive", drive };
  await phProcessorCall(host, JSON.stringify(open));
});
after(() => owner.close());

const settled = async () => {
  while (owner.cleaning) await owner.cleaning;
};
const deliver = async (ordinal, count = 4) => {
  const rows = Array.from({ length: count }, (_, i) => operation(ordinal + i));
  const answer = await phProcessorCall(
    host,
    JSON.stringify({ method: "deliver", drive, slot: "0", rows }),
  );
  assert.deepEqual(JSON.parse(answer), { delivered: count });
};
const sizes = async () => {
  const { rows } = await owner.db.query(
    `SELECT (SELECT sum(size) FROM pg_ls_waldir())::float8 AS log,
       (SELECT sum(pg_table_size(oid)) FROM pg_class
        WHERE relname='goals' AND relkind='r')::float8 AS rows`,
  );
  return rows[0];
};
const record = () => {
  const commands = [];
  const { exec } = owner.db;
  owner.db.exec = (sql, ...rest) => {
    commands.push(sql.trim().split(" ").slice(0, 2).join(" "));
    return exec.call(owner.db, sql, ...rest);
  };
  return { commands, end: () => (owner.db.exec = exec) };
};

test("replaced rows fill neither their table nor the log", async () => {
  await settled();
  const { commands, end } = record();
  const most = { log: 0, rows: 0 };
  // 48 MiB of rows, and the database keeps one of 256 KiB.
  for (let ordinal = 1; ordinal <= 192; ordinal += 4) {
    await deliver(ordinal);
    await settled();
    if (ordinal % 16 !== 1) continue;
    const { log, rows } = await sizes();
    most.log = Math.max(most.log, log);
    most.rows = Math.max(most.rows, rows);
  }
  end();
  assert.ok(most.rows < 24 * MIB, `the table had ${most.rows} bytes`);
  // A file of the log has 16 MiB.
  assert.ok(most.log <= 64 * MIB, `the log had ${most.log} bytes`);
  const cleanups = commands.filter((sql) => sql === "VACUUM").length;
  assert.ok(cleanups >= 2 && cleanups <= 6, `${cleanups} cleanups`);
  assert.equal(commands.length, 2 * cleanups);
  const { rows } = await owner.db.query(
    `SELECT left(goal,3) AS goal FROM ${await place()}`,
  );
  assert.deepEqual(rows, [{ goal: "192" }]);
});
const place = async () => {
  const { rows } = await owner.db.query(
    "SELECT oid::regclass::text AS name FROM pg_class WHERE relname='goals'",
  );
  return rows[0].name;
};

test("a transaction of a processor goes on during a cleanup", async () => {
  await settled();
  const name = await place();
  const { commands, end } = record();
  const begun = Promise.withResolvers();
  const barrier = Promise.withResolvers();
  const work = table.transaction().execute(async (tx) => {
    const goal = text(20 * MIB);
    await tx.updateTable("goals").set({ goal }).execute();
    begun.resolve();
    await barrier.promise;
    await tx.updateTable("goals").set({ goal: "last" }).execute();
  });
  await begun.promise;
  owner.clean();
  await delay(20);
  assert.deepEqual(commands, []);
  barrier.resolve();
  await work;
  await settled();
  end();
  assert.deepEqual(commands, ["VACUUM", "CHECKPOINT"]);
  const { rows } = await owner.db.query(`SELECT goal FROM ${name}`);
  assert.deepEqual(rows, [{ goal: "last" }]);
});

test("a start makes a table small that an earlier release left large", async () => {
  await settled();
  const name = await place();
  await owner.db.exec(
    `CREATE TABLE plain (value text);
     INSERT INTO plain SELECT repeat('x', 1500) FROM generate_series(1, 25000)`,
  );
  for (let i = 0; i < 40; i++)
    await owner.db.query(`UPDATE ${name} SET goal=$1`, [text(MIB)]);
  assert.ok((await sizes()).rows > 40 * MIB);
  await owner.stop();
  owner.cleaned = undefined;
  const { commands, end } = record();
  await owner.start();
  await settled();
  end();
  // The other table is large too, but all of its rows are in use.
  assert.deepEqual(commands, ["VACUUM FULL", "VACUUM", "CHECKPOINT"]);
  assert.ok((await sizes()).rows < 2 * MIB);
});

test("a cleanup that fails stops no processor and waits for more changes", async () => {
  await settled();
  const { exec } = owner.db;
  const { warn } = console;
  const warnings = [];
  console.warn = (message) => warnings.push(message);
  owner.db.exec = async () => {
    throw Error("StorageWriteFailed");
  };
  try {
    for (let i = 0; i < 20; i++)
      await owner.db.query(`UPDATE ${await place()} SET goal=$1`, [text(MIB)]);
    for (let i = 0; i < 5; i++) {
      await deliver(3000 + i, 1);
      await settled();
    }
  } finally {
    owner.db.exec = exec;
    console.warn = warn;
  }
  assert.deepEqual(warnings, ["The processor database was not cleaned"]);
});
