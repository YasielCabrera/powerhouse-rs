// What the SQL of a page can reach. The database of the processors enforces
// it, so these run against PostgreSQL and not against a check of the text.
import { after, before, test } from "node:test";
import assert from "node:assert/strict";
import { PGlite } from "@electric-sql/pglite";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { ProcessorQueries } from "../js/queries.mjs";
import { ReactorHost } from "../js/host.mjs";

let db, relational, queries;
before(async () => {
  db = await PGlite.create("memory://");
  // A processor of an earlier release of the worker made this table.
  await db.exec(
    "CREATE SCHEMA earlier; CREATE TABLE earlier.tasks (n int); INSERT INTO earlier.tasks VALUES (1), (2)",
  );
  relational = new Kysely({
    dialect: new PGliteDialect(db),
    log: ({ query }) => {
      const { kind, with: parts } = query.query;
      if (kind !== "SelectQueryNode" || parts) queries?.changed();
    },
  });
  await ProcessorQueries.open(db, relational);
  // As at each later start.
  queries = await ProcessorQueries.open(db, relational);
  // A processor makes these for a drive that comes later.
  await relational.schema.createSchema("later").execute();
  await relational.schema
    .createTable("later.tasks")
    .addColumn("n", "integer")
    .addColumn("title", "text")
    .execute();
  await db.exec(
    "INSERT INTO later.tasks SELECT n, 'Task ' || n FROM generate_series(1, 20000) n",
  );
});
after(() => db.close());
const rows = async (sql, params) => (await queries.query(sql, params)).rows;

test("a page reads the tables of every processor", async () => {
  assert.deepEqual(await rows("SELECT n FROM earlier.tasks ORDER BY n"), [
    { n: 1 },
    { n: 2 },
  ]);
  assert.deepEqual(
    await rows(
      "SELECT n, title, $2::timestamptz AS at FROM later.tasks WHERE n = ANY($1) -- by number",
      [[7], new Date(0)],
    ),
    [{ n: 7, title: "Task 7", at: new Date(0) }],
  );
  assert.deepEqual(
    await rows("WITH t AS (SELECT * FROM later.tasks) SELECT count(*) FROM t"),
    [{ count: 20000 }],
  );
});

test("a page cannot change or reach anything else", async () => {
  await db.exec(
    "CREATE TABLE hidden (n int); REVOKE ALL ON hidden FROM ph_page_v1",
  );
  for (const sql of [
    "INSERT INTO later.tasks VALUES (0)",
    "UPDATE later.tasks SET n = 0",
    "DROP TABLE later.tasks",
    "WITH t AS (DELETE FROM later.tasks RETURNING n) SELECT * FROM t",
    "SELECT 1; DROP TABLE later.tasks",
    "SELECT * INTO later.copy FROM later.tasks",
    "SELECT * FROM later.tasks FOR UPDATE",
    "COPY later.tasks TO STDOUT",
    "COMMIT",
    "RESET ROLE",
    "SELECT * FROM hidden",
    "SELECT * FROM pg_authid",
    "SELECT current_setting('data_directory')",
    "SELECT pg_read_file('PG_VERSION')",
    "SELECT pg_ls_dir('.')",
    "SELECT lo_import('/etc/hosts')",
    "SELECT lo_from_bytea(0, 'x')",
    "SELECT pg_sleep(1)",
    // The first would take back the rights of the owner, and the others run
    // a second statement after it.
    "SELECT set_config('role', 'postgres', true)",
    "SELECT query_to_xml('SELECT * FROM hidden', true, true, '')",
    "SELECT * FROM ts_stat('SELECT 1')",
  ])
    await assert.rejects(
      rows(sql),
      /^Error: QueryNotApprovedError: .* relationalQueries in worker\.mjs\.$/s,
      sql,
    );
  // The words that the hook of an editor waits for.
  await assert.rejects(
    rows("SELECT * FROM ph_events"),
    /relation "ph_events" does not exist\. A page can only read/,
  );
  await assert.rejects(rows("SELECT 1/0"), /^error: division by zero$/);
  const { rows: state } = await db.query(
    "SELECT current_user::text AS name, count(*)::int AS n FROM later.tasks",
  );
  assert.deepEqual(state, [{ name: "postgres", n: 20000 }]);
});

test("a query that is too large is refused before it runs", async () => {
  for (const [sql, reason] of [
    ["SELECT count(*) FROM generate_series(1, 1000000000000)", /too long/],
    ["SELECT count(*) FROM later.tasks a, later.tasks b", /too long/],
    ["SELECT * FROM later.tasks", /more than 10000 rows/],
    [
      "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n FROM t) SELECT count(*) FROM t",
      /can run forever/,
    ],
  ])
    await assert.rejects(rows(sql), reason, sql);
  // The project approved this exact text.
  const listed = await queries.query("SELECT * FROM later.tasks", [], true);
  assert.equal(listed.rows.length, 20000);
});

test("a page follows changes, and never sees half a transaction", async () => {
  const seen = [];
  const stop = await queries.subscribe(
    "SELECT count(*)::int AS n FROM earlier.tasks",
    [],
    false,
    (result) => seen.push(result.rows[0].n),
  );
  // JSON has no text for a value of this size.
  const large = [];
  const stopLarge = await queries.subscribe(
    "SELECT 9007199254740993 + count(*) AS n FROM earlier.tasks",
    [],
    false,
    (result) => large.push(result.rows[0].n),
  );
  let read;
  await relational.transaction().execute(async (tx) => {
    const add = () => tx.insertInto("earlier.tasks").values({ n: 3 }).execute();
    await add();
    read = rows("SELECT count(*)::int AS n FROM earlier.tasks");
    await new Promise((resolve) => setTimeout(resolve, 60));
    await add();
  });
  assert.deepEqual(await read, [{ n: 4 }]);
  while (seen.length < 2 || queries.refreshing)
    await new Promise((resolve) => setTimeout(resolve, 5));
  assert.deepEqual(seen, [2, 4]);
  assert.deepEqual(large, [9007199254740995n, 9007199254740997n]);
  stopLarge();
  // The query fails for a time. The page still gets the rows after it.
  await relational.schema.dropTable("earlier.tasks").execute();
  while (queries.refreshing)
    await new Promise((resolve) => setTimeout(resolve, 5));
  assert.deepEqual(seen, [2, 4]);
  await relational.schema
    .createTable("earlier.tasks")
    .addColumn("n", "integer")
    .execute();
  await relational
    .with("added", (q) =>
      q.insertInto("earlier.tasks").values({ n: 1 }).returning("n"),
    )
    .selectFrom("added")
    .selectAll()
    .execute();
  while (queries.refreshing)
    await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(seen.at(-1), 1);
  stop();
  assert.equal(queries.subscriptions.size, 0);
});

test("the journal and the inspector need the permission of the site", async () => {
  const journal = "SELECT count(*) FROM ph_events";
  const host = (options, processors = { queries }) =>
    Object.assign(Object.create(ReactorHost.prototype), {
      options,
      processors,
      journal: { db: { query: async () => ({ rows: ["journal"] }) } },
    });
  const site = host({ queries: [journal] });
  assert.deepEqual(await site.queryDatabase(journal, []), ["journal"]);
  assert.deepEqual(await site.inspectDatabase(journal, []), ["journal"]);
  await assert.rejects(
    site.queryDatabase(journal + " ", []),
    /"ph_events" does not exist/,
  );
  await assert.rejects(
    host({}, {}).queryDatabase("SELECT 1", []),
    /this site has no processor with tables/,
  );
  await assert.rejects(
    site.inspectDatabase("SELECT 1 AS n", []),
    /AdminDeniedError: .*db\.query.*allowAdmin/,
  );
  const open = host({ allowAdmin: (method) => method === "db.query" });
  assert.deepEqual(await open.inspectDatabase("SELECT 1 AS n", []), [{ n: 1 }]);
  await assert.rejects(
    open.inspectDatabase("DROP SCHEMA later", []),
    /QueryNotApprovedError/,
  );
});
