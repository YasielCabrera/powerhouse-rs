// What a page can read from the database of the processors. PostgreSQL
// enforces it: the statement becomes a cursor, which accepts only a SELECT, in
// a read-only transaction of a role that can only read the processor tables.
const role = "ph_page_v1";
const maxRows = 10000;
// Nothing can stop a statement that runs in this worker, so the planner has to
// expect an end first. This is about five seconds on a laptop, if the planner
// is right.
const maxCost = 250000;

// Runs once for each database. The default privileges include the tables that
// a processor creates later, also for a drive that does not exist yet. The
// volatile functions can change the role, run SQL from a text, wait or write.
const setup = `DO $$
DECLARE item record;
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = '${role}') THEN
    RETURN;
  END IF;
  CREATE ROLE ${role} NOLOGIN;
  FOR item IN
    SELECT oid::regprocedure AS name FROM pg_proc
    WHERE provolatile = 'v' AND prokind = 'f'
      AND pronamespace = 'pg_catalog'::regnamespace
  LOOP
    EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', item.name);
  END LOOP;
  GRANT EXECUTE ON FUNCTION random(), clock_timestamp(), gen_random_uuid()
    TO ${role};
  FOR item IN
    SELECT nspname AS name FROM pg_namespace
    WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'
  LOOP
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO ${role}', item.name);
    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO ${role}', item.name);
  END LOOP;
  ALTER DEFAULT PRIVILEGES GRANT USAGE ON SCHEMAS TO ${role};
  ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO ${role};
END $$`;

export const refusal = (reason) =>
  Error(
    `QueryNotApprovedError: ${reason}. A page can run one SELECT statement on the tables of the processors of this site. Its project can allow another exact statement with relationalQueries in worker.mjs.`,
  );
const refused = new Set([
  "0A000", // A change in a WITH query
  "25006", // A change in a read-only transaction
  "42501", // Not permitted
  "42601", // Not a SELECT, or more than one statement
]);
function explain(error) {
  if (refused.has(error.code)) return refusal(error.message);
  // The hook of an editor waits for a new table when it reads these words.
  if (error.code === "42P01")
    return Error(
      `${error.message}. A page can only read the tables of the processors of this site.`,
    );
  return error;
}
const recursive = (plan) =>
  plan["Node Type"] === "Recursive Union" || !!plan.Plans?.some(recursive);
const text = (rows) =>
  JSON.stringify(rows, (_, value) =>
    typeof value === "bigint" ? `${value}n` : value,
  );

export class ProcessorQueries {
  static async open(db, relational) {
    await db.exec(setup);
    return new ProcessorQueries(db, relational);
  }
  constructor(db, relational) {
    this.db = db;
    this.relational = relational;
    this.subscriptions = new Set();
  }
  // A transaction of a processor holds the only connection, so a read waits.
  exclusive(work) {
    return this.relational.connection().execute(work);
  }
  // The project approved the exact text of a listed statement, so it runs as
  // it is.
  async query(sql, params = [], listed = false) {
    if (listed) return this.exclusive(() => this.db.query(sql, params));
    try {
      return await this.exclusive(() =>
        this.db.transaction((tx) => this.read(tx, sql, params)),
      );
    } catch (error) {
      throw explain(error);
    }
  }
  async read(tx, sql, params) {
    // PGlite turns sequential scans off, which gives every one a huge cost. The
    // fraction gives the cursor the plan that EXPLAIN shows.
    await tx.exec(
      `SET TRANSACTION READ ONLY; SET LOCAL enable_seqscan = on; SET LOCAL cursor_tuple_fraction = 1; SET LOCAL ROLE ${role}`,
    );
    await tx.query(`DECLARE page NO SCROLL CURSOR FOR ${sql}`, params);
    const { rows: plans } = await tx.query(
      `EXPLAIN (FORMAT JSON) ${sql}`,
      params,
    );
    const { Plan: plan } = plans[0]["QUERY PLAN"][0];
    if (recursive(plan)) throw refusal("a recursive query can run forever");
    if (plan["Total Cost"] > maxCost)
      throw refusal("the query would take too long");
    const { rows, fields } = await tx.query(`FETCH ${maxRows + 1} FROM page`);
    if (rows.length > maxRows)
      throw refusal(`the result has more than ${maxRows} rows`);
    await tx.rollback();
    return { rows, fields };
  }
  // Gives the rows now and after each change. Returns how to stop.
  async subscribe(sql, params, listed, onRows) {
    const run = () => this.query(sql, params, listed);
    const item = { run, onRows };
    const result = await run();
    item.shown = text(result.rows);
    this.subscriptions.add(item);
    onRows(result);
    return () => this.subscriptions.delete(item);
  }
  // A processor wrote something. Changes that come during a refresh share the
  // next one.
  changed() {
    this.stale = true;
    if (!this.refreshing) this.refresh();
  }
  async refresh() {
    this.refreshing = true;
    while (this.stale && this.subscriptions.size) {
      this.stale = false;
      const started = performance.now();
      for (const item of this.subscriptions) {
        try {
          const result = await item.run();
          const shown = text(result.rows);
          if (!this.subscriptions.has(item) || shown === item.shown) continue;
          item.shown = shown;
          item.onRows(result);
        } catch (error) {
          // For example, a processor makes its table again. The page keeps its
          // rows until a later change gives a result.
          console.warn("A live query of a page failed", error);
        }
      }
      const pause = Math.max(20, performance.now() - started);
      await new Promise((resolve) => setTimeout(resolve, pause));
    }
    this.refreshing = false;
  }
}
