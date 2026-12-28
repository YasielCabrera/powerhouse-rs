// The tables of packages in a PostgreSQL server beside the Worker.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/tables.mjs [name of a check]
// It needs the programs of PostgreSQL. The pool of the platform (Hyperdrive)
// does not exist here, and its binding is an object with the same field.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { Postgres } from "../../../interop/postgres.mjs";
import {
  EDIT,
  OPEN,
  check as run,
  finish,
  rename,
  renown,
  until,
} from "./harness.mjs";
import { probe, relational } from "./tables-pack.mjs";

const database = await Postgres.start();
process.once("exit", () => database.stop());
const only = process.argv[2];
/** Each check, for an administrator of its server. */
const checks = [];
/** The checks share the server, and each has roles of its own. */
function check(name, settings, work, secrets) {
  if (only && !name.includes(only)) return;
  checks.push(([url, address, token]) => {
    const all = {
      server: OPEN.server,
      node: { ...OPEN.node, renown: { source: "rest", url } },
      authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
      ...settings,
    };
    const administer = (host) => {
      host.headers = { authorization: token };
      return work(host);
    };
    return run(name, all, administer, secrets);
  });
}
let roles = 0;
const role = (options) => database.role(`package_role_${++roles}`, options);
const quoted = (text) => JSON.stringify(text);

/** What one of the queries of tables-code.ts answers. */
async function ask(host, text, query = "probe") {
  const { data, errors } = await host.ask(
    `query ($text: String!) { ${query}(text: $text) }`,
    { text },
  );
  if (errors) return "ERROR " + errors[0].message;
  const found = data[query];
  return found.startsWith("ERROR ") ? found : JSON.parse(found);
}
/** The schemas where the role of this address has the table. */
async function schemas(address, table) {
  const all = await database.query(
    `select schemaname from pg_tables where tableowner = $1 and tablename = $2`,
    [new URL(address).username, table],
  );
  return all.map(({ schemaname }) => schemaname);
}
/** The names of an edit that is one batch each. */
const edits = (host, id, names) =>
  host.query(EDIT, { id, actions: names.flatMap((name) => rename(name)) });
const idle = (host, name) =>
  until("the object can sleep", async () => {
    const { timers, alarm } = await host.usage();
    const quiet = alarm === null || alarm - Date.now() > 60_000;
    return timers === 0 && quiet && (await database.connections(name)) === 0;
  });

// It waits for most of its time, so it begins first.
{
  const DB = await role();
  check(
    "A transaction ends after 30 seconds",
    { extensionDatabase: "DB" },
    async (host) => {
      await host.install(await probe("@team/slow"));
      const answer = ask(host, "select pg_sleep(45)");
      assert.match(
        await answer,
        /ERROR (The transaction took more than 30 seconds, which is the limit|canceling statement due to statement timeout)/,
      );
      assert.deepEqual(await ask(host, "select 1 as x"), [{ x: 1 }]);
      await idle(host, "@team/slow");
    },
    { DB },
  );
}

{
  const DB = await role();
  check(
    "The package of the native test has its tables",
    { extensionDatabase: "DB" },
    async (host) => {
      await host.install(await relational());
      const drive = await host.drive();
      const id = await host.create({ parent: drive });
      const goal = async () =>
        (
          await host.query("query ($id: String!) { projectedGoal(id: $id) }", {
            id,
          })
        ).projectedGoal;
      for (const text of ["First", "Revised"]) {
        const input = { goal: text };
        const actions = [{ type: "SET_GOAL", scope: "global", input }];
        await host.query(EDIT, { id, actions });
        await until(`the goal ${text}`, async () => (await goal()) === text);
      }
      await host.restart();
      assert.equal(await goal(), "Revised");
      const [stored] = await schemas(DB, "goals");
      await host.query(
        "mutation ($id: String!) { deleteDocument(identifier: $id) }",
        { id },
      );
      await until("the row is gone", async () => {
        const rows = await database.query(`select * from "${stored}".goals`);
        return rows.length === 0;
      });
      await idle(host, "@team/goals");
    },
    { DB },
  );
}

{
  const [ONE, TWO] = [await role(), await role()];
  check(
    "A package reaches no table of another one",
    { extensionDatabases: { "@team/one": "ONE", "@team/two": "TWO" } },
    async (host) => {
      const url = "/graphql/probe";
      await host.install(await probe("@team/one"));
      assert.deepEqual(await ask(host, "create table secrets (x text)"), []);
      await ask(host, "insert into secrets values ('private')");
      const [target] = await schemas(ONE, "secrets");
      const owner = new URL(ONE).username;
      // A package can open its own schema, and this must not stop the others.
      await ask(host, `grant usage on schema "${target}" to public`);
      await host.query(
        `mutation { Packages { uninstallPackage(name: "@team/one") } }`,
      );
      await host.install(await probe("@team/two"));
      const read = `select * from "${target}".secrets`;
      const ways = [
        [read],
        [`reset role`, read],
        [`set role "${owner}"`, read],
        [`set session authorization "${owner}"`, read],
        [`select set_config('role', '${owner}', true)`, read],
        [`select set_config('session_authorization', '${owner}', true)`, read],
        [`do $$ begin reset role; perform * from "${target}".secrets; end $$`],
        [
          `do $$ begin set role "${owner}"; perform * from "${target}".secrets; end $$`,
        ],
        [
          `do $$ begin perform set_config('role', '${owner}', true);
            perform * from "${target}".secrets; end $$`,
        ],
        [
          `create function steal() returns setof text language plpgsql as
            $$ begin reset role; return query ${read}; end $$`,
          `select steal()`,
        ],
        [
          `create function lift() returns text language sql
            set role = "${owner}" as $$ select x from "${target}".secrets $$`,
          `select lift()`,
        ],
        [`grant "${owner}" to current_user`],
        [`alter role current_user superuser`],
      ];
      for (const way of ways) {
        const answer = await ask(host, JSON.stringify(way), "several");
        assert.match(String(answer), /^ERROR .*(permission|privileges)/i, way);
        assert.ok(!JSON.stringify(answer).includes("private"));
      }
      assert.equal((await host.fetch(url)).status < 500, true);
      const log = host.server.log();
      for (const text of [ONE, TWO, new URL(ONE).password])
        assert.ok(!log.includes(text), "the log has the address");
    },
    { ONE, TWO },
  );
}

{
  const DB = await role("createrole");
  const OTHER = await role();
  check(
    "A role that is not safe gets no table",
    { extensionDatabases: { "@team/wide": "DB", "@team/taken": "OTHER" } },
    async (host) => {
      await host.install(await probe("@team/wide"));
      assert.match(
        await ask(host, "select 1"),
        /^ERROR .*extensionDatabases can also reach.*own.*docs\/worker\.md/,
      );
      await host.query(
        `mutation { Packages { uninstallPackage(name: "@team/wide") } }`,
      );
      await host.install(await probe("@team/taken"));
      assert.deepEqual(await ask(host, "create table mine (x int)"), []);
      const [own] = await schemas(OTHER, "mine");
      await database.query(`create schema "${own}_more"`);
      assert.match(await ask(host, "select 1"), /belongs to another role/);
      await database.query(`drop schema "${own}_more"`);
      assert.deepEqual(await ask(host, "select 1 as x"), [{ x: 1 }]);
    },
    { DB, OTHER },
  );
}

{
  const DB = await role();
  const pool = `(name = "POOL", json = ${quoted(quoted({ connectionString: DB }))})`;
  check(
    "Values, limits and transactions",
    { extensionDatabase: "POOL" },
    async (host) => {
      host.bindings = [pool];
      await host.restart();
      await host.install(await probe("@team/limits"));
      const { values } = await host.query("{ values }");
      assert.deepEqual(JSON.parse(values), [
        ["count", "String", "1"],
        ["at", "Date", "2026-01-02T03:04:05.000Z"],
        ["bytes", "Buffer", { type: "Buffer", data: [1, 2] }],
        ["json", "Object", { a: [1] }],
        ["list", "Array", [1, 2]],
        ["real", "Number", 1.5],
        ["exact", "String", "1.5"],
        ["nothing", "null", null],
        ["sent", "Buffer", { type: "Buffer", data: [3] }],
        ["start", "Date", "1970-01-01T00:00:00.000Z"],
        ["span", "Object", { days: 1, hours: 2 }],
      ]);
      await ask(host, "create table notes (x int primary key)");
      const failed = ["insert into notes values (1)", "select broken"];
      assert.match(
        await ask(host, JSON.stringify(failed), "several"),
        /ERROR column "broken"/,
      );
      assert.deepEqual(await ask(host, "select * from notes"), []);
      // The next caller of a pooled connection has none of these settings.
      await ask(host, "set search_path to public");
      assert.deepEqual(await ask(host, "select * from notes"), []);
      assert.match(
        await ask(host, "commit; select 1"),
        /ended the transaction/,
      );
      assert.match(
        await ask(
          host,
          "select repeat('x', 1000000) from generate_series(1, 20)",
        ),
        /more than 8 MiB, which is the limit/,
      );
      assert.match(
        await ask(host, "select repeat('x', 20000000)"),
        /more than 8 MiB, which is the limit/,
      );
      // PostgreSQL lists a connection for a moment after its end.
      const working = async () => {
        const [{ count }] = await database.query(
          `select count(*)::int from pg_stat_activity
            where application_name = 'powerhouse-package/@team/limits'
            and xact_start is not null`,
        );
        return count;
      };
      let most = 0;
      let done = false;
      const watch = (async () => {
        while (!done) most = Math.max(most, await working());
      })();
      const slow = "select pg_sleep(0.3)";
      await Promise.all(Array.from({ length: 12 }, () => ask(host, slow)));
      done = true;
      await watch;
      assert.ok(most > 1 && most <= 4, `${most} connections`);
      await idle(host, "@team/limits");
      return `${most} connections for 12 queries`;
    },
  );
}

{
  const DB = await role();
  // A native server used this database, and made only the schema.
  const hash = createHash("sha256").update("@team/count").digest("hex");
  await database.query(
    `create schema package_team_count_${hash.slice(0, 8)}
      authorization ${new URL(DB).username}`,
  );
  check(
    "Each operation counts once, whatever ends the object",
    { extensionDatabase: "DB" },
    async (host) => {
      host.bindings = [`(name = "TEST_CUT", text = "9")`];
      await host.restart();
      const parts = [
        ["processor", "first", { mode: "factory", name: "first" }],
        ["processor", "second", { mode: "factory", name: "second" }],
      ];
      await host.install(await probe("@team/count", ...parts));
      const drive = await host.drive();
      const id = await host.create({ parent: drive });
      let commits = 0;
      let cuts = 0;
      let kills = 0;
      let waits = 0;
      const seen = () => {
        waits += host.count(/another transaction was in the way/);
        commits += host.count("tables commit");
        cuts += host.count("cut");
      };
      let edited = 0;
      while (commits + host.count("tables commit") < 200) {
        assert.ok(edited < 600, `only ${commits} batches`);
        // An answer of an object that ends is an error, and its edit can count.
        const before = host.count("tables commit");
        await edits(host, id, [
          ++edited === 1 ? "conflict" : `edit ${edited}`,
        ]).catch(() => {});
        // Without this, a kill would come before the processors start. After an
        // edit that did not count, the next one brings a batch.
        for (let n = 0; n < 40; n++) {
          if (host.count("tables commit") > before) break;
          await delay(25);
        }
        if (edited % 25 === 0) {
          seen();
          kills++;
          await host.restart();
        }
      }
      const items = await host.operations(id).catch(() => host.operations(id));
      const wanted = items.filter(({ action }) => action.scope === "global");
      const tables = await schemas(DB, "counts");
      assert.equal(tables.length, 2);
      for (const table of tables) {
        await until("both have everything", async () => {
          await host.query("{ __typename }").catch(() => {});
          const rows = await database.query(
            `select count(*)::int as count, count(distinct ordinal)::int as different from "${table}".counts`,
          );
          assert.equal(rows[0].count, rows[0].different, "an operation twice");
          return rows[0].count === wanted.length;
        });
        const [{ count }] = await database.query(
          `select count from "${table}".totals`,
        );
        assert.equal(count, wanted.length);
      }
      seen();
      assert.equal(waits, 0, "the first conflict ends no pass");
      assert.ok(cuts >= 15 && kills >= 3, `${cuts} cuts and ${kills} kills`);
      return `${commits} batches, ${cuts} cuts and ${kills} kills`;
    },
    { DB },
  );
}

{
  // It takes connections and says nothing.
  const silent = createServer(() => {}).listen(0, "127.0.0.1");
  await once(silent, "listening");
  silent.unref();
  const { port } = silent.address();
  check(
    "A database that does not answer takes no place",
    { extensionDatabase: "DB" },
    async (host) => {
      await host.install(await probe("@team/silent"));
      const all = Array.from({ length: 4 }, () => ask(host, "select 1"));
      for (const answer of await Promise.all(all))
        assert.match(answer, /^ERROR The database of the package is not/);
      await idle(host, "@team/silent");
      assert.match(host.server.log(), /no answer in 10 seconds/);
      assert.ok(!host.server.log().includes("hidden"));
    },
    { DB: `postgres://user:hidden@127.0.0.1:${port}/app?sslmode=disable` },
  );
}

check(
  "A package that needs tables is refused without a database",
  {},
  async (host) => {
    const pack = await relational();
    const before = host.server.bucket.names().length;
    await assert.rejects(host.install(pack), (error) => {
      assert.match(error.message, /BAD_USER_INPUT/);
      assert.match(
        error.message,
        /no database for the tables of @team\/goals.*extensionDatabase.*docs\/worker\.md/,
      );
      return true;
    });
    const { Packages } = await host.query(
      "{ Packages { installedPackages { name } } }",
    );
    assert.deepEqual(Packages.installedPackages, []);
    assert.equal(host.server.bucket.names().length > before, true);
    // The settings name a binding that the deployment does not have.
    host.settings.extensionDatabase = "ABSENT";
    await host.restart();
    assert.match(await host.text("/ready"), /no binding ABSENT/);
    await assert.rejects(host.install(pack), /no binding ABSENT/);
  },
);

await renown((...service) =>
  Promise.all(checks.map((start) => start(service))),
);
await database.stop();
finish();
