// `ph-rs cloud move` brings a store from a native server into a Worker and
// back, while people edit, a run waits and a TypeScript peer is connected. The
// two servers never both take changes, also if the command ends at any request.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/move.mjs [documents]
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { PGlite } from "@electric-sql/pglite";
import { ReactorBuilder, ReactorClientBuilder } from "@powerhousedao/reactor";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { startConnect } from "../../../interop/server.ts";
import { Sprint } from "../../../interop/sprint.ts";
import {
  check,
  clock,
  EDIT,
  finish,
  flow,
  LATER,
  Native,
  PUBLIC,
  rename,
  renown,
  runs,
  serve,
  step,
  until,
} from "./harness.mjs";

const COUNT = Number(process.argv[2] ?? 60);
const ROUTE = "/operator/move";
const root = fileURLToPath(new URL("../../../", import.meta.url));
const JSON_BODY = { "content-type": "application/json" };

/** Runs `ph-rs`. `ended` ends it without a word. */
async function command(args, { token, ended, secrets } = {}) {
  const env = { ...process.env, TOKEN: token };
  for (const name of Object.keys(env)) if (/^PH_/.test(name)) delete env[name];
  if (!token) delete env.TOKEN;
  Object.assign(env, secrets);
  const child = spawn(join(root, "target/debug/ph-rs"), args, {
    ...{ env, windowsHide: true, stdio: ["ignore", "pipe", "pipe"] },
  });
  let [out, log] = ["", ""];
  child.stdout.on("data", (data) => (out += data));
  child.stderr.on("data", (data) => (log += data));
  ended?.then(() => child.kill("SIGKILL"));
  const [code] = await once(child, "close");
  if (code !== 0) throw Error(log || `ended with ${code}`);
  return { ...JSON.parse(out), log };
}
/** The arguments that move a store. */
const moving = (from, to, work, ...rest) => {
  const args = ["cloud", "move", "--from", from, "--to", to, "--work", work];
  for (const [name, place] of [
    ["--from-token-env", from],
    ["--to-token-env", to],
  ])
    if (place.startsWith("http")) args.push(name, "TOKEN");
  return [...args, "--yes", ...rest];
};

/** An address that leads to one server after the other. `seen` gets each
 * request and its answer, and an answer that it holds back never arrives. */
async function door(run, { headers = {}, seen = () => {} } = {}) {
  const door = { target: undefined };
  const server = createServer(async (asked, answer) => {
    try {
      const body = Buffer.concat(await asked.toArray());
      const init = {
        method: asked.method,
        headers: { ...headers },
        signal: AbortSignal.timeout(60_000),
      };
      for (const name of ["authorization", "content-type"])
        if (asked.headers[name]) init.headers[name] = asked.headers[name];
      if (body.length) init.body = body;
      const got = await fetch(door.target.url + asked.url, init);
      const text = Buffer.from(await got.arrayBuffer());
      if (seen({ path: asked.url, body, status: got.status, text }) === false)
        return answer.destroy();
      const passed = ["content-type", "ph-attachments"].flatMap((name) =>
        got.headers.has(name) ? [[name, got.headers.get(name)]] : [],
      );
      answer.writeHead(got.status, Object.fromEntries(passed)).end(text);
    } catch {
      answer.destroy();
    }
  });
  // On a slow computer the command can wait longer than the 5 seconds after
  // which Node closes a quiet connection, just when the next request arrives.
  server.keepAliveTimeout = 0;
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  door.url = `http://127.0.0.1:${server.address().port}`;
  try {
    return await run(door);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}

/** All heads of a store with their digest, as the command compares them. */
async function heads(server) {
  let found = { heads: { count: 0, digest: "", after: null }, more: true };
  while (found.more) {
    const text = encodeURIComponent(JSON.stringify(found.heads));
    found = await server.json(`${ROUTE}?heads=${text}`);
  }
  return found.heads;
}
const CREATE = `mutation ($parent: String, $name: String!) {
  Sprint { createDocument(name: $name, parentIdentifier: $parent) { id } }
}`;
const FIND = `query ($cursor: String) {
  findDocuments(search: { type: "lab/sprint" }, paging: { limit: 200, cursor: $cursor }) { items { name } cursor hasNextPage }
}`;
/** The names of the documents that somebody created during the move. */
async function created(server) {
  const names = [];
  let page = { hasNextPage: true };
  while (page.hasNextPage) {
    const variables = { cursor: page.cursor };
    page = (await server.query(FIND, variables)).findDocuments;
    names.push(...page.items.map((item) => item.name));
  }
  return names.filter((name) => name.startsWith("New ")).sort();
}
const GRANT = `mutation ($id: String!, $user: String!) {
  grantDocumentPermission(documentId: $id, userAddress: $user, permission: READ) { permission }
}`;
/** An edit that says what became of it. */
const attempt = async (server, query, id, name) =>
  isDone(await server.ask(query, { id, actions: rename(name) }));
function isDone({ status, data, errors }) {
  if (data && !errors) return true;
  const [{ message, extensions }] = errors;
  // The job was stored before the end, so the new server has it.
  if (/store of this server moved .* finishes it/.test(message)) return true;
  // Only for a document in a drive, which needs two jobs.
  if (/send only what is missing/.test(message)) return undefined;
  assert.deepEqual([status, extensions.code], [421, "STORE_MOVED"], message);
  assert.equal(extensions.movedTo, PUBLIC);
  return false;
}

await renown(async (url, address, _, { first, second }) => {
  const token = await first.token(36_000);
  const headers = { authorization: token };
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
  };
  const wait = flow(
    "pause",
    "webhook",
    { scheme: "none" },
    step("pause", "delay", { amount: 1, unit: "hours" }),
    step("after", "assert", { value: "{{trigger.payload.body.a}}" }),
  );
  const secrets = {
    ...first.secrets,
    PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64),
  };
  const native = (extra = {}) => {
    const server = new Native({ ...settings, ...extra }, secrets);
    server.headers = headers;
    return server;
  };

  /** Documents in a drive. */
  async function create(server, count) {
    const parent = await server.drive();
    const ids = [];
    for (let n = 0; n < count; n += 50) {
      const some = Array.from({ length: Math.min(50, count - n) }, (_, m) => m);
      const made = await server.query(
        `mutation ($parent: String) { ${some.map((m) => `d${m}: Sprint { createDocument(name: "Plan ${n + m}", parentIdentifier: $parent) { id } }`).join("\n")} }`,
        { parent },
      );
      ids.push(...some.map((m) => made[`d${m}`].createDocument.id));
    }
    return { parent, ids };
  }
  /** Documents with edits and permissions. */
  async function fill(server, count) {
    const { parent, ids } = await create(server, count);
    for (const [n, id] of ids.slice(0, 10).entries()) {
      if (n % 2) await server.query(GRANT, { id, user: second.address });
      await server.edit(id, `Protected ${n}`);
    }
    return { parent, ids };
  }
  /** What the second account can read of the protected documents. */
  const readable = async (server, ids) => {
    const init = { headers: { authorization: await second.token(3600) } };
    const found = ids.slice(0, 10).map(async (id) => {
      const query = `query ($id: String!) { document(identifier: $id) { document { name } } }`;
      return !(await server.ask(query, { id }, init)).errors;
    });
    return Promise.all(found);
  };

  const there = check(
    `${COUNT} documents, a peer and a run go there and back`,
    { ...settings, workflows: [wait] },
    async (worker) => {
      worker.headers = headers;
      const old = native({ workflows: [wait] });
      const last = native({ workflows: [wait] });
      // A server sends an operation again until the peer confirms it.
      const downloads = new Set();
      const seen = ({ body, text }) => {
        if (!body.includes("pollSyncEnvelopes")) return;
        const { envelopes = [] } =
          JSON.parse(text).data?.pollSyncEnvelopes ?? {};
        for (const { operations } of envelopes)
          for (const { context } of operations ?? [])
            downloads.add(context.ordinal);
      };
      await door(
        async (peers) => {
          let peer;
          try {
            await old.start();
            // The first download of a TypeScript peer is slow, a few operations in a
            // second, so it has only one drive.
            const { parent, ids } = await fill(old, Math.min(COUNT, 60));
            if (COUNT > 60) await create(old, COUNT - 60);
            const { workflowRuntime } = await old.query(
              `{ workflowRuntime { webhookEndpoint(workflowId: "pause") { url } } }`,
            );
            const { pathname } = new URL(workflowRuntime.webhookEndpoint.url);
            const started = await old.fetch(pathname, {
              ...{ method: "POST", headers: JSON_BODY, body: `{"a":1}` },
            });
            assert.equal(started.status, 202);

            peers.target = old;
            peer = await startConnect(peers.url + "/graphql/r", parent, [
              reactorDriveDocumentModelModule,
            ]);
            const has = async (id, name) => {
              const found = await peer.read.get(id).catch(() => undefined);
              return found?.state.global.name === name;
            };
            await old.edit(ids.at(-1), "Known");
            await until("the peer", () => has(ids.at(-1), "Known"), 60);
            const full = downloads.size;
            assert(full >= ids.length, `${full} operations`);

            // People edit without a pause while the store moves.
            const accepted = [];
            let refused = 0;
            let ends = false;
            const people = ids.slice(-6, -2).map(async (id, person) => {
              for (let n = 0; !ends; n++) {
                const query = n % 4 === 3 ? LATER : EDIT;
                const name = `${person} ${n}`;
                if (await attempt(old, query, id, name)) {
                  accepted.push([id, name]);
                } else refused++;
              }
            });
            // And one creates documents.
            const folder = await old.drive();
            const made = [];
            const parts = new Set();
            const author = (async () => {
              for (let n = 0; !ends; n++) {
                const name = `New ${n}`;
                const answer = await old.ask(CREATE, { parent: folder, name });
                const done = isDone(answer);
                if (done) made.push(name);
                if (done === undefined) parts.add(name);
              }
            })();
            const work = join(old.disk, "move");
            const checked = await command(
              [...moving(old.url, worker.url, work), "--check"],
              { token },
            );
            assert.deepEqual(checked.stops, [], checked.log);
            assert.deepEqual(checked.differences, [], checked.log);
            assert(!existsSync(work));
            const report = await command(
              moving(old.url, worker.url, work, "--address", PUBLIC),
              { token },
            );
            ends = true;
            await Promise.all([...people, author]);
            assert(
              accepted.length > 0 && refused > 0,
              `${accepted.length} ${refused}`,
            );
            assert(report.documents >= COUNT, `${report.documents} documents`);
            for (const id of ids.slice(-6, -2)) {
              const own = accepted.filter(([owner]) => owner === id);
              const names = async () =>
                (await worker.names(id)).filter((name) =>
                  /^\d \d+$/.test(name),
                );
              // The Worker ends the jobs that waited.
              await until(
                "all edits",
                async () => (await names()).length >= own.length,
              );
              assert.deepEqual(
                (await names()).sort(),
                own.map(([, name]) => name).sort(),
              );
            }

            assert(made.length > 0);
            const all = async () =>
              (await created(worker)).filter((name) => !parts.has(name));
            await until("all", async () => (await all()).length >= made.length);
            assert.deepEqual(await all(), made.sort());

            // The old server reads, and takes nothing, also after a start with
            // other settings.
            const answers = await readable(old, ids);
            assert(answers.includes(true) && answers.includes(false));
            for (let start = 0; start < 2; start++) {
              if (start) {
                const admins = [address, second.address];
                const authorization = { ...settings.authorization, admins };
                old.settings = { ...old.settings, authorization };
                await old.restart();
              }
              assert.equal((await old.read(ids[0])).name, "Protected 0");
              assert.equal(await attempt(old, EDIT, ids[0], "Late"), false);
              const upload = await old.fetch("/attachments/reservations", {
                ...{ method: "POST", headers: JSON_BODY },
                body: JSON.stringify({ fileName: "a", mimeType: "text/plain" }),
              });
              assert.equal(upload.status, 421);
              assert.equal(
                (await upload.json()).errors[0].extensions.movedTo,
                PUBLIC,
              );
              assert.equal((await old.fetch("/ready")).status, 200);
            }
            // The peer keeps its edits until its address leads to the new one.
            await (
              await peer.write.execute(ids[20], "main", [
                Sprint.actions.renameSprint({ name: "From the peer" }),
              ])
            ).readable;
            await delay(1500);
            assert.notEqual((await old.read(ids[20])).name, "From the peer");
            downloads.clear();
            peers.target = worker;
            const arrived = async (server) =>
              (await server.read(ids[20])).name === "From the peer";
            await until("the edit of the peer", () => arrived(worker));
            await worker.edit(ids.at(-1), "In the Worker");
            await until("the Worker", () => has(ids.at(-1), "In the Worker"));
            // It had everything but the edits during the move.
            const some = downloads.size;
            assert(some <= accepted.length + 10, `${some} operations`);
            assert.deepEqual(await readable(worker, ids), answers);

            // The run of the old server ends in the Worker, once.
            await worker.server.stop();
            const [waits, ...others] = runs(worker);
            assert.deepEqual([waits.status, others.length], ["WAITING", 0]);
            // Only the entry of the tests has another clock.
            if (!serve) {
              Object.assign(worker.secrets, clock(1, 3_600_000));
              await worker.start();
              await worker.fetch("/ready");
              const ended = () => worker.count("run ended");
              await until("the end of the run", ended);
              await worker.server.stop();
              assert.deepEqual(
                runs(worker).map((run) => run.status),
                ["SUCCEEDED"],
              );
              delete worker.secrets.TEST_CLOCK;
            }
            await worker.start();

            // And back, into the folder of a new server.
            const data = join(last.disk, "data");
            const file = join(last.disk, "settings.json");
            writeFileSync(file, JSON.stringify(last.settings));
            // More than arrived, if a job that waited made a document.
            const { count } = await heads(worker);
            assert(count >= report.documents, `${count} documents`);
            const home = moving(worker.url, data, join(last.disk, "move"));
            await assert.rejects(command(home, { token }), /--address/);
            const back = await command(
              [...home, "--address", PUBLIC, "--switchboard-config", file],
              { token, secrets },
            );
            assert.equal(back.documents, count);
            await until("the end", async () => {
              const { moved } = await worker.json(ROUTE);
              return moved?.to === PUBLIC;
            });
            const expected = await heads(worker);
            assert.equal(await attempt(worker, EDIT, ids[0], "Late"), false);
            // A closed object wakes nobody.
            await last.start();
            assert.deepEqual(await heads(last), expected);
            assert.deepEqual(await readable(last, ids), answers);
            // Its folder says nothing about a copy on another computer.
            const undo = [...home, "--address", PUBLIC, "--give-up"];
            await assert.rejects(
              command([...undo, "--switchboard-config", file], {
                ...{ token, secrets },
              }),
              /--target-is-gone/,
            );
            // An address that never had the store proves nothing either.
            const wrong = join(last.disk, "wrong");
            await assert.rejects(
              command(moving(worker.url, PUBLIC, wrong, "--give-up"), {
                token,
              }),
              /the move goes to a folder/,
            );
            assert((await worker.json(ROUTE)).moved);
            downloads.clear();
            peers.target = last;
            await last.edit(ids.at(-1), "At home");
            await until("the last server", () => has(ids.at(-1), "At home"));
            const few = downloads.size;
            assert(few <= 10, `${few} operations`);
            return `${accepted.length} edits during the move`;
          } finally {
            await peer?.close();
            await Promise.all([old.close(), last.close()]);
          }
        },
        { headers, seen },
      );
    },
    secrets,
  );

  const stops = check(
    "The command ends at each request",
    settings,
    async (worker) => {
      worker.headers = headers;
      const old = native();
      let [count, end] = [0, Infinity];
      let stop;
      // The server does what the request says, and nobody learns the answer.
      const seen = () => {
        if (++count < end) return true;
        stop();
        return false;
      };
      const work = join(old.disk, "move");
      const steps = new Set();
      try {
        await old.start();
        const { ids } = await fill(old, 12);
        const run = async (from, to, ...rest) => {
          count = 0;
          const ended = new Promise((resolve) => (stop = resolve));
          const args = moving(
            from.url,
            to.url,
            work,
            "--address",
            PUBLIC,
            ...rest,
          );
          const work_ = command(args, { token, ended });
          return work_.then(
            (report) => ({ report }),
            (error) => ({ error, stopped: count >= end }),
          );
        };
        const ways = await door(
          (from) =>
            door(
              async (to) => {
                [from.target, to.target] = [old, worker];
                // The operator changes the plan after the old store was closed.
                for (end = 1; ; end++) {
                  await run(from, to);
                  if ((await old.json(ROUTE)).moved) break;
                }
                assert.equal(await attempt(old, EDIT, ids[0], "Late"), false);
                end = Infinity;
                const { report, error } = await run(from, to, "--give-up");
                assert(report, error);
                await old.edit(ids[0], "Open again");

                // Somebody else gives it up while a part is on its way.
                const file = join(work, "move.json");
                let id;
                for (end = 1; ; end++) {
                  await run(from, to);
                  const plan = JSON.parse(readFileSync(file));
                  if (plan.step === "sending") {
                    id = plan.id;
                    break;
                  }
                }
                end = Infinity;
                const other = join(old.disk, "other");
                // Another new server knows nothing about this move.
                await assert.rejects(
                  command(moving(from.url, PUBLIC, other, "--give-up"), {
                    token,
                  }),
                  /the move goes to/,
                );
                const real = join(old.disk, "real");
                await command(moving(from.url, to.url, real, "--give-up"), {
                  token,
                });
                await old.edit(ids[0], "Open once more");
                for (const method of ["PUT", "POST"]) {
                  const part = await worker.fetch(
                    `/operator/archive?position=0&digest=&move=${id}`,
                    {
                      method,
                      ...(method === "PUT" && {
                        body: readFileSync(join(work, "store.jsonl.gz")),
                      }),
                    },
                  );
                  assert.equal(part.status, 409);
                  const { code } = (await part.json()).errors[0].extensions;
                  assert.equal(code, "MOVE_GIVEN_UP");
                }

                let ways = 0;
                for (end = 1; ; end++, ways++) {
                  assert(end < 60, "the move does not end");
                  const { report, error, stopped } = await run(from, to);
                  if (existsSync(file))
                    steps.add(JSON.parse(readFileSync(file)).step);
                  // Never both.
                  const open = await attempt(old, EDIT, ids[1], `Edit ${end}`);
                  const answer = await worker.fetch(ROUTE);
                  const has =
                    answer.status === 200 && (await answer.json()).head;
                  assert(!(open && has), "both servers take changes");
                  if (report) break;
                  assert(stopped, error);
                }
                const again = await run(from, to);
                assert(again.report, again.error);
                const back = await run(from, to, "--give-up");
                assert.match(
                  back.error.message,
                  /has the store of the move already/,
                );
                return ways;
              },
              { seen },
            ),
          { seen },
        );
        for (const step of ["begun", "closing", "saved", "sending", "done"])
          assert(steps.has(step), `no end after ${step}: ${[...steps]}`);
        assert.equal((await worker.read(ids[0])).name, "Open once more");
        assert.deepEqual(await heads(worker), await heads(old));
        return `${ways} times`;
      } finally {
        await old.close();
      }
    },
    secrets,
  );

  const typescript = check(
    "A store of the TypeScript server",
    settings,
    async (worker) => {
      worker.headers = headers;
      const folder = join(worker.disk, "typescript", ".ph");
      const store = join(folder, "reactor-storage");
      mkdirSync(store, { recursive: true });
      const keys = await new RenownCryptoBuilder()
        .withKeyPairStorage(new MemoryKeyStorage())
        .build();
      const dialect = new PGliteDialect(new PGlite(store));
      const user = { address, networkId: "eip155", chainId: 1 };
      const { write, reactorModule } = await new ReactorClientBuilder()
        .withReactorBuilder(
          new ReactorBuilder()
            .withDocumentModelSources([Sprint])
            .withKysely(new Kysely({ dialect })),
        )
        .withSigner(new RenownCryptoSigner(keys, "TypeScript server", user))
        .buildModule();
      const made = await (await write.createEmpty("lab/sprint")).document();
      const { id } = made.header;
      for (const name of ["First", "Second"])
        await (
          await write.execute(id, "main", [
            Sprint.actions.renameSprint({ name }),
          ])
        ).readable;
      await reactorModule.shutdown();

      const data = join(worker.disk, "data");
      const file = join(worker.disk, "server.json");
      writeFileSync(file, JSON.stringify(settings));
      const own = ["--switchboard-config", file];
      const local = [...own, "--data-dir", data];
      const imported = await command([
        "import-server",
        "--from",
        folder,
        ...local,
      ]);
      assert.equal(imported.documents, 1);
      const work = join(worker.disk, "move");
      const to = moving(data, worker.url, work, "--address", PUBLIC, ...own);
      // The importer made a key, and this Worker has another one.
      await assert.rejects(command(to, { token }), /signs with/);
      const report = await command([...to, "--accept-differences"], { token });
      assert.equal(report.documents, 1);
      assert.deepEqual(await worker.names(id), ["First", "Second"]);
      await worker.edit(id, "In the Worker");
      assert.equal((await worker.read(id)).name, "In the Worker");
    },
    secrets,
  );
  const drives = check(
    "A new server with drives has data already",
    { ...settings, node: { ...settings.node, drives: [{ slug: "team" }] } },
    async (worker) => {
      worker.headers = headers;
      const old = native();
      try {
        await old.start();
        const work = join(old.disk, "move");
        const to = moving(old.url, worker.url, work);
        const { stops } = await command([...to, "--check"], { token });
        assert.equal(stops.length, 1);
        assert.match(stops[0], /has data already[^]*only after the move/);
        await assert.rejects(command(to, { token }), /has data already/);
        // An earlier version did not note which move brought a store, so data
        // is a reason to refuse.
        const path = "/operator/archive?move=any";
        const answer = await worker.fetch(path, { method: "DELETE" });
        assert.equal(answer.status, 409);
        // Nothing happened to the two.
        assert.equal((await old.json(ROUTE)).moved, null);
        await worker.edit(await worker.create(), "Open");
      } finally {
        await old.close();
      }
    },
    secrets,
  );
  await Promise.all([there, stops, typescript, drives]);
});
finish();
