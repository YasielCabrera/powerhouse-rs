// Old operations move from the database into the bucket. The process ends in
// the middle of a move and of a purge, and nobody loses or sees anything. A new
// peer and a backup get the whole history.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/segments.mjs
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { gunzipSync } from "node:zlib";
import {
  check,
  clock,
  EDIT,
  finish,
  Native,
  rename,
  renown,
  until,
} from "./harness.mjs";

const DAY = 24 * 60 * 60 * 1000;
const PRIVACY = { path: "/graphql/privacy" };

/** Changes the database so that everything in it is this old. The server must
 * not run. */
const age = (host, days) =>
  host.databases((database) => {
    const { head } = database.prepare("SELECT head FROM ph_store_clock").get();
    const heads = [[Date.now() - days * DAY, head]];
    // Without its times, the background work is due at once.
    const forget = `DELETE FROM ph_store_kv
      WHERE namespace IN ('runtime.segments', 'runtime.duties')`;
    database.exec(forget);
    // The index of the files reads the log each hour.
    database
      .prepare(
        `UPDATE ph_store_kv SET payload = ?
          WHERE namespace = 'attachments.names.position' AND entry_key = 'feed'`,
      )
      .run(JSON.stringify({ at: head }));
    database
      .prepare(
        `INSERT INTO ph_store_kv(namespace, entry_key, revision, payload)
          VALUES ('runtime.segments', 'round', 1, ?)`,
      )
      .run(JSON.stringify({ heads, now: null }));
    database.exec("UPDATE ph_store_segments SET noted_at = noted_at - 7200000");
    return [];
  });
const query = (host, text, ...values) =>
  host.databases((database) => database.prepare(text).all(...values));
/** The files of the segments that rows know, and the rows without one. */
const known = (host) =>
  query(
    host,
    "SELECT name, document_id AS id, last_ordinal AS last FROM ph_store_segments",
  );
const count = (host, id) =>
  query(
    host,
    "SELECT count(*) AS n FROM ph_store_events WHERE document_id = ?",
    id,
  )[0].n;
/** The segments in the bucket, without the folder of the object. */
const files = (host) =>
  host.server.bucket.names().filter((name) => name.startsWith("segments/"));
const short = (name) => name.split("/").slice(2).join("/");
const text = (host, name) =>
  gunzipSync(readFileSync(host.server.bucket.path(name))).toString();

/** Every operation with its hash. */
async function history(server, id) {
  const all = [];
  for (let after = null, more = true; more;) {
    const { documentOperations: page } = await server.query(
      `query ($id: String!, $after: String) {
        documentOperations(filter: { documentId: $id },
          paging: { limit: 500, cursor: $after }) {
          items { id index skip hash timestampUtcMs action { scope type } }
          cursor hasNextPage
        }
      }`,
      { id, after },
    );
    all.push(...page.items);
    [after, more] = [page.cursor, page.hasNextPage];
  }
  return all.map((item) => JSON.stringify(item)).sort();
}
async function archive(host) {
  const answer = await host.fetch("/operator/archive");
  assert.equal(answer.status, 200);
  const all = gunzipSync(Buffer.from(await answer.arrayBuffer())).toString();
  return all.trim().split("\n");
}
/** The operations of an archive in their order. */
async function backup(host) {
  const lines = await archive(host);
  const { end } = JSON.parse(lines.at(-1));
  const events = lines.filter((line) => line.startsWith('{"event"'));
  assert.equal(events.length, end.events);
  const ordinals = events.map((line) => JSON.parse(line).event.ordinal);
  assert(ordinals.every((n, at) => at === 0 || n > ordinals[at - 1]));
  return events;
}
/** Starts so that the first call of this kind for a segment never ends, and
 * kills the process then. */
async function interrupt(host, kind, work = () => {}) {
  host.bindings = [`(name = "TEST_BUCKET", text = "${kind}")`];
  await host.start();
  // The first request starts the object.
  const asked = Promise.resolve(work()).catch(() => {});
  host.text("/test/usage").catch(() => {});
  await until(`a ${kind}`, () => host.count("bucket stopped"));
  await host.server.stop();
  await asked;
  host.bindings = [];
}

await renown(async (url, address, token, { first }) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
    privacy: { intervalMs: 200 },
  };
  const secrets = { PH_PRIVACY_DEPLOYMENT_SECRET: "example-key-".repeat(3) };
  const run = async (host) => {
    host.headers = { authorization: token };
    const drive = await host.drive();
    const id = await host.create({ parent: drive });
    const gone = await host.create();
    const SECRET = "Only in this document";
    const FILE = "ab".repeat(32);
    await host.query(EDIT, { id, actions: rename(`v1:${FILE}`) });
    for (let part = 0; part < 4; part++) {
      const names = Array.from({ length: 300 }, (_, n) => `${part} ${n}`);
      const actions = names.flatMap(rename);
      await host.query(EDIT, { id, actions });
      if (part === 0) {
        const actions = names.flatMap((name) => rename(`${SECRET} ${name}`));
        await host.query(EDIT, { id: gone, actions });
      }
    }
    const before = await history(host, id);
    const all = await backup(host);
    assert(before.length > 1200);
    assert.deepEqual(files(host), []);
    await host.server.stop();
    const both = () => count(host, id) + count(host, gone);
    const [rows, sum] = [count(host, id), both()];

    // Nobody knows whether the file is good at the first kill, and the rows are
    // still there at the second one.
    for (const [kills, kind] of ["put", "get"].entries()) {
      age(host, 8);
      await interrupt(host, kind);
      assert.equal(both(), sum, kind);
      const notes = known(host).filter(({ last }) => last === null);
      assert.equal(notes.length, kills + 1);
    }
    // A database that is nearly full does not wait for a week.
    age(host, 2);
    host.secrets.TEST_SIZE = "8000000000";
    await host.start();
    await host.json("/test/usage");
    await until("the segments", () => files(host).length === 3);
    // The one that was good before a kill has a row in the end.
    assert.deepEqual(await history(host, id), before);
    // Each stop cuts the round off, so give the next one more time.
    let pause = 500;
    const ended = async () => {
      await delay(pause);
      pause *= 2;
      await host.server.stop();
      const rows = known(host);
      const names = files(host).map(short).sort();
      const done = rows.length === 3 && rows.every(({ last }) => last !== null);
      if (done) assert.deepEqual(names, rows.map(({ name }) => name).sort());
      await host.start();
      await host.json("/test/usage");
      return done;
    };
    await until("the end of the round", ended, 90);
    await host.server.stop();
    delete host.secrets.TEST_SIZE;
    const left = count(host, id);
    assert(left < 30, `${left} of ${rows} operations are in the database`);
    // No name in the bucket shows a document.
    const names = host.server.bucket.names().join();
    assert(!names.includes(id) && !names.includes(gone));

    // An earlier version did not note which documents name a file.
    host.databases((database) => {
      database.exec(`DELETE FROM ph_store_kv WHERE namespace IN
        ('attachments.names', 'attachments.names.position',
          'attachments.references', 'runtime.duties')`);
      return [];
    });
    await host.start();
    assert.deepEqual(await history(host, id), before);
    assert.deepEqual(await backup(host), all);
    await until("the file of an old operation", async () => {
      const records = (await archive(host)).filter((line) =>
        line.includes('"namespace":"attachments.names"'),
      );
      return records.some((line) => line.includes(FILE) && line.includes(id));
    });
    const [name] = files(host);
    for (const path of [name, `files/${name}`, `attachments/${name}`]) {
      const answer = await host.fetch("/" + path);
      assert(answer.status >= 400, `${path}: ${answer.status}`);
      await answer.body?.cancel();
    }

    // A peer without anything.
    const peers = [
      {
        id: "office",
        url: `${host.url}/graphql/r`,
        drive,
        intervalMs: 200,
        authenticated: true,
      },
    ];
    const home = new Native(
      { ...settings, privacy: undefined, peers },
      first.secrets,
    );
    home.headers = host.headers;
    try {
      await home.start();
      await until("the whole history", async () => {
        const { data } = await home.ask(
          `query ($id: String!) { document(identifier: $id) { document { revisionsList { revision } } } }`,
          { id },
        );
        const list = data?.document?.document.revisionsList ?? [];
        const sum = list.reduce((sum, { revision }) => sum + revision, 0);
        return sum === before.length;
      });
      assert.deepEqual(await history(home, id), before);
    } finally {
      await home.close();
    }

    // Without its bucket, a read is an error and not a shorter history.
    host.files = false;
    await host.restart();
    const text0 = `query ($id: String!) { documentOperations(filter: { documentId: $id }) { items { index } } }`;
    const { data, errors } = await host.ask(text0, { id });
    assert(errors?.length && !data?.documentOperations, JSON.stringify(data));
    await host.edit(id, "Without the bucket");
    assert.equal((await host.read(id)).name, "Without the bucket");
    host.files = true;
    await host.restart();
    assert.equal((await history(host, id)).length, before.length + 1);

    // A purge deletes the file before the last row, also after a kill.
    const has = () =>
      files(host).some((name) => text(host, name).includes(SECRET));
    assert(has());
    await host.query(
      `mutation ($id: String!) { deleteDocument(identifier: $id) }`,
      { id: gone },
    );
    await host.server.stop();
    let requestId;
    await interrupt(host, "delete", async () => {
      await until("the server", () =>
        host.text("/test/usage").then(Boolean, () => false),
      );
      const { requestErasure } = await host.query(
        `mutation ($ids: [ID!]!) { requestErasure(ids: $ids) { requestId } }`,
        { ids: [gone] },
        PRIVACY,
      );
      requestId = requestErasure.requestId;
    });
    assert.equal(host.rows("store.purges").length, 1);
    // The erasure that was killed keeps its lease for a minute.
    Object.assign(host.secrets, clock(1, 120_000));
    await host.start();
    const { errors: hidden } = await host.ask(text0, { id: gone });
    assert.equal(hidden?.[0].extensions.code, "NOT_FOUND");
    await until("the end of the erasure", async () => {
      const { erasureRequest } = await host.query(
        `query ($id: ID!) { erasureRequest(requestId: $id) { status } }`,
        { id: requestId },
        PRIVACY,
      );
      return erasureRequest.status === "complete";
    });
    assert(!has());
    assert.equal(files(host).length, 2);
    await host.server.stop();
    assert.deepEqual(
      known(host).map(({ id }) => id),
      [id, id],
    );
    assert.equal(count(host, gone), 0);
    assert.deepEqual(host.rows("store.purges"), []);
    return `${left} of ${rows} operations stayed in the database`;
  };
  await check("Old operations in the bucket", settings, run, secrets);
});
finish();
