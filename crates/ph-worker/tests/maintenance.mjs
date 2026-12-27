// An operator checks and rebuilds a running Worker. The process ends three
// times during the rebuild, and people edit meanwhile.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/maintenance.mjs [documents]
import assert from "node:assert/strict";
import { check, finish, renown, until } from "./harness.mjs";

const DOCUMENTS = Number(process.argv[2] ?? 400);
/** What a rebuild writes again, and what no edit changes. */
const MODELS = ["reactor.view", "reactor.card", "reactor.type"];
const DAMAGED = 20;
const RUN = "{ id kind state documents report error }";

/** The read models of all documents except these. The server must not run. */
const models = (host, edited = []) => {
  const all = {};
  for (const model of MODELS)
    for (const { entry_key: key, payload } of host.rows(model))
      if (!edited.some((id) => key.includes(id) || payload.includes(id)))
        all[`${model} ${key}`] = JSON.parse(payload);
  return all;
};
/** Gives some views another name, as if a program had written them wrong. */
const damage = (host) =>
  host.databases((database) => {
    const { changes } = database
      .prepare(
        `UPDATE ph_store_kv
          SET payload = replace(payload, '"Release"', '"Damaged"')
          WHERE namespace = 'reactor.view' AND entry_key IN
            (SELECT entry_key FROM ph_store_kv
              WHERE namespace = 'reactor.view' LIMIT ${DAMAGED})`,
      )
      .run();
    assert.equal(Number(changes), DAMAGED);
    return [];
  });
const current = async (host) =>
  (await host.query(`{ maintenance ${RUN} }`)).maintenance;
const start = async (host, kind) => {
  const { startMaintenance } = await host.query(
    `mutation ($kind: String!) { startMaintenance(kind: $kind) ${RUN} }`,
    { kind },
  );
  assert.equal(startMaintenance.state, "running");
  return startMaintenance.id;
};
/** The report of this run, when it is at its end. */
const ended = async (host, id) => {
  let run;
  const ends = async () => {
    run = await current(host);
    return run.state !== "running";
  };
  await until("the end of the maintenance", ends, 40 + DOCUMENTS / 10);
  assert.deepEqual([run.id, run.state, run.error], [id, "done", null]);
  return run.report;
};

await renown(async (url, address, _, { first }) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    server: { inspectionAdmin: true },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
  };
  await check(
    `A rebuild of ${DOCUMENTS} documents survives three kills`,
    settings,
    async (host) => {
      host.headers = { authorization: await first.token(3600) };
      const ids = [];
      while (ids.length < DOCUMENTS) {
        const count = Math.min(20, DOCUMENTS - ids.length);
        const page = Array.from({ length: count }, () => host.create());
        ids.push(...(await Promise.all(page)));
      }
      await host.server.stop();
      const before = models(host);
      assert(Object.keys(before).length >= DOCUMENTS * MODELS.length);
      damage(host);
      await host.start();

      // The check finds what the rebuild repairs.
      const found = await ended(host, await start(host, "check"));
      assert.equal(found.check.documents, DOCUMENTS);
      // A wrong view also differs from the list of documents.
      const wrong = found.check.problems.map(({ document }) => document);
      assert.equal(new Set(wrong.map(JSON.stringify)).size, DAMAGED);
      assert(found.server.head >= DOCUMENTS);

      // Each start waits for the edit, and does not end its third page.
      const pages = [
        `(name = "TEST_PURGE", json = "3")`,
        `(name = "TEST_PAGE", text = "switchboard.maintenance")`,
      ];
      host.bindings = pages;
      await host.restart();
      const began = performance.now();
      const id = await start(host, "rebuild");
      const edited = [];
      let done = 0;
      // A page can still be on its way to the disk, and then runs again.
      for (let kill = 1; kill <= 3 || !done; kill++) {
        // Nobody asks for the run again after a kill.
        assert.equal((await current(host)).id, id);
        const [next] = ids.splice(kill * 7, 1);
        await host.edit(next, `Edited ${kill}`);
        edited.push(next);
        const seen = host.count("page stopped");
        // The page that does not end can begin before the answer leaves.
        const opened = host.text("/test/purge").catch(() => {});
        await until("a page", () => host.count("page stopped") > seen);
        await host.server.stop();
        await opened;
        const [{ payload }] = host.rows("switchboard.maintenance");
        const { state, work } = JSON.parse(payload);
        assert.equal(state, "running");
        assert(work.documents >= done && work.documents < DOCUMENTS);
        done = work.documents;
        await host.start();
      }
      host.bindings = [];
      await host.restart();
      const report = await ended(host, id);
      const time = Math.round(performance.now() - began);
      assert.equal(typeof report.rebuilt, "number");
      assert(report.rebuilt >= DOCUMENTS);
      for (const [i, id] of edited.entries())
        assert.equal((await host.read(id)).name, `Edited ${i + 1}`);

      const clean = await ended(host, await start(host, "check"));
      assert.deepEqual(clean.check.problems, []);
      assert.equal(clean.check.documents, DOCUMENTS);
      await host.server.stop();
      const after = models(host, edited);
      const kept = Object.entries(before).filter(([key]) => key in after);
      assert(kept.length >= (DOCUMENTS - edited.length) * MODELS.length);
      assert.deepEqual(after, Object.fromEntries(kept));
      return `rebuilt in ${time} ms with three starts`;
    },
  );
});
finish();
