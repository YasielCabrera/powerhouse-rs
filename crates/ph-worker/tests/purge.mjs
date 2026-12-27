// The purge of a document with 20,000 operations. The process ends three times
// in the middle of a page, and nobody sees the document in between.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/purge.mjs
import assert from "node:assert/strict";
import { check, clock, finish, renown, until } from "./harness.mjs";

const OPERATIONS = 20_000;
const PRIVACY = { path: "/graphql/privacy" };
/** What one transaction of a purge deletes. */
const PAGE = 500;
/** The page of each start that does not end. */
const STOP = 4;
/** An erasure that was killed keeps its lease for a minute. So each start is
 * this much later than the one before. */
const LATER = 120_000;

/** Repeats the last operation of this document. The server must not run. */
const grow = (host, id) =>
  host.databases((database) => {
    const { head } = database.prepare("SELECT head FROM ph_store_clock").get();
    const { changes } = database
      .prepare(
        `WITH RECURSIVE numbers(n) AS
          (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < ${OPERATIONS})
        INSERT INTO ph_store_events
          SELECT ${head} + n, document_id, branch, scope, stream_index + n,
            printf('%08x', n) || substr(operation_id, 9), payload, source_peer
          FROM numbers, (SELECT * FROM ph_store_events
            WHERE document_id = ? AND scope = 'global'
            ORDER BY stream_index DESC LIMIT 1)`,
      )
      .run(id);
    assert.equal(Number(changes), OPERATIONS);
    database.exec(`UPDATE ph_store_clock SET head = ${head + OPERATIONS}`);
    return [];
  });
/** The operations of this document on the disk. */
const left = (host, id) =>
  host
    .databases((database) =>
      database
        .prepare(
          "SELECT count(*) AS n FROM ph_store_events WHERE document_id = ?",
        )
        .all(id),
    )
    .reduce((sum, { n }) => sum + n, 0);

await renown(async (url, address, _, { first }) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
    privacy: { intervalMs: 200 },
  };
  const secrets = { PH_PRIVACY_DEPLOYMENT_SECRET: "example-key-".repeat(3) };
  await check(
    `A purge of ${OPERATIONS} operations survives three kills`,
    settings,
    async (host) => {
      host.headers = { authorization: await first.token(3600) };
      const id = await host.create();
      await host.edit(id, "Only in this document");
      const other = await host.create();
      await host.edit(other, "Stays");
      await host.query(
        `mutation ($id: String!) { deleteDocument(identifier: $id) }`,
        { id },
      );
      await host.server.stop();
      grow(host, id);
      const full = left(host, id);

      /** Also not its history, which a deleted document still has. */
      const hidden = async () => {
        for (const field of [
          "document(identifier: $id) { document { id } }",
          "documentOperations(filter: { documentId: $id }) { items { index } }",
        ]) {
          const { errors } = await host.ask(
            `query ($id: String!) { ${field} }`,
            {
              id,
            },
          );
          assert.equal(errors?.[0].extensions.code, "NOT_FOUND", field);
        }
      };
      const REQUEST = "requestId status recoverableUntil items { lastError }";
      host.bindings = [`(name = "TEST_PURGE", json = "${STOP}")`];
      Object.assign(host.secrets, clock(1, LATER));
      await host.start();
      const { requestErasure } = await host.query(
        `mutation ($ids: [ID!]!) {
          requestErasure(ids: $ids) { ${REQUEST} }
        }`,
        { ids: [id] },
        PRIVACY,
      );
      assert.equal(requestErasure.recoverableUntil, null);

      let before = full;
      for (let kill = 1; kill <= 3; kill++) {
        // The background work did not begin in this start.
        if (kill > 1) await hidden();
        // The page that does not end can begin before the answer leaves.
        const opened = host.text("/test/purge").catch(() => {});
        await until("a page of the purge", () =>
          host.server.log().includes("purge stopped"),
        );
        await host.server.stop();
        await opened;
        const now = left(host, id);
        // Whole pages are gone, and not the open one. The last ones can be on
        // their way to the disk.
        const pages = (before - now) / PAGE;
        assert([1, 2, 3].includes(pages), `${pages} pages before kill ${kill}`);
        assert.equal(host.rows("store.purges").length, 1);
        before = now;
        if (kill === 3) host.bindings = [];
        Object.assign(host.secrets, clock(1, (kill + 1) * LATER));
        await host.start();
      }
      await hidden();
      let request;
      await until("the erasure is complete", async () => {
        const answer = await host.query(
          `query ($id: ID!) { erasureRequest(requestId: $id) { ${REQUEST} } }`,
          { id: requestErasure.requestId },
          PRIVACY,
        );
        request = answer.erasureRequest;
        assert.deepEqual(request.items, [{ lastError: null }]);
        return request.status === "complete";
      });
      assert(Date.parse(request.recoverableUntil) > Date.now());
      await hidden();
      assert.equal((await host.read(other)).name, "Stays");
      await host.server.stop();
      assert.equal(left(host, id), 0);
      assert.deepEqual(host.rows("store.purges"), []);
      return `${full} operations`;
    },
    secrets,
  );
});
finish();
