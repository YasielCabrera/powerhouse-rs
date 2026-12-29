// The archive of the whole store, which an administrator reads and restores.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { gunzipSync } from "node:zlib";
import { EDIT, rename, until } from "../target.mjs";

const ROUTE = "/operator/archive";
const code = async (answer) => (await answer.json()).errors[0].extensions.code;
/** The content of the lines between the first and the last one. */
const read = (data) =>
  gunzipSync(data)
    .toString()
    .split("\n")
    .slice(0, -1)
    .map((line) => JSON.parse(line));
const PURGED = "the purge of a document during the export";
/** The lines of an archive, with a pause after each block. Another test can
 * erase a document of this server meanwhile. The export then has to start again. */
async function archive(server, pause = 0) {
  const purges = () => (server.server?.log() ?? "").split(PURGED).length;
  for (let tries = 1; ; tries++) {
    const before = purges();
    try {
      const answer = await server.fetch(ROUTE);
      if (answer.status !== 200)
        throw Error(`${answer.status} ${await answer.text()}`);
      const blocks = [];
      for await (const block of answer.body) {
        blocks.push(block);
        await delay(pause);
      }
      return read(Buffer.concat(blocks));
    } catch (error) {
      // An answer that has begun can only break off. The log has the reason.
      const purged = error.message.includes(PURGED) || purges() > before;
      if (!purged || tries === 10) throw error;
    }
  }
}

export const tests = [
  [
    "Only an administrator reads or restores an archive",
    { own: true, one: "A backup has one object." },
    async ({ server }) => {
      const id = await server.create();
      await server.edit(id, "Stays");
      const others = [
        ["Bearer broken", 401, "UNAUTHENTICATED"],
        [undefined, 403, "FORBIDDEN"],
        [await server.people.second.token(), 403, "FORBIDDEN"],
      ];
      for (const method of ["GET", "PUT"])
        for (const [authorization, status, name] of others) {
          const headers = { authorization };
          const answer = await server.fetch(ROUTE, { method, headers });
          assert.equal(answer.status, status, method);
          assert.equal(await code(answer), name);
        }
      const head = await server.fetch(ROUTE, { method: "HEAD" });
      assert.equal(head.status, 200);
      assert.equal(head.headers.get("content-type"), "application/gzip");
      assert.equal(head.headers.get("cache-control"), "no-store");
      const [first, ...rest] = await archive(server);
      assert.equal(first.format, "powerhouse-store");
      const { end } = rest.pop();
      assert.equal(rest.filter(({ event }) => event).length, end.events);
      // An archive never replaces a store.
      const refused = await server.fetch(ROUTE, { method: "PUT" });
      assert.equal(refused.status, 409);
      assert.equal(await code(refused), "ARCHIVE_NOT_ACCEPTED");
      assert.equal((await server.read(id)).name, "Stays");
    },
  ],
  [
    "Edits during an archive are complete in it or absent",
    { one: "A backup has one object." },
    async ({ server }) => {
      const ids = await Promise.all([1, 2, 3].map(() => server.create()));
      const accepted = new Map(ids.map((id) => [id, []]));
      let over = false;
      const writing = Promise.all(
        ids.map(async (id) => {
          for (let n = 0; !over; n += 2) {
            const names = [`Edit ${n}`, `Edit ${n + 1}`];
            const actions = names.flatMap((name) => rename(name));
            await server.query(EDIT, { id, actions });
            accepted.get(id).push(...names);
          }
        }),
      );
      const enough = (count) => () =>
        [...accepted.values()].every((names) => names.length >= count);
      try {
        await Promise.race([until("some edits", enough(10)), writing]);
        const before = new Map([...accepted].map(([id, n]) => [id, [...n]]));
        const lines = await archive(server, 20);
        const more = Math.max(...[...accepted.values()].map((n) => n.length));
        await Promise.race([until("more edits", enough(more + 2)), writing]);
        over = true;
        await writing;
        const events = lines.flatMap(({ event }) => event ?? []);
        const { end } = lines.at(-1);
        assert(events.every(({ ordinal }) => ordinal <= end.head));
        for (const id of ids) {
          const own = events.filter(
            ({ stream }) =>
              stream.documentId === id && stream.scope === "global",
          );
          own.sort((a, b) => a.index - b.index);
          const names = own.map(({ index, payload }, n) => {
            assert.equal(index, n);
            return payload.operation.action.input.name;
          });
          // Both edits of a job are there, or none of them.
          assert.equal(names.length % 2, 0);
          assert.deepEqual(names, accepted.get(id).slice(0, names.length));
          assert.deepEqual(
            names.slice(0, before.get(id).length),
            before.get(id),
          );
          // The read model is the one of these operations.
          const views = lines.filter(
            ({ record }) =>
              record?.namespace === "reactor.view" &&
              record.value?.header.id === id,
          );
          assert.deepEqual(
            views.map(({ record }) => record.value.hashes.global),
            [own.at(-1).payload.operation.hash],
          );
        }
      } finally {
        over = true;
        await writing.catch(() => {});
      }
    },
  ],
];
