// What stays when a server ends.
import assert from "node:assert/strict";
import { EDIT, LATER, rename, until } from "../target.mjs";

export const tests = [
  [
    "An answer is a promise, also after a kill",
    { own: true },
    async ({ start }) => {
      const server = await start({ node: { examples: true } });
      const id = await server.create();
      const accepted = [];
      let killed = false;
      const write = async (query, writer) => {
        for (let n = 0; !killed; n++) {
          const name = `${writer} ${n}`;
          try {
            await server.query(query, { id, actions: rename(name) });
            accepted.push(name);
          } catch (error) {
            if (!killed) throw error;
          }
        }
      };
      const writing = Promise.all([EDIT, EDIT, LATER].map(write));
      await Promise.race([
        until("some edits", () => accepted.length >= 20),
        writing,
      ]);
      killed = true;
      await server.kill();
      await writing;
      await server.start();
      await until("the jobs", async () => {
        const names = await server.names(id);
        assert.equal(
          new Set(names).size,
          names.length,
          "an edit is there twice",
        );
        return accepted.every((name) => names.includes(name));
      });
      await server.edit(id, "Still here");
      // Also an end in good order keeps everything.
      await server.stop();
      await server.start();
      assert.equal((await server.read(id)).name, "Still here");
    },
  ],
];
