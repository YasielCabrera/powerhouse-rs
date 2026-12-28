// The clients of Connect: a Reactor that keeps a copy of a drive, and the
// client that reads and writes on the server. Both are the ones of TypeScript.
import assert from "node:assert/strict";
import { once } from "node:events";
import { connect, createServer } from "node:net";
import { GraphQLReactorClient } from "@powerhousedao/reactor-browser/graphql-client";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { WebSocket } from "ws";
import { agree } from "../histories.ts";
import { startConnect, startServer } from "../server.ts";
import { Sprint } from "../sprint.ts";
import { OPEN, until } from "../target.mjs";

const { addTask, setGoal } = Sprint.actions;
const task = (id) => addTask({ id, title: id });
/** After a connection that breaks, the WebSocket of Node reports an error that
 * no browser reports, and the client gives up. The one of `ws` does not. */
function listen(client, id, seen) {
  const own = globalThis.WebSocket;
  globalThis.WebSocket = WebSocket;
  try {
    client.subscribe({ ids: [id] }, ({ documents }) => documents.forEach(seen));
  } finally {
    globalThis.WebSocket = own;
  }
}
/** An address where a client waits while its server is away. It gives up after
 * one try that finds no server, and a slow computer needs longer to start it. */
async function doorway(url) {
  const { hostname, port } = new URL(url);
  const open = new Set();
  let ready = Promise.resolve();
  let release;
  const door = createServer(async (socket) => {
    open.add(socket);
    socket.on("error", () => socket.destroy());
    socket.on("close", () => open.delete(socket));
    await ready;
    if (socket.destroyed) return;
    const peer = connect(port, hostname);
    peer.on("error", () => socket.destroy());
    peer.on("close", () => socket.destroy());
    socket.on("close", () => peer.destroy());
    socket.pipe(peer).pipe(socket);
  });
  door.listen(0, "127.0.0.1");
  await once(door, "listening");
  return {
    url: "http://127.0.0.1:" + door.address().port,
    /** New connections wait until the end of this. */
    async during(work) {
      ready = new Promise((go) => (release = go));
      try {
        await work();
      } finally {
        release();
      }
    },
    close() {
      door.close();
      for (const socket of open) socket.destroy();
    },
  };
}
/** Waits until this throws no more. */
async function settled(what, check) {
  let last;
  const done = async () => {
    try {
      await check();
      return true;
    } catch (error) {
      last = error;
    }
  };
  await until(what, done).catch((error) => {
    throw Object.assign(error, { cause: last });
  });
}

export const tests = [
  [
    "A server between two TypeScript Reactors ends during their exchange",
    { own: true },
    async ({ start }) => {
      const office = await startServer();
      let home;
      try {
        const { url, driveId: drive } = office;
        const write = async (peer, id, ...actions) =>
          (await peer.write.execute(id, "main", actions)).readable;
        const peer = { id: "office", url, drive, intervalMs: 100 };
        const peers = [{ ...peer, idleMs: 400 }];
        const server = await start({ ...OPEN, peers });
        // The Reactor at home comes back to the same address.
        await server.publish();
        home = await startConnect(server.url + "/graphql/r", drive);
        const everywhere = (id) => agree(id, office, server, home);

        const first = (await office.create("lab/sprint")).header.id;
        await write(office, first, task("office"));
        await settled("the document of the office", () => everywhere(first));
        const parentIdentifier = drive;
        const made = await home.write.createEmpty("lab/sprint", {
          parentIdentifier,
        });
        const second = made.documentId;
        await write(home, second, task("home"));
        await settled("the document from home", () => everywhere(second));

        const added = ["office", "home"];
        const edit = async (name, id, action) => {
          await action(id, name);
          added.push(name);
        };
        const own = (id, name) =>
          server.query(
            `mutation ($id: String!, $actions: [JSONObject!]!) {
              mutateDocument(documentIdentifier: $id, actions: $actions) { id }
            }`,
            { id, actions: [task(name)] },
          );
        for (let round = 0; round < 3; round++) {
          const all = [first, second].flatMap((id, n) => [
            edit(`office ${round} ${n}`, id, (id, name) =>
              write(office, id, task(name)),
            ),
            edit(`home ${round} ${n}`, id, (id, name) =>
              write(home, id, task(name)),
            ),
            edit(`server ${round} ${n}`, id, own),
          ]);
          await Promise.all(all);
          // The exchange of these edits is under way.
          await server.kill();
          await write(office, first, setGoal({ goal: `Away ${round}` }));
          await write(home, first, setGoal({ goal: `Offline ${round}` }));
          await server.start();
        }
        const tasks = [];
        for (const id of [first, second]) {
          await settled("one history", async () => {
            await everywhere(id);
            const goals = (await agree(id, server)).global.filter(
              ({ action }) => action.type === "SET_GOAL",
            );
            assert.equal(goals.length, id === first ? 6 : 0);
          });
          tasks.push(...(await server.read(id)).tasks.map(({ id }) => id));
        }
        assert.deepEqual(tasks.toSorted(), added.toSorted());
      } finally {
        await home?.close();
        await office.close();
      }
    },
  ],
  [
    "The online client creates, edits, listens and connects again",
    { own: true, one: "Open one for each drive" },
    async ({ start }) => {
      const server = await start({ node: { examples: true } });
      await server.publish();
      const door = await doorway(server.url);
      const { address, secrets, token } = server.people.first;
      const storage = new MemoryKeyStorage();
      await storage.saveKeyPair(JSON.parse(secrets.PH_RENOWN_PRIVATE_KEY));
      const keys = await new RenownCryptoBuilder()
        .withKeyPairStorage(storage)
        .build();
      const signer = new RenownCryptoSigner(keys, "Connect", {
        address,
        networkId: "eip155",
        chainId: 1,
      });
      const client = (signedIn) =>
        new GraphQLReactorClient({
          url: door.url + "/graphql",
          documentModels: [Sprint],
          signer,
          tokenProvider: async () =>
            signedIn ? (await token()).slice("Bearer ".length) : undefined,
        });
      const [mine, guest] = [client(true), client(false)];
      const goals = [];
      try {
        const draft = await mine.newDocument("lab/sprint", { name: "Plan" });
        const { id } = (await mine.create(draft)).header;
        await assert.rejects(guest.get(id));
        listen(mine, id, (doc) => goals.push(doc.state.global.goal));
        /** Changes the document as somebody else, until the client hears it. */
        const heard = (goal) =>
          until("the event of " + goal, async () => {
            await server.query(
              `mutation ($id: String!, $goal: String!) {
                Sprint { setGoal(documentIdOrSlug: $id, input: { goal: $goal }) { id } }
              }`,
              { id, goal },
            );
            return goals.includes(goal);
          });
        await heard("Listen");
        await mine.execute(id, "main", [task("a"), setGoal({ goal: "Ship" })]);
        await door.during(async () => {
          await server.kill();
          await server.start();
        });
        await heard("Connected again");
        await mine.execute(id, "main", [setGoal({ goal: "Later" })]);
        await mine.undo(id);
        const { state } = await mine.get(id);
        assert.equal(state.global.goal, "Connected again");
        assert.deepEqual(
          state.global.tasks.map(({ id }) => id),
          ["a"],
        );
        const { global } = await agree(id, server);
        const signers = global.map(({ signer }) => signer.app.key);
        assert(signers.includes(keys.did), "the client signs its edits");
      } finally {
        mine.dispose();
        guest.dispose();
        door.close();
      }
    },
  ],
];
