// Clients of a server that ends each connection after a time, as platforms do.
import assert from "node:assert/strict";
import { startDocumentChangesSubscription } from "@powerhousedao/reactor-browser/graphql-client";
import { createClient as eventStreams } from "graphql-sse";
import { createClient as webSockets } from "graphql-ws";
import { OPEN, until } from "../target.mjs";

const WATCH = `subscription { documentChanges { documents { id state } } }`;
const DONE = "Done";
const DOCUMENTS = `query ($after: String) {
  findDocuments(search: { type: "lab/sprint" }, paging: { limit: 100, cursor: $after }) {
    items { id state } cursor hasNextPage
  }
}`;

export const tests = [
  [
    "The clients of the reference open a connection again after its time",
    {
      own: true,
      not: "worker",
      because: "server.limits.connectionSeconds",
    },
    async ({ start }) => {
      const limits = { connectionSeconds: 1 };
      const server = await start({
        ...OPEN,
        server: { ...OPEN.server, limits },
      });
      const { authorization } = server.headers;
      const wsUrl = server.url.replace("http", "ws") + "/graphql/subscriptions";

      /** The documents that got their name, in this order. */
      const made = [];
      /** The connections and the documents that each client knows. */
      const clients = ["whole", "browser", "stream"].map((name) => ({
        name,
        connections: 0,
        known: new Set(),
        errors: [],
      }));
      const [whole, browser, stream] = clients;
      const note = (client, { documents }) => {
        for (const { id, state } of documents)
          if (state.global.name === DONE) client.known.add(id);
      };

      // This one reads the current state as soon as a connection listens, so
      // it misses nothing. The first pong of a connection tells it.
      let fresh = false;
      const gaps = [];
      const read = async () => {
        const connection = whole.connections;
        for (let after = null, more = true; more;) {
          const page = await server.query(DOCUMENTS, { after });
          const { items, cursor, hasNextPage } = page.findDocuments;
          note(whole, { documents: items });
          [after, more] = [cursor, hasNextPage];
        }
        whole.read = connection;
      };
      const error = (client) => (error) => client.errors.push(String(error));
      const reads = [];
      const socket = webSockets({
        url: wsUrl,
        connectionParams: { authorization },
        keepAlive: 50,
        retryWait: async () => {},
        on: {
          connected() {
            whole.connections++;
            fresh = true;
          },
          pong(received) {
            if (!received || !fresh) return;
            fresh = false;
            reads.push(read().catch(error(whole)));
          },
        },
      });
      const complete = () => {};
      socket.subscribe(
        { query: WATCH },
        {
          next({ data }) {
            note(whole, data.documentChanges);
            // Events are in order. So this client has to know all documents
            // before the ones of an event, after it read the state.
            if (whole.read !== whole.connections) return;
            const last = made.findLastIndex((id) =>
              data.documentChanges.documents.some((one) => one.id === id),
            );
            gaps.push(
              ...made.slice(0, last).filter((id) => !whole.known.has(id)),
            );
          },
          error: error(whole),
          complete,
        },
      );
      /** How many documents there were when each client had its connections. */
      let before = Infinity;
      const stop = startDocumentChangesSubscription({
        wsUrl,
        connectionParams: async () => {
          browser.connections++;
          return { authorization };
        },
        onEvent: (event) => {
          note(browser, event);
          // While it waits for a new connection, a stop leaves a rejected
          // promise that nobody handles. With an event it has a connection.
          if (made.slice(before).some((id) => browser.known.has(id))) stop();
        },
        onError: error(browser),
      });
      const events = eventStreams({
        url: server.url + "/graphql/stream",
        headers: { authorization },
        on: { connected: () => stream.connections++ },
      });
      events.subscribe(
        { query: WATCH },
        {
          next: ({ data }) => note(stream, data.documentChanges),
          error: error(stream),
          complete,
        },
      );

      try {
        await until("three connections of each client", async () => {
          const id = await server.create();
          made.push(id);
          await server.edit(id, DONE);
          return clients.every(({ connections, errors }) => {
            assert.deepEqual(errors, []);
            return connections >= 3;
          });
        });
        // The last connection of each client gets events too.
        before = made.length;
        await until("another event of each client", async () => {
          const id = await server.create();
          made.push(id);
          await server.edit(id, DONE);
          const later = made.slice(before);
          return clients.every(({ known }) =>
            later.some((id) => known.has(id)),
          );
        });
        await until("all documents", () =>
          made.every((id) => whole.known.has(id)),
        );
        assert.deepEqual(gaps, []);
        for (const { name, errors } of clients)
          assert.deepEqual(errors, [], name);
      } finally {
        stop();
        events.dispose();
        await socket.dispose();
        // The server ends after the test.
        await Promise.all(reads);
      }
    },
  ],
];
