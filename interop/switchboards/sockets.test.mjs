// Subscriptions over both WebSocket protocols and over an event stream.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { connect } from "node:net";
import { createClient as eventStreams } from "graphql-sse";
import { createClient as webSockets } from "graphql-ws";
import WebSocket from "ws";
import { EDIT, rename, until } from "../target.mjs";

const TRANSPORT = "graphql-transport-ws";
const LEGACY = "graphql-ws";
const PATH = "/graphql/subscriptions";
const WATCH = `subscription { documentChanges { documents { id state } } }`;
const JSON_STREAM = {
  accept: "text/event-stream",
  "content-type": "application/json",
};
const socketUrl = (server, path = PATH) =>
  server.url.replace("http", "ws") + path;

/**
 * One WebSocket, which keeps all that it hears. The client of Node 24 says
 * 1006 if the end arrives while it still unpacks compressed messages.
 */
class Client {
  heard = [];
  constructor(server, protocol = TRANSPORT) {
    this.token = server.token;
    this.legacy = protocol === LEGACY;
    this.socket = new WebSocket(socketUrl(server), protocol);
    // The end comes after an error too.
    this.socket.onerror = () => {};
    this.socket.onmessage = ({ data }) => this.heard.push(JSON.parse(data));
    this.closed = new Promise((done) => {
      this.socket.onclose = ({ code, reason }) => done(`${code} ${reason}`);
    });
    this.opened = once(this.socket, "open");
  }
  say(message) {
    this.socket.send(JSON.stringify(message));
  }
  async start() {
    await this.opened;
    this.say({
      type: "connection_init",
      payload: { authorization: this.token },
    });
    // Without an answer, the reason of the server says more than the time.
    const ended = this.closed.then((reason) => {
      if (!this.heard.length) throw Error(`the socket ended: ${reason}`);
    });
    const heard = until("the acknowledgement", () => this.heard.length);
    await Promise.race([heard, ended]);
    assert.equal(this.heard[0].type, "connection_ack");
    return this;
  }
  run(id, query, variables) {
    const type = this.legacy ? "start" : "subscribe";
    this.say({ id, type, payload: { query, variables } });
  }
  answers(id) {
    const kind = this.legacy ? "data" : "next";
    const own = this.heard.filter((m) => m.type === kind && m.id === id);
    return own.map((message) => message.payload);
  }
}
/** The server does not tell when a subscription listens. So this edits the
 * document, until each of them had an event. */
async function listening(server, id, heard) {
  await until("the subscriptions", async () => {
    await server.edit(id, "Does it listen?");
    return heard.every((names) => names(id).length);
  });
  // Events are in order, so after one of another document no earlier one is on
  // its way. It could already have the state of the next edit.
  const other = await server.create();
  await server.edit(other, "The last one");
  await until("the events before", () =>
    heard.every((names) => names(other).includes("The last one")),
  );
}
const names = (id, events) =>
  events
    .flatMap(({ data, errors }) => {
      assert(!errors, JSON.stringify(errors));
      return data.documentChanges.documents;
    })
    .filter((document) => document.id === id)
    .map((document) => document.state.global.name);

export const tests = [
  [
    "A new document is news for each account that can read it",
    { own: true, one: "Open one for each drive" },
    async ({ server }) => {
      const query = `subscription { documentChanges { type documents { id state } } }`;
      const watch = async (token) => {
        const client = new Client(server);
        client.token = token;
        await client.start();
        client.run("a", query);
        return client;
      };
      // With several servers behind the address, some are on another one.
      const tokens = Array(4).fill(server.token);
      const own = await Promise.all(tokens.map(watch));
      const stranger = await watch(await server.people.second.token());
      // Everybody can read this one, so all of them hear when they listen.
      const open = await server.create();
      await server.query(
        `mutation ($id: String!) {
          setDocumentProtection(documentIdOrSlug: $id, protected: false) { protected }
        }`,
        { id: open },
      );
      const all = [...own, stranger];
      const heard = (client) => (id) => names(id, client.answers("a"));
      await listening(server, open, all.map(heard).slice(0, -1));
      const opened = (name) => async () => {
        await server.edit(open, name);
        return heard(stranger)(open).includes(name);
      };
      await until("the subscription of the stranger", opened("Before"));

      const ids = [];
      for (let n = 0; n < 5; n++) ids.push(await server.create());
      const created = (client) =>
        client
          .answers("a")
          .map(({ data }) => data.documentChanges)
          .filter((event) => event.type === "CREATED")
          .flatMap((event) => event.documents.map(({ id }) => id))
          .filter((id) => ids.includes(id));
      await until("the new documents", () =>
        own.every((client) => created(client).length >= ids.length),
      );
      // The events are in order, so all of the new documents are before this.
      await until("the last edit", opened("After"));
      for (const client of own) assert.deepEqual(created(client), ids);
      // Other tests can give this account their documents.
      for (const id of ids) assert.deepEqual(heard(stranger)(id), []);
      for (const client of all) client.socket.close();
    },
  ],
  [
    "The clients of the reference get each change once",
    { one: "Open one for each drive" },
    async ({ server }) => {
      const id = await server.create();
      const { authorization } = server.headers;
      const socket = webSockets({
        url: socketUrl(server),
        connectionParams: { authorization },
        retryAttempts: 0,
      });
      const stream = eventStreams({
        url: server.url + "/graphql/stream",
        headers: { authorization },
        retryAttempts: 0,
      });
      const legacy = await new Client(server, LEGACY).start();
      legacy.run("a", WATCH);
      const heard = [socket, stream].map((client) => {
        const events = [];
        client.subscribe(
          { query: WATCH },
          {
            next: (event) => events.push(event),
            // `names` reports it. Thrown here, it would end the whole list,
            // also when the server closes after a failure.
            error: (error) => events.push({ errors: [String(error)] }),
            complete() {},
          },
        );
        return (id) => names(id, events);
      });
      heard.push((id) => names(id, legacy.answers("a")));
      await listening(server, id, heard);
      const all = ["One", "Two", "Three"];
      // An event has the state at its delivery, so a later edit can be in it.
      for (const name of all) {
        await server.edit(id, name);
        await until("the event of " + name, () =>
          heard.every((list) => list(id).includes(name)),
        );
      }
      const own = (list) => list.filter((name) => all.includes(name));
      for (const list of heard) assert.deepEqual(own(list(id)), all);

      // After its end, a subscription is silent and the connection goes on.
      legacy.say({ id: "a", type: "stop" });
      legacy.run("q", "{ __typename }");
      await until("the answer", () => legacy.answers("q").length);
      const before = legacy.answers("a").length;
      await server.edit(id, "Four");
      await until("the event", () => heard[0](id).includes("Four"));
      legacy.run("last", "{ __typename }");
      await until("the last answer", () => legacy.answers("last").length);
      assert.equal(legacy.answers("a").length, before);
      await socket.dispose();
      stream.dispose();
      legacy.socket.close();
    },
  ],
  [
    "A mutation runs once on each way",
    {},
    async ({ server }) => {
      const id = await server.create();
      for (const protocol of [TRANSPORT, LEGACY]) {
        const client = await new Client(server, protocol).start();
        client.run("m", EDIT, { id, actions: rename(protocol) });
        await until("the answer", () => client.answers("m").length);
        assert.equal(client.answers("m")[0].errors, undefined);
        client.socket.close();
      }
      const variables = { id, actions: rename("stream") };
      const answer = await server.fetch("/graphql/stream", {
        method: "POST",
        headers: JSON_STREAM,
        body: JSON.stringify({ query: EDIT, variables }),
      });
      assert.match(
        await answer.text(),
        /event: next\ndata: .*mutateDocument[^]*event: complete/,
      );
      assert.deepEqual(await server.names(id), [TRANSPORT, LEGACY, "stream"]);
    },
  ],
  [
    "Mistakes have the same codes as over HTTP",
    {},
    async ({ server }) => {
      for (const [query, wanted] of [
        ["{ document(", "GRAPHQL_PARSE_FAILED"],
        ["{ nowhere }", "GRAPHQL_VALIDATION_FAILED"],
        [
          "query ($id: String!) { document(idOrSlug: $id) { childIds } }",
          "BAD_USER_INPUT",
        ],
      ]) {
        const client = await new Client(server).start();
        client.run("a", query);
        await until("the error", () => client.heard.length > 1);
        const { payload } = client.heard[1];
        assert.equal((payload.errors ?? payload)[0].extensions.code, wanted);
        client.socket.close();
        const answer = await server.fetch("/graphql/stream", {
          method: "POST",
          headers: JSON_STREAM,
          body: JSON.stringify({ query }),
        });
        assert.match(await answer.text(), new RegExp(`"${wanted}"`));
      }
    },
  ],
  [
    "Refused before the upgrade",
    { own: true },
    async ({ server }) => {
      const upgrade = async (path, more = {}) => {
        const socket = connect(
          new URL(server.url).port,
          new URL(server.url).hostname,
        );
        const headers = {
          Host: "localhost",
          Connection: "Upgrade",
          Upgrade: "websocket",
          "Sec-WebSocket-Version": 13,
          "Sec-WebSocket-Key": randomBytes(16).toString("base64"),
          "Sec-WebSocket-Protocol": TRANSPORT,
          ...more,
        };
        const lines = Object.entries(headers).map((pair) => pair.join(": "));
        socket.write([`GET ${path} HTTP/1.1`, ...lines, "", ""].join("\r\n"));
        const [head] = await once(socket, "data");
        socket.destroy();
        return Number(String(head).split(" ")[1]);
      };
      assert.equal(await upgrade(PATH), 101);
      assert.equal(await upgrade("/graphql/missing/subscriptions"), 404);
      assert.equal(await upgrade(PATH, { "Sec-WebSocket-Protocol": "x" }), 400);
      assert.equal(
        await upgrade(PATH, { Origin: "https://evil.example" }),
        403,
      );
      assert.equal(await upgrade(PATH, { Authorization: "Bearer x" }), 401);

      const stream = async (body, headers) => {
        const init = {
          method: "POST",
          headers: { ...JSON_STREAM, ...headers },
          body,
        };
        return (await server.fetch("/graphql/stream", init)).status;
      };
      const query = JSON.stringify({ query: WATCH });
      assert.equal(await stream(query, { accept: "text/html" }), 406);
      assert.equal(await stream(query, { authorization: "x" }), 401);
      assert.equal(await stream("{"), 400);
    },
  ],
  [
    "How a socket ends",
    {},
    async ({ server }) => {
      const twice = await new Client(server).start();
      twice.say({ type: "connection_init" });
      assert.match(await twice.closed, /^4429 /);
      const early = new Client(server);
      await early.opened;
      early.run("a", WATCH);
      assert.match(await early.closed, /^1011 /);
      const broken = new Client(server);
      await broken.opened;
      broken.socket.send("{");
      assert.match(await broken.closed, /^1002 /);
      // A client that sends everything at once gets everything in order.
      const eager = new Client(server, LEGACY);
      await eager.opened;
      eager.say({ type: "connection_init" });
      eager.run("q", "{ __typename }");
      await until("its answers", () => eager.heard.length >= 3);
      const kinds = eager.heard.map((message) => message.type);
      assert.deepEqual(kinds, ["connection_ack", "data", "complete"]);
      eager.say({ type: "connection_terminate" });
      assert.match(await eager.closed, /^1000 /);
      // A client that leaves gets an answer, so its socket does not stay open.
      for (const [end, wanted] of [
        [[], /^1005 /],
        [[1000], /^1000 /],
        [[4321, "bye"], /^4321 /],
      ]) {
        const leaving = await new Client(server).start();
        leaving.run("a", WATCH);
        leaving.socket.close(...end);
        assert.match(await leaving.closed, wanted);
      }
    },
  ],
  [
    "An account that ends",
    { own: true, one: "Open one for each drive" },
    async ({ start }) => {
      // The server asks the service again after this time.
      const renown = { cacheTtlMs: 500 };
      const server = await start({ node: { examples: true, renown } });
      const id = await server.create();
      const { second } = server.people;
      const client = await new Client(server).start();
      client.run("a", WATCH);
      const heard = (id) => names(id, client.answers("a"));
      await listening(server, id, [heard]);
      await server.query(
        `mutation { grantDocumentPermission(documentIdOrSlug: "${id}", userAddress: "${second.address}", permission: WRITE) { permission } }`,
      );
      server.people.revoked = true;
      const headers = { authorization: await second.token() };
      // The first events can still come from the time before.
      await until("the end of the client", async () => {
        await server.edit(id, "Secret", { headers });
        return client.socket.readyState === WebSocket.CLOSED;
      });
      assert.equal(await client.closed, "4403 credential-revoked");
      // Another server of a fleet asks the service again a moment later.
      await until("a refused request", async () => {
        return (await server.ask("{ __typename }")).status === 401;
      });
    },
  ],
];
