// Queries, mutations and the errors that a client can get.
import assert from "node:assert/strict";
import { get } from "node:http";
import { once } from "node:events";
import { CREATE, EDIT, LATER, PUBLIC, rename, until } from "../target.mjs";

const add = (id, title) => ({
  type: "ADD_TASK",
  scope: "global",
  input: { id, title },
});
const RENAME = `mutation { renameDocument(documentIdOrSlug: "nothing", name: "a") { id } }`;
const code = ({ errors }) => errors?.[0].extensions?.code;

export const tests = [
  [
    "A document from its start to its end",
    {},
    async ({ server }) => {
      const id = await server.create();
      await server.query(EDIT, {
        id,
        actions: [add("a", "One"), ...rename("Two")],
      });
      const { document } = await server.query(
        `query ($id: String!) { document(idOrSlug: $id) {
        document { id documentType state } childIds
      } }`,
        { id },
      );
      assert.equal(document.document.documentType, "lab/sprint");
      const { name, tasks } = document.document.state.global;
      assert.deepEqual(
        [name, tasks],
        ["Two", [{ id: "a", title: "One", done: false }]],
      );

      // A mutation of the model itself, with its answer.
      const { Sprint } = await server.query(
        `mutation ($id: String!) { Sprint {
        completeTask(documentIdOrSlug: $id, input: { id: "a" }) { state { global { tasks { done } } } }
      } }`,
        { id },
      );
      assert.equal(Sprint.completeTask.state.global.tasks[0].done, true);

      assert.equal(
        (
          await server.query(
            "mutation ($id: String!) { deleteDocument(idOrSlug: $id) }",
            { id },
          )
        ).deleteDocument,
        true,
      );
      const gone = await server.ask(
        "query ($id: String!) { document(idOrSlug: $id) { document { id } } }",
        { id },
      );
      assert.equal(code(gone), "NOT_FOUND");
    },
  ],
  [
    "History and lists come in pages",
    {},
    async ({ server }) => {
      const parent = await server.drive();
      const ids = [];
      for (let n = 0; n < 3; n++) ids.push(await server.create({ parent }));
      const query = `query ($parent: String!, $after: String) {
      findDocuments(search: { parentId: $parent }, paging: { limit: 2, cursor: $after }) {
        items { id } cursor hasNextPage
      }
    }`;
      const first = (await server.query(query, { parent })).findDocuments;
      assert.deepEqual([first.items.length, first.hasNextPage], [2, true]);
      const after = first.cursor;
      const last = (await server.query(query, { parent, after })).findDocuments;
      assert.equal(last.hasNextPage, false);
      const found = [...first.items, ...last.items].map((item) => item.id);
      assert.deepEqual(found.toSorted(), ids.toSorted());

      const actions = Array.from({ length: 101 }, (_, n) =>
        rename(`Edit ${n}`),
      ).flat();
      await server.query(EDIT, { id: ids[0], actions });
      // It reads 100 at once.
      assert.equal((await server.names(ids[0])).length, 101);
    },
  ],
  [
    "A job that nobody waits for",
    {},
    async ({ server }) => {
      const id = await server.create();
      const { mutateDocumentAsync: job } = await server.query(LATER, {
        id,
        actions: rename("Later"),
      });
      const status = async () =>
        (
          await server.query(
            "query ($job: String!) { jobStatus(jobId: $job) { status } }",
            { job },
          )
        ).jobStatus.status;
      await until("the job", async () => (await status()) === "READ_READY");
      assert.deepEqual(await server.names(id), ["Later"]);
    },
  ],
  [
    "The error of a model stays in the history",
    {},
    async ({ server }) => {
      const id = await server.create();
      await server.query(EDIT, {
        id,
        actions: [add("a", "One"), add("a", "Again")],
      });
      const { documentOperations } = await server.query(
        `query ($id: String!) { documentOperations(filter: { documentId: $id, scopes: ["global"] }) {
        items { index error }
      } }`,
        { id },
      );
      assert.deepEqual(documentOperations.items, [
        { index: 0, error: null },
        { index: 1, error: "DuplicateTask" },
      ]);
    },
  ],
  [
    "Each mistake has its code",
    {},
    async ({ server }) => {
      const id = await server.create();
      const read =
        "query ($id: String!) { document(idOrSlug: $id) { document { id } } }";
      const deep = (open, end, levels) =>
        `{ document(identifier: ${open.repeat(levels)}1${end.repeat(levels)}) }`;
      for (const [query, variables, status, wanted] of [
        ["{ document(", {}, 400, "GRAPHQL_PARSE_FAILED"],
        ["{ nowhere }", {}, 400, "GRAPHQL_VALIDATION_FAILED"],
        [read, {}, 400, "BAD_USER_INPUT"],
        [read, { id: ["a"] }, 400, "BAD_USER_INPUT"],
        [read, { id: "" }, 200, "BAD_USER_INPUT"],
        [read, { id: "nothing" }, 200, "NOT_FOUND"],
        [RENAME, {}, 200, "NOT_FOUND"],
        [
          `mutation { createEmptyDocument(documentType: "test/nothing") { id } }`,
          {},
          200,
          "INTERNAL_SERVER_ERROR",
        ],
        [
          `mutation ($id: String!) { addRelationship(sourceIdOrSlug: $id, targetIdOrSlug: $id, relationshipType: "child") { id } }`,
          { id },
          200,
          "OPERATION_REJECTED",
        ],
        // The stack of the Worker has 1 MB, and a stack that is full ends it.
        [deep("[", "]", 70), {}, 200, "QUERY_TOO_COMPLEX"],
        [deep("[", "]", 200_000), {}, 200, "QUERY_TOO_COMPLEX"],
        [deep("{a:", "}", 200_000), {}, 200, "QUERY_TOO_COMPLEX"],
      ]) {
        const answer = await server.ask(query, variables);
        assert.deepEqual(
          [answer.status, code(answer)],
          [status, wanted],
          `${query.slice(0, 100)} ${JSON.stringify(answer).slice(0, 300)}`,
        );
      }
    },
  ],
  [
    "Requests that are no query",
    {},
    async ({ server }) => {
      const headers = { "content-type": "application/json" };
      const post = (body, more) =>
        server.fetch("/graphql", { method: "POST", headers, body, ...more });
      const ask = (query) =>
        server.fetch("/graphql?query=" + encodeURIComponent(query));
      const status = async (answer) => (await answer).status;
      assert.equal(await status(post("{")), 400);
      assert.equal(await status(ask("{ __typename }")), 200);
      assert.equal(await status(ask(CREATE)), 405);
      assert.equal(
        await status(
          server.fetch("/graphql/missing", {
            method: "POST",
            headers,
            body: `{"query":"{ __typename }"}`,
          }),
        ),
        404,
      );
      assert.equal(await status(server.fetch("/nothing")), 404);
      const elsewhere = { ...headers, "drive-id": "nothing" };
      const wrong = await post(`{"query":"{ __typename }"}`, {
        headers: elsewhere,
      });
      assert.equal(wrong.status, 421);
      assert.deepEqual(await wrong.json(), {
        error: "wrong-shard",
        driveId: "nothing",
      });
      const head = await server.fetch("/health", { method: "HEAD" });
      assert.equal(head.status, 200);
    },
  ],
  [
    "A large body",
    { own: true },
    async ({ start }) => {
      const limits = { maxBodyBytes: 2 ** 20 };
      const server = await start({
        node: { examples: true },
        server: { limits },
      });
      const query = (bytes) => server.ask("{ __typename }" + " ".repeat(bytes));
      assert.equal((await query(2 ** 19)).status, 200);
      const refused = await query(2 ** 20);
      assert.deepEqual(
        [refused.status, code(refused)],
        [413, "PAYLOAD_TOO_LARGE"],
      );
    },
  ],
  [
    "Only the public address, and no page from elsewhere",
    { own: true },
    async ({ server }) => {
      // `fetch` does not send this header.
      const under = async (host, path, more) => {
        const headers = { host, ...more };
        const [answer] = await once(
          get(server.url + path, { headers }),
          "response",
        );
        return [
          answer.statusCode,
          Buffer.concat(await answer.toArray()).toString(),
        ];
      };
      const { hostname } = new URL(PUBLIC);
      assert.equal((await under(hostname, "/explorer"))[0], 200);
      // Whoever watches the server cannot know its name.
      assert.equal((await under("evil.example", "/health"))[0], 200);
      const query = "/graphql?query={__typename}";
      const [status, text] = await under("evil.example", query);
      assert.equal(status, 403, text);
      assert.match(text, /HOST_NOT_ALLOWED/);
      // The browser gives this answer to no page of another server.
      const origin = "https://evil.example";
      const answer = await server.fetch(query, { headers: { origin } });
      assert.equal(answer.headers.get("access-control-allow-origin"), null);
    },
  ],
  [
    "The link of a drive",
    { one: "The answer of `/d/<drive>` has a GraphQL address with the drive" },
    async ({ server }) => {
      const id = await server.drive();
      const link = await server.json(`/d/${id}`);
      assert.equal(link.id, id);
      assert.match(link.graphqlEndpoint, /\/graphql\/r$/);
      assert.equal((await server.fetch("/d/nothing")).status, 404);
    },
  ],
];
