// Who may do what: nobody, an account without rights, and the administrator.
import assert from "node:assert/strict";
import { EDIT, rename } from "../target.mjs";

const NOBODY = { headers: { authorization: undefined } };
const READ =
  "query ($id: String!) { document(idOrSlug: $id) { document { id } } }";
const code = ({ errors }) => errors?.[0].extensions?.code ?? "none";
const second = async (server) => ({
  headers: { authorization: await server.people.second.token() },
});

export const tests = [
  [
    "A token that counts, and others",
    { own: true },
    async ({ server }) => {
      const { first } = server.people;
      for (const [authorization, status] of [
        [await first.token(60), 200],
        ["Bearer broken", 401],
        ["Basic YTpi", 401],
        // At most seven days.
        [await first.token(30 * 24 * 3600), 401],
      ]) {
        const answer = await server.ask(
          "{ __typename }",
          {},
          { headers: { authorization } },
        );
        assert.equal(answer.status, status, authorization);
        if (status === 401) assert.equal(code(answer), "UNAUTHENTICATED");
      }
    },
  ],
  [
    "Permissions of a document",
    { own: true },
    async ({ server }) => {
      const id = await server.create();
      const other = await second(server);
      const tries = async (caller) => {
        const actions = rename("By another");
        return [
          code(await server.ask(READ, { id }, caller)),
          code(await server.ask(EDIT, { id, actions }, caller)),
        ];
      };
      // A list leaves out what the caller may not read.
      const listed = async (caller) => {
        const find = `{ findDocuments(search: { type: "lab/sprint" }, paging: { limit: 500 }) { items { id } } }`;
        const { items } = (await server.query(find, {}, caller)).findDocuments;
        return items.some((item) => item.id === id);
      };
      const change = (field, more = "") =>
        server.query(
          `mutation ($id: String!, $user: String!) {
          ${field}(documentIdOrSlug: $id, userAddress: $user${more}) ${more && "{ permission }"}
        }`,
          { id, user: server.people.second.address },
        );
      // Nobody learns that the document exists.
      const none = ["NOT_FOUND", "FORBIDDEN"];
      assert.deepEqual(await tries(NOBODY), none);
      assert.deepEqual(await tries(other), none);
      assert.equal(await listed(other), false);

      await change("grantDocumentPermission", ", permission: READ");
      assert.deepEqual(await tries(other), ["none", "FORBIDDEN"]);
      assert.equal(await listed(other), true);
      await change("grantDocumentPermission", ", permission: WRITE");
      assert.deepEqual(await tries(other), ["none", "none"]);
      assert.deepEqual(await server.names(id), ["By another"]);

      await change("revokeDocumentPermission");
      assert.deepEqual(await tries(other), none);
      assert.equal(await listed(other), false);
    },
  ],
  [
    "Only an administrator changes the server",
    { own: true },
    async ({ server }) => {
      const other = await second(server);
      const id = await server.create();
      for (const [query, stranger] of [
        [
          `mutation { setDocumentProtection(documentIdOrSlug: "${id}", protected: false) { protected } }`,
          "UNAUTHENTICATED",
        ],
        [
          `mutation { Packages { uninstallPackage(name: "@team/notes") } }`,
          "FORBIDDEN",
        ],
      ])
        for (const caller of [NOBODY, other]) {
          const answer = await server.ask(query, {}, caller);
          const wanted = caller === other ? "FORBIDDEN" : stranger;
          assert.equal(code(answer), wanted, query + JSON.stringify(answer));
        }
    },
  ],
];
