// The Worker with the interface of the native peer in mesh-peer.mjs, so that
// one script runs against both. It uses only GraphQL. A Worker exchanges with
// its `peers` by itself, so it has no `sync`.
import { createAction, hashDocumentStateForScope } from "document-model";
import { positionalOperations } from "@powerhousedao/shared/document-model";
import { start } from "./target.mjs";

const STATE = `query ($id: String!) {
  document(identifier: $id) { document { state } }
}`;
const REACTOR = { path: "/graphql/r" };

/** `settings` are added to the ones of a server with example models. */
export async function worker({ node, authorization, ...settings } = {}) {
  const server = await start({
    kind: "worker",
    settings: {
      ...settings,
      node: { examples: true, ...node },
      // An erasure needs an administrator. Everybody can use a document that
      // has no rules of its own.
      authorization: {
        policy: "DOCUMENT_PERMISSIONS",
        protectedByDefault: false,
        ...authorization,
      },
      privacy: { intervalMs: 100 },
    },
    secrets: {
      PH_PRIVACY_DEPLOYMENT_SECRET: "example-privacy-key-for-the-tests-only",
    },
  });
  if ((await server.text("/health")) !== "OK") {
    const log = server.server.log();
    await server.close();
    throw Error(`the Worker did not start: ${log}`);
  }
  const create = async (type, name, parent) => {
    const { createEmptyDocument } = await server.query(
      `mutation ($type: String!, $parent: String) {
        createEmptyDocument(documentType: $type, parentIdOrSlug: $parent) { id }
      }`,
      { type, parent },
      REACTOR,
    );
    const { id } = createEmptyDocument;
    // A name is one more operation.
    if (name)
      await server.query(
        `mutation ($id: String!, $name: String!) {
        renameDocument(documentIdOrSlug: $id, name: $name) { id }
      }`,
        { id, name },
        REACTOR,
      );
    return id;
  };
  const apply = async (id, kind, input) => {
    const { execute } = await server.query(
      `mutation ($id: String!, $actions: [ActionInput!]!) {
        execute(documentIdOrSlug: $id, actions: $actions) { state }
      }`,
      { id, actions: [createAction(kind, input)] },
      REACTOR,
    );
    return execute.state.global;
  };
  const effective = async (id) =>
    Object.values(
      Object.groupBy(await server.operations(id), (row) => row.action.scope),
    ).flatMap(positionalOperations);
  /** Takes the last change back. After this, it takes that back. */
  const retract = async ({ id }) => {
    const rows = await effective(id);
    const last = rows.findLast((row) => row.action.scope === "global");
    return apply(id, "RETRACT", { target: last.action.id });
  };
  const commands = {
    undo: retract,
    redo: retract,
    delete: ({ id }) =>
      server.query(
        `mutation ($id: String!) { deleteDocument(idOrSlug: $id, propagate: ORPHAN) }`,
        { id },
        REACTOR,
      ),
    purge: ({ id }) =>
      server.query(
        `mutation ($ids: [ID!]!) { requestErasure(ids: $ids) { requestId } }`,
        { ids: [id] },
        { path: "/graphql/privacy" },
      ),
  };
  return {
    server,
    url: server.url + REACTOR.path,
    create,
    apply,
    call: (name, fields) => commands[name](fields),
    operations: (id) => server.operations(id),
    async get(id) {
      const { document } = await server.query(STATE, { id });
      const state = document.document.state;
      const rows = await effective(id);
      return {
        id,
        state: state.global,
        hash: hashDocumentStateForScope({ state }),
        operations: rows.map((row) => row.id),
      };
    },
    close: () => server.close(),
  };
}
