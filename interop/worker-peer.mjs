// The Worker with the interface of the native peer in mesh-peer.mjs, so that
// one script runs against both. It uses only GraphQL. A Worker exchanges with
// its `peers` by itself, so it has no `sync`.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { createAction, hashDocumentStateForScope } from "document-model";
import { positionalOperations } from "@powerhousedao/shared/document-model";
import { start } from "./target.mjs";

const STATE = `query ($id: String!) {
  document(identifier: $id) { document { state } }
}`;
/** The platform ends an object 10 seconds after its last work. In a busy minute
 * that is the write of the counters, 5 seconds after the last request. */
const NAP = 18_000;
const REACTOR = { path: "/graphql/r" };

/** How a test makes and changes documents of a server without its files. */
export function graphql(server) {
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
  return { create, apply };
}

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
  const { create, apply } = graphql(server);
  const effective = async (id) =>
    Object.values(
      Object.groupBy(await server.operations(id), (row) => row.action.scope),
    ).flatMap(positionalOperations);
  const get = async (id) => {
    const { document } = await server.query(STATE, { id });
    const state = document.document.state;
    const rows = await effective(id);
    return {
      id,
      state: state.global,
      hash: hashDocumentStateForScope({ state }),
      operations: rows.map((row) => row.id),
    };
  };
  /** Takes the last change back. After this, it takes that back. */
  const retract = async ({ id }) => {
    const rows = await effective(id);
    const last = rows.findLast((row) => row.action.scope === "global");
    return apply(id, "RETRACT", { target: last.action.id });
  };
  const starts = async () => {
    const metrics = await server.text("/metrics");
    return Number(/^powerhouse_starts_total (\d+)/m.exec(metrics)?.[1]);
  };
  const commands = {
    /** A document with its entry in the list of a drive. */
    async file({ id: drive, type, name }) {
      const id = await create(type, name, drive);
      // This type of drive has its own names, and the new entry has the ID.
      const { state } = await get(drive);
      if (state.nodes) await apply(drive, "UPDATE_FILE", { id, name });
      return id;
    },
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
    get,
    /** Waits until the object slept, although its clients are connected. The
     * question itself wakes it. */
    async sleep() {
      const before = await starts();
      assert(before > 0, "no counter of the starts");
      // The question and an exchange with a peer both begin the rest again.
      // The pauses between exchanges grow with the time since the last change,
      // so a longer nap has room for a whole rest.
      for (let nap = 1; nap <= 3; nap++) {
        await delay(nap * NAP);
        if ((await starts()) > before) return;
      }
      throw Error("the object did not sleep");
    },
    close: () => server.close(),
  };
}
