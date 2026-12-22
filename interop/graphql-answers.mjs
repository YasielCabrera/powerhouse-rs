// Send the same requests to a TypeScript and a Rust server and compare what
// the typed model endpoints store and answer.
import assert from "node:assert/strict";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { Intake } from "./intake.ts";
import { rust, until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";

const active = [];
const hold = async (promise) => {
  const peer = await promise;
  active.unshift(peer);
  return peer;
};
async function send(peer, route, query, variables = {}) {
  const response = await fetch(new URL(route, peer.url), {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query, variables }),
    signal: AbortSignal.timeout(16_000),
  });
  return { status: response.status, ...(await response.json()) };
}
const ask = async (...request) => {
  const reply = await send(...request);
  assert.equal(reply.errors, undefined, JSON.stringify(reply.errors));
  assert.equal(reply.status, 200);
  return reply.data;
};

try {
  const ts = await hold(
    startServer([Intake, reactorDriveDocumentModelModule], undefined, {
      modelGraphs: true,
      address: "0x0000000000000000000000000000000000000011",
      token: async () => undefined,
      trusted: { address: "", key: "" },
    }),
  );
  const rs = await hold(rust("--intake"));
  const servers = [ts, rs];
  const both = (work) => Promise.all(servers.map(work));

  /** The actions that both servers stored in a scope, from the row `first`. */
  async function stored(ids, scope, count, first = 0) {
    const [expected, actual] = await both((peer, i) =>
      until(async () => {
        const { documentOperations } = await ask(
          peer,
          "r",
          `query($id: String!, $scopes: [String!]) {
            documentOperations(filter: { documentIdOrSlug: $id, scopes: $scopes }) {
              items { index error action { type scope input } }
            }
          }`,
          { id: ids[i], scopes: [scope] },
        );
        assert.equal(documentOperations.items.length, count);
        return documentOperations.items.slice(first);
      }, "stored operations"),
    );
    assert.deepEqual(actual, expected);
    return actual.map((operation) => operation.action);
  }
  const create = (route, namespace) =>
    both(async (peer) => {
      const query = `mutation { ${namespace} { createEmptyDocument { id } } }`;
      return (await ask(peer, route, query))[namespace].createEmptyDocument.id;
    });

  const intake = await create("intake", "Intake");
  const answer =
    "{ state { global { label count tasks { id priority limit notes } } } revisionsList { scope revision } }";
  /** Run a typed mutation on both servers and compare the answers. */
  async function typed(field, parameters = "", variables = {}) {
    const [expected, actual] = await both((peer, i) =>
      ask(
        peer,
        "intake",
        `mutation($id: String! ${parameters}) { Intake { ${field.replace("(", "(documentIdOrSlug: $id, ")} ${answer} } }`,
        { id: intake[i], ...variables },
      ),
    );
    assert.deepEqual(actual, expected, field);
  }
  await typed("mark(input: {})");
  await typed('mark(input: { n: null, label: "x" })');
  await typed("mark(input: $input)", "$input: Intake_MarkInput!", {
    input: { label: null },
  });
  await typed("mark(input: $input)", "$input: Intake_MarkInput! = { n: 7 }");
  await typed("mark(input: { n: $n })", "$n: Int");
  await typed('addTask(input: { id: "1", detail: {} })');
  await typed("addTask(input: $input)", "$input: Intake_AddTaskInput!", {
    input: { id: "2", notes: [{}, { text: "b", detail: { limit: null } }] },
  });
  await typed('addTask(input: { id: "3", notes: { detail: null } })');
  // The generic mutation takes any JSON, so neither server knows defaults.
  await both((peer, i) =>
    ask(
      peer,
      "r",
      "mutation($id: String!, $actions: [ActionInput!]!) { execute(documentIdOrSlug: $id, actions: $actions) { id } }",
      { id: intake[i], actions: [Intake.actions.mark({})] },
    ),
  );
  assert.deepEqual(
    (await stored(intake, "global", 9)).map((action) => action.input),
    [
      { n: 5, label: "dflt" },
      { n: null, label: "x" },
      { n: 5, label: null },
      { n: 7, label: "dflt" },
      { n: 5, label: "dflt" },
      { id: "1", detail: { priority: "LOW", limit: 10 } },
      {
        id: "2",
        notes: [
          { text: "empty", detail: { priority: "LOW", limit: 2 } },
          { text: "b", detail: { priority: "LOW", limit: null } },
        ],
      },
      { id: "3", notes: [{ text: "empty", detail: null }] },
      {},
    ],
  );
  console.log("PASS  input defaults store the same actions on both servers");

  await typed("clear(input: {})");
  const cleared = (await stored(intake, "global", 10)).at(-1);
  assert.deepEqual(cleared, { type: "CLEAR", scope: "global", input: {} });
  const drives = await create("reactor-drive", "ReactorDrive");
  const folders = [
    'addFolder(D, input: { folderId: "docs", name: "Docs" }) { documentType }',
    'addFolder(D, input: { folderId: "old", parentFolderId: "docs", name: "Old" }) { documentType }',
    'updateFolder(D, input: { folderId: "old", parentFolderId: null }) { documentType }',
    'removeFolderAsync(D, input: { folderId: "old" })',
  ];
  await both(async (peer, i) => {
    for (const field of folders) {
      const typedField = field.replace("(D,", "(documentIdOrSlug: $id,");
      const query = `mutation($id: String!) { ReactorDrive { ${typedField} } }`;
      await ask(peer, "reactor-drive", query, { id: drives[i] });
    }
  });
  // The first two rows create the document, with another id on each server.
  const placed = await stored(drives, "document", 6, 2);
  assert.deepEqual(
    placed.map(({ type, input }) => [type, input]),
    [
      ["ADD_FOLDER", { folderId: "docs", name: "Docs" }],
      ["ADD_FOLDER", { folderId: "old", parentFolderId: "docs", name: "Old" }],
      ["UPDATE_FOLDER", { folderId: "old", parentFolderId: null }],
      ["REMOVE_FOLDER", { folderId: "old" }],
    ],
  );
  console.log("PASS  empty inputs and drive folders store the same actions");
} finally {
  for (const peer of active) await peer.close();
}
