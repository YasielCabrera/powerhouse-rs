// Send the same requests to a TypeScript and a Rust server and compare what
// the typed model endpoints store and answer.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createClient } from "graphql-sse";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { initializeAuth } from "document-model";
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

  /** The status, and the text and code of each error. */
  const failure = async (peer, route, query, variables) => {
    const reply = await send(peer, route, query, variables);
    const { status, errors = [] } = reply;
    const answers = errors.map((e) => [e.extensions?.code, e.message]);
    return { status, errors: answers };
  };
  const same = async (query, variables = {}, route = "r") => {
    const [expected, actual] = await both((peer) =>
      failure(peer, route, query, variables),
    );
    assert.deepEqual(actual, expected, query);
    return actual;
  };
  /** The two parsers and validators use words of their own. */
  const sameCode = async (query, code) => {
    for (const peer of servers) {
      const { status, errors } = await failure(peer, "r", query);
      assert.deepEqual([status, errors[0][0]], [400, code], query);
      const url = new URL("r", peer.url);
      url.searchParams.set("query", query);
      const headers = { "apollo-require-preflight": "true" };
      const reply = await fetch(url, { headers });
      const body = await reply.json();
      assert.equal(reply.status, 400, query);
      assert.equal(body.errors[0].extensions.code, code, query);
    }
  };
  await sameCode("{ document(", "GRAPHQL_PARSE_FAILED");
  await sameCode("{ nowhere }", "GRAPHQL_VALIDATION_FAILED");
  await sameCode(
    "{ document(idOrSlug: 5) { document { id } } }",
    "GRAPHQL_VALIDATION_FAILED",
  );
  await sameCode(
    "query($id: String!) { document(idOrSlug: $id) { document { id } } }",
    "BAD_USER_INPUT",
  );
  const read =
    "query($id: String!) { document(idOrSlug: $id) { document { id } } }";
  const find =
    "query($paging: PagingInput, $view: ViewFilterInput) { findDocuments(search: {}, paging: $paging, view: $view) { cursor } }";
  const run =
    "mutation($id: String!, $actions: [ActionInput!]!) { execute(documentIdOrSlug: $id, actions: $actions) { id } }";
  for (const [query, variables] of [
    [read, {}],
    [read, { id: null }],
    [read, { id: 5 }],
    [read, { id: ["a", { b: { c: {} } }] }],
    [find, { paging: 5 }],
    [find, { paging: { limit: "many", offset: 1.5 } }],
    [find, { paging: { limit: 2 ** 40 } }],
    [find, { view: { scopes: ["global", null] } }],
    [run, { id: "a", actions: [{ type: "X" }] }],
    [run, { id: "a" }],
  ]) {
    const { status, errors } = await same(query, variables);
    assert.equal(status, 400);
    assert(errors.every(([code]) => code === "BAD_USER_INPUT"));
  }
  const named = async (operationName) =>
    both(async (peer) => {
      const reply = await fetch(new URL("r", peer.url), {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          query: "query A { __typename } query B { __typename }",
          operationName,
        }),
      });
      const [error] = (await reply.json()).errors;
      return [reply.status, error.extensions.code, error.message];
    });
  for (const name of ["C", undefined]) {
    const [expected, actual] = await named(name);
    assert.deepEqual(actual, expected);
    assert.equal(actual[1], "OPERATION_RESOLUTION_FAILURE");
  }
  for (const body of [
    {},
    { query: null },
    { query: "" },
    [{ query: "{ __typename }" }],
    { query: "{ __typename }", variables: "x" },
  ]) {
    for (const peer of servers) {
      const reply = await fetch(new URL("r", peer.url), {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      const [error] = (await reply.json()).errors;
      assert.deepEqual(
        [reply.status, error.extensions.code],
        [400, "BAD_REQUEST"],
        JSON.stringify(body),
      );
    }
  }
  console.log("PASS  invalid requests have status 400 and the standard codes");

  const document = '{ document(idOrSlug: "no-such") { document { id } } }';
  for (const peer of servers) {
    const { status, errors } = await failure(peer, "r", run, {
      id: "no-such",
      actions: [Intake.actions.mark({})],
    });
    // TypeScript writes "Document no-such not found" here.
    assert.deepEqual([status, errors[0][0]], [200, "INTERNAL_SERVER_ERROR"]);
    assert.match(
      errors[0][1],
      /^Failed to execute actions: Document .*no-such/,
    );
  }
  const bothNames =
    'mutation { deleteDocument(idOrSlug: "a", identifier: "b") }';
  assert.deepEqual((await same(bothNames)).errors, [
    ["BAD_USER_INPUT", "Pass idOrSlug or identifier, not both."],
  ]);
  await same("mutation { deleteDocument }");
  await same(
    'mutation { createEmptyDocument(documentType: "a/b", parentIdOrSlug: "a", parentIdentifier: "b") { id } }',
  );
  await same(
    'query($at: ConsistencyTokenInput) { document(idOrSlug: "a", consistency: $at) { document { id } } }',
    { at: { version: 2, createdAtUtcIso: "", coordinates: [] } },
  );
  await same("{ document { document { id } } }");
  for (const peer of servers) {
    const [[code, message]] = (await failure(peer, "r", document)).errors;
    assert.equal(code, "NOT_FOUND");
    assert.match(message, /Document not found: no-such$/);
  }
  // The author's own text decides nothing.
  const again = 'addTask(documentIdOrSlug: $id, input: { id: "same" })';
  const twice = await both(async (peer, i) => {
    const query = `mutation($id: String!) { Intake { ${again} { id } } }`;
    await ask(peer, "intake", query, { id: intake[i] });
    const { status, errors } = await failure(peer, "intake", query, {
      id: intake[i],
    });
    return [status, ...errors];
  });
  assert.deepEqual(twice[1], twice[0]);
  assert.deepEqual(twice[1], [
    200,
    ["OPERATION_REJECTED", "FORBIDDEN: a second same"],
  ]);
  console.log("PASS  failed requests have the codes and texts of TypeScript");

  // The protocol versions of a new document depend on its parent.
  const type = "lab/sprint";
  const secret = await ts.write.create(await ts.read.newDocument(type));
  const { documentId: hidden } = await secret.readable;
  const owner = {
    id: "owner",
    effect: "allow",
    description: "owner",
    principal: { address: "0x0000000000000000000000000000000000000011" },
    capability: { can: "execute" },
  };
  const protect = initializeAuth({ version: 1, grants: [owner] });
  await (
    await ts.write.execute(hidden, "main", [protect])
  ).readable;
  const own = { type, name: "Hidden", protected: true };
  const parents = [hidden, await rs.call("create", own)];
  const defaults =
    "query($id: String) { createDefaults(parentIdOrSlug: $id) { signaturePolicy } }";
  await both(async (peer, i) => {
    await ask(peer, "r", defaults, { id: intake[i] });
    for (const id of [parents[i], "no-such"]) {
      const { errors } = await failure(peer, "r", defaults, { id });
      assert.equal(errors[0]?.[0], "FORBIDDEN", id);
    }
  });
  console.log("PASS  the defaults for a document need a readable parent");

  // A client can subscribe after the job ended.
  await both(async (peer, i) => {
    const { executeAsync } = await ask(
      peer,
      "r",
      `mutation($id: String!, $actions: [ActionInput!]!) {
        executeAsync(documentIdOrSlug: $id, actions: $actions) { id }
      }`,
      {
        id: intake[i],
        actions: [
          {
            id: randomUUID(),
            type: "MARK",
            scope: "global",
            input: {},
            timestampUtcMs: new Date().toISOString(),
          },
        ],
      },
    );
    const { id: job } = executeAsync;
    const final = ["READ_READY", "READ_MODELS_READY"];
    const query = "query($id: String!) { jobStatus(jobId: $id) { status } }";
    await until(async () => {
      const { jobStatus } = await ask(peer, "r", query, { id: job });
      assert(final.includes(jobStatus.status), jobStatus.status);
      return true;
    }, "the end of the job");
    const client = createClient({
      url: new URL("r/stream", peer.url).href,
      retryAttempts: 0,
    });
    const events = client.iterate({
      query:
        "subscription($id: String!) { jobChanges(jobId: $id) { jobId status } }",
      variables: { id: job },
    });
    const { value } = await events.next();
    assert.equal(value.errors, undefined, JSON.stringify(value.errors));
    assert.equal(value.data.jobChanges.jobId, job);
    assert(final.includes(value.data.jobChanges.status));
    await events.return();
    client.dispose();
  });
  console.log("PASS  a finished job tells its status to a new subscriber");

  // The browser client recognizes a deleted document by the text of the error.
  // The TypeScript server would still answer with the state at the deletion.
  globalThis.window = new EventTarget();
  const browser = await import("@powerhousedao/reactor-browser");
  const { createElement } = await import("react");
  const { renderToString } = await import("react-dom/server");
  const store = browser.ensurePHStore();
  browser.setGraphQLReactorClient(
    browser.createClient(new URL("r", rs.url).href),
  );
  const cache = new browser.GraphQLClientDocumentCache();
  browser.setDocumentCache(cache);
  const [, id] = intake;
  const Screen = () => {
    const { status, data } = browser.useDocumentSafe(id);
    return createElement("p", null, data ? data.header.id : status);
  };
  const screen = () =>
    renderToString(
      createElement(browser.PHStoreProvider, { store }, createElement(Screen)),
    );
  let changes = 0;
  cache.subscribe(id, () => changes++);
  await cache.get(id);
  assert.equal(screen(), `<p>${id}</p>`);
  const remove = "mutation($id: String!) { deleteDocument(idOrSlug: $id) }";
  await ask(rs, "r", remove, { id });
  await assert.rejects(cache.get(id, true), /Document not found/);
  assert.equal(screen(), "<p>error</p>");
  assert(changes > 0);
  console.log("PASS  a deleted document leaves the TypeScript browser client");

  const { GraphQLReactorClient } =
    await import("@powerhousedao/reactor-browser/graphql-client");
  // The module of this drive has no version, so the client writes `toVersion: 0`
  // in the draft and 1 in its state.
  const clients = servers.map(
    (peer) =>
      new GraphQLReactorClient({
        url: new URL("r", peer.url).href,
        documentModels: [reactorDriveDocumentModelModule],
      }),
  );
  const draft = await clients[1].newDocument("powerhouse/reactor-drive");
  assert.equal(draft.operations.document[1].action.input.toVersion, 0);
  await both(async (_, i) => {
    const made = await clients[i].write.create(structuredClone(draft));
    await made.readable;
  });
  const { id: made } = draft.header;
  const [, upgrade] = await stored([made, made], "document", 2);
  assert.equal(upgrade.type, "UPGRADE_DOCUMENT");
  assert.equal(upgrade.input.fromVersion, 0);
  assert.equal(upgrade.input.toVersion, 1);
  console.log("PASS  both servers store the same draft of the client");
} finally {
  for (const peer of active) await peer.close();
}
// The TypeScript server asks for the status of the job for ever, also after it
// was closed.
process.exit();
