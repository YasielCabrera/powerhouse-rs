// The workflow client of the published TypeScript editor against a Rust server.
// It calls each operation of the client, and each answer must have the type that
// the package declares. The forms must be those that TypeScript makes for the
// same blocks.
//
// A new release can add an operation or a field. An operation without a call
// here, and a field that no answer had, fail this script by name. Add a call for
// it, or add the field to `withoutValue`.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";
import { declaredTypes } from "./declared-types.mjs";

const REACTOR = "@powerhousedao/piece-reactor";
const CORE = "@powerhousedao/piece-core";
const dist = resolve("node_modules/@powerhousedao/workflow/dist");
const piece = join(dist, "node/pieces/reactor");
const read = (path) => JSON.parse(readFileSync(path, "utf8"));
// The package names this entry for browsers alone. It also runs in Node.
const entry = join(dist, "browser/editors/runtime/index.js");
const { createRuntimeClient } = await import(pathToFileURL(entry));
const types = declaredTypes(
  join(dist, "types/editors/workflow-editor/runtime-client.d.ts"),
);
const operations = types.methods("RuntimeClient");
operations.delete("gql");

/** The declared fields that no answer of this script has. */
const withoutValue = [
  // Every piece here runs, and none is out of date or replaces another one.
  "BlockSearchHit.unsupported",
  "PieceActionEntry.unsupported",
  "PieceSearchMatch.deprecated",
  "PieceSearchMatch.unsupported",
  "PieceSummary.deprecated",
  "PieceSummary.publishedVersion",
  "PieceSummary.unsupported",
  "PieceTriggerEntry.unsupported",
  // The Reactor piece needs no connection.
  "PieceSummary.auth",
  // The search for pieces works.
  "PieceSearchResult.error",
  // Nobody signs in to the provider.
  "ConnectionCheckResult.accountLabel",
  "ConnectionSummary.accountLabel",
  "OAuthAttempt.error",
  // No block here describes its output.
  "OutputTreeNode.description",
  // Only a loop with more steps than one answer shows has it.
  "RunRecord.iterationsTotal",
  // The Rust server does not say which test a sample is from.
  "OutputTree.runId",
  "OutputTree.testedAt",
];

const step = (id, actionName, config, pieceName = CORE, more = {}) => ({
  id,
  key: id,
  actionName,
  config,
  ...more,
  pieceName,
  pieceVersion:
    pieceName === CORE ? "1" : read(join(piece, "package.json")).version,
});
const flow = (id, triggerName, config, steps) => ({
  id,
  driveId: "work",
  version: 3,
  definition: {
    name: id,
    trigger: {
      id: "start",
      pieceName: CORE,
      pieceVersion: "1",
      triggerName,
      config,
    },
    steps,
    edges: steps.map((next, i) => ({
      id: `to-${next.id}`,
      from: i ? steps[i - 1].id : "start",
      to: next.id,
      port: steps[i - 1]?.actionName === "loop" ? "each" : "next",
    })),
  },
});
const provider = "http://127.0.0.1:9";
const settings = (address) => ({
  node: { dataDir: "data", packages: ["reactor/powerhouse.json"] },
  server: { port: 0 },
  authorization: { policy: "ADMIN_ONLY", admins: [address] },
  workflowAccess: { inbox: {}, read: {} },
  workflowOauth: {
    apps: [{ id: "provider", clients: { desktop: "app.json" } }],
    connections: [
      {
        id: "mail",
        name: "Team inbox",
        appId: "provider",
        workflowId: "inbox",
        connectorId: REACTOR,
        scopes: ["read"],
        authUrl: provider + "/authorize",
        tokenUrl: provider + "/token",
      },
    ],
  },
  workflows: [
    flow("review", "manual", {}, [
      step("check", "assert", { value: "{{trigger.payload}}" }),
      step("ask", "approval", {
        title: "Release",
        body: "It is tested",
        reasonRequiredOn: "reject",
        approvers: [address],
        expiresAfter: 1,
        expiresUnit: "days",
      }),
    ]),
    flow("each", "manual", {}, [
      step("loop", "loop", { items: "{{trigger.payload.items}}" }),
      step("row", "assert", { value: "{{steps.loop.output.item}}" }),
    ]),
    flow("fails", "manual", {}, [step("check", "assert", { value: "" })]),
    flow("later", "manual", {}, [
      step("wait", "delay", { mode: "for", amount: 1, unit: "days" }),
    ]),
    flow("hook", "webhook", { scheme: "none" }, [
      step("check", "assert", { value: "x" }),
    ]),
    flow("read", "manual", {}, [step("types", "document-types", {}, REACTOR)]),
    // Nothing runs it. It has the step that a connection must belong to.
    flow("inbox", "manual", {}, [
      step("types", "document-types", {}, REACTOR, { connectionId: "mail" }),
    ]),
  ],
});

const root = mkdtempSync(join(resolve("target"), "workflow-client-"));
const text = async (...args) => {
  const options = { cwd: root, timeout: 60000 };
  const child = promisify(execFile)(
    resolve("target/debug/ph-rs"),
    args,
    options,
  );
  child.child.stdin.end(randomBytes(24).toString("hex") + "\n");
  return (await child).stdout;
};
const ph = async (...args) => JSON.parse(await text(...args));
let server, closed;
try {
  const own = ["--data-dir", "data"];
  const create = ["identity", "create", "--password-stdin"];
  const { account } = await ph(...own, ...create);
  await ph(...own, "identity", "grant");
  await ph(
    ...["package", "import", piece, "reactor"],
    ...["--no-models", "--piece", "reactor"],
  );
  const token = await text(...own, "access-token", "--expiry", "3600s");
  writeFileSync(
    join(root, "app.json"),
    JSON.stringify({ installed: { client_id: "id", client_secret: "secret" } }),
  );
  const config = join(root, "server.json");
  writeFileSync(config, JSON.stringify(settings(account.address)));
  const program = resolve("target/debug/ph-switchboard");
  const stdio = ["ignore", "pipe", "inherit"];
  server = spawn(program, ["--config", config], { cwd: root, stdio });
  const lines = createInterface({ input: server.stdout });
  const signal = AbortSignal.timeout(60000);
  closed = once(server, "close");
  const started = once(lines, "line", { signal });
  const line = await Promise.race([started, closed.then(() => undefined)]);
  assert(line, "The server did not start");
  const { url } = JSON.parse(line[0]);
  const client = createRuntimeClient(url + "/graphql/workflow-runtime", {
    token: async () => token.trimEnd(),
  });

  const called = new Set();
  /** Call an operation, and check its answer against the declared type. */
  const call = async (name, ...args) => {
    const answer = await client[name](...args);
    assert(operations.has(name), name);
    types.check(operations.get(name), answer, name);
    called.add(name);
    return answer;
  };
  /** The same for an answer that may be missing by its type, but not here. */
  const need = async (name, ...args) => {
    const answer = await call(name, ...args);
    assert(answer !== null, `${name} has no answer`);
    return answer;
  };

  // Pieces and their blocks.
  const descriptor = read(join(piece, "descriptor.json"));
  const { version } = read(join(piece, "package.json"));
  const catalog = await need("fetchPieceCatalog");
  const summary = catalog.find((v) => v.name === REACTOR);
  const actions = await need("fetchPieceActions", REACTOR);
  const triggers = await need("fetchPieceTriggers", REACTOR);
  const names = (list) => list.map((v) => v.name).sort();
  assert.equal(summary.version, version);
  assert.deepEqual(names(actions), Object.keys(descriptor.actions).sort());
  assert.deepEqual(names(triggers), Object.keys(descriptor.triggers).sort());
  assert.equal(summary.actionCount, actions.length);
  assert.equal(summary.triggerCount, triggers.length);
  for (const [kind, word] of Object.entries({
    action: "document",
    trigger: "webhook",
  })) {
    const found = await need("searchPieces", word, { kind });
    assert.equal(found.status, "ready");
    assert(
      found.pieces.some((v) => v.blocks.length),
      word,
    );
  }

  // The client makes the form of a core block from the description that this
  // repository recorded from TypeScript.
  const core = read(resolve("crates/ph-workflow/schema/core-blocks.json"));
  let forms = 0;
  for (const kind of ["action", "trigger"])
    for (const block of core[kind + "s"]) {
      const blockDescriptor = { displayName: core.displayName, [kind]: block };
      const data = { workflowRuntime: { blockDescriptor } };
      const typescript = createRuntimeClient("http://typescript.invalid", {
        token: async () => null,
        fetch: async () => Response.json({ data }),
      });
      const ref = {
        pieceName: CORE,
        pieceVersion: "1",
        kind,
        name: block.name,
      };
      const form = await need("getBlockForm", ref);
      assert.deepEqual(form, await typescript.getBlockForm(ref), block.name);
      forms++;
    }
  // The release publishes what TypeScript knows about each block of its piece.
  for (const kind of ["action", "trigger"])
    for (const block of Object.values(descriptor[kind + "s"])) {
      const ref = { ...{ pieceName: REACTOR, pieceVersion: version }, kind };
      const form = await need("getBlockForm", { ...ref, name: block.name });
      const title = `${descriptor.displayName} · ${block.displayName}`;
      assert.equal(form.title, title);
      for (const key of [
        "description",
        "requireAuth",
        "requireReactor",
        "propertyGroups",
      ])
        assert.deepEqual(form[key], block[key], `${block.name}: ${key}`);
      // The server adds how the editor gets the choices of a field.
      const fields = form.props.map(
        ({ name, hasDynamicResolver, dynamicResolverId, ...field }) => {
          const dynamic = [
            "DROPDOWN",
            "MULTI_SELECT_DROPDOWN",
            "DYNAMIC",
          ].includes(field.type);
          assert.equal(hasDynamicResolver, dynamic, `${block.name}: ${name}`);
          assert.equal(dynamicResolverId !== undefined, dynamic);
          return [name, field];
        },
      );
      const expected = Object.entries(block.props).map(
        ([name, { options, ...field }]) => [
          name,
          options ? { ...field, staticOptions: options.options } : field,
        ],
      );
      assert.deepEqual(fields, expected, block.name);
      forms++;
    }
  console.log(`PASS the client got the ${forms} block forms of TypeScript`);

  const get = {
    pieceName: REACTOR,
    pieceVersion: version,
    name: "document-get",
    kind: "action",
  };
  const choices = await need(
    "loadBlockOptions",
    get,
    "documentType",
    {},
    undefined,
    undefined,
    undefined,
    "read",
  );
  assert(
    choices.options.some((v) => v.value === "powerhouse/reactor-drive"),
    JSON.stringify(choices),
  );

  // What the editor shows of a workflow, and its tests.
  const check = {
    pieceName: CORE,
    pieceVersion: "1",
    name: "assert",
    kind: "action",
  };
  const tree = await need("fetchBlockOutputTree", check, { value: "x" });
  assert(tree.nodes.length);
  const resolved = await need("blockResolutions", "read");
  assert.equal(resolved.find((v) => v.stepId === "types").match, "installed");
  const access = await need("fetchReactorAccess");
  assert.equal(access.authEnforcement, true);
  assert.equal(await call("fetchReactorAccessDenial", "read"), null);
  assert.deepEqual(await need("testTrigger", "review"), {});
  const sample = { name: "candidate" };
  assert.deepEqual(
    await need("testCoreTrigger", "review", { payload: sample }),
    sample,
  );
  assert.equal(await call("cancelTriggerTest", "hook"), false);
  const tested = await need("testStep", "review", "check");
  assert.equal(tested.status, "SUCCEEDED");
  assert.deepEqual(tested.output.value, sample);
  const broken = await need("testStep", "fails", "check");
  assert.equal(broken.status, "FAILED");
  const stepTree = await need("fetchStepOutputTree", "review", "check");
  assert.equal(stepTree.source, "test");
  const endpoint = await need("fetchWebhookEndpoint", "hook", "work");
  assert.equal(endpoint.armed, true);
  assert.equal(await call("fetchWebhookEndpoint", "review"), null);

  // Runs: one waits for a person, one goes through a list, one fails.
  const fire = (id, payload) => need("fireWorkflow", id, payload);
  const waiting = await fire("review", sample);
  const [asked] = await need("fetchWaitingRuns", {
    workflowId: "review",
    driveId: "work",
    first: 5,
  });
  assert.equal(asked.id, waiting.runId);
  const [question] = asked.waitpoints;
  assert.equal(question.kind, "approval");
  assert.equal(question.approval.title, "Release");
  const reason = "Not yet";
  const answered = await need("resolveWaitpoint", question.id, false, reason);
  assert.equal(answered.id, question.id);
  const second = await fire("review", sample);
  const cancelled = await need("cancelRun", second.runId);
  assert.equal(cancelled.status, "CANCELLED");
  await fire("later", {});
  const [delayed] = await need("fetchWaitingRuns", { workflowId: "later" });
  assert.equal(delayed.waitpoints[0].kind, "delay");
  const each = await fire("each", { items: ["a", "b"] });
  const repeated = await need("fetchRun", each.runId);
  assert.deepEqual(
    repeated.iterations.map((v) => v.output.value),
    ["a", "b"],
  );
  const failed = await fire("fails", {});
  assert.equal(failed.status, "FAILED");
  const again = await need("rerunRun", failed.runId);
  assert.equal((await need("fetchRun", again.runId)).rerunOf, failed.runId);
  assert.equal(await call("fetchRun", "none"), null);
  const all = await need("fetchRuns", {
    driveId: "work",
    excludeTriggerKinds: ["test"],
  });
  const first = await need("fetchRunsPage", {
    limit: 3,
    excludeTriggerKinds: ["test"],
  });
  assert(first.hasNextPage);
  const rest = await need(
    "fetchRunsPage",
    { limit: 30, excludeTriggerKinds: ["test"] },
    first.cursor,
  );
  assert.deepEqual(
    [...first.items, ...rest.items].map((v) => v.id),
    all.map((v) => v.id),
  );

  // Connections and secrets.
  const [mail] = await need("fetchConnections");
  assert.equal(mail.id, "mail");
  assert.equal((await need("checkConnection", "mail")).ok, false);
  const redirectUri = await need("fetchOAuthRedirectUri");
  const signIn = await need("startOAuth", "mail", { redirectUri });
  assert(signIn.authorizationUrl.startsWith(provider + "/authorize?"));
  const attempt = await need("fetchOAuthAttempt", signIn.state);
  assert.equal(attempt.status, "PENDING");
  assert.equal(await call("fetchOAuthAttempt", "none"), null);
  const secret = await need("createSecret", "review", "one", "Token");
  assert.equal((await need("rotateSecret", secret.ref, "two")).version, 2);
  assert.equal((await need("fetchSecretStat", secret.ref)).label, "Token");

  // The client tells the reasons of a refusal apart.
  const refused = async (path, code) => {
    const options = { token: async () => null };
    const other = createRuntimeClient(url + path, options);
    await assert.rejects(other.fetchRuns(), {
      name: "RuntimeRequestError",
      code,
    });
  };
  await refused("/graphql/workflow-runtime", "UNAUTHENTICATED");
  await refused("/graphql/none", "NO_WORKFLOW_RUNTIME");

  const forgotten = [...operations.keys()].filter((v) => !called.has(v));
  assert.deepEqual(forgotten, [], "The client has operations without a call");
  assert.deepEqual(types.unseen(), withoutValue.sort());
  console.log(
    `PASS the client called its ${called.size} operations, and each answer has the declared type`,
  );
  assert(await requestStop(server.pid));
  assert.equal((await closed)[0], 0);
} finally {
  server?.kill();
  await closed;
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
