// What the TypeScript workflow editor reads from a Rust server: the form of
// each core block and of the published HTTP piece, and the catalog of pieces.
// `--record` writes the descriptors of the core blocks and the outputs of the
// Reactor blocks, which TypeScript declares in code. Without it, the script
// checks that TypeScript still exports the same. PH_TS_SOURCE names a
// TypeScript checkout. It needs no build.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";
import { build } from "esbuild";
import { format } from "prettier";

const source = process.env.PH_TS_SOURCE;
assert(source, "Set PH_TS_SOURCE to the TypeScript checkout");
// The descriptors use neither of these. They come with the modules beside them.
const unused = {
  name: "unused",
  setup(build) {
    const filter =
      /^(croner|document-model|@powerhousedao\/reactor-browser\/.*)$/;
    build.onResolve({ filter }, ({ path }) => ({ path, namespace: "unused" }));
    build.onLoad({ filter: /.*/, namespace: "unused" }, () => ({
      contents: `export class Cron { nextRun() { return new Date(); } }
        export const childLogger = () => console;
        export const ambientRenownTokenProvider = undefined;`,
    }));
  },
};
/** Bundle these lines of code and give their exports. */
async function load(contents) {
  const result = await build({
    stdin: { contents, resolveDir: resolve(".") },
    bundle: true,
    write: false,
    format: "esm",
    platform: "node",
    logLevel: "error",
    nodePaths: [resolve("node_modules")],
    plugins: [unused],
  });
  const text = Buffer.from(result.outputFiles[0].contents).toString("base64");
  return import("data:text/javascript;base64," + text);
}
const from = (names, path) =>
  `export { ${names} } from ${JSON.stringify(resolve(source, "packages", path))};`;
const runtime = "reactor-workflow/src/";
const reference = await load(
  [
    from("builtinPiece, describeBuiltinPiece", runtime + "pieces/builtin.ts"),
    from("CORE_PIECE_NAME", runtime + "pieces/core/index.ts"),
    from("buildDescriptor", runtime + "pieces/activepieces/descriptor.ts"),
    from("clientAuth", runtime + "reactor/piece-catalog.ts"),
    from(
      "catalogEntry, actionsResult, triggersResult, detailResult, localSearchPiece",
      runtime + "reactor/local-catalog.ts",
    ),
    from("indexPieces, searchIndex", runtime + "reactor/block-search.ts"),
    `export * from ${JSON.stringify(resolve(source, "packages", runtime, "reactor/output-tree.ts"))};`,
    from(
      "createRuntimeClient",
      "workflow/editors/workflow-editor/runtime-client.ts",
    ),
  ].join("\n"),
);
const json = (value) => JSON.parse(JSON.stringify(value));
/** GraphQL has a null where an answer of TypeScript has no field. */
const withoutNulls = (value) =>
  JSON.parse(JSON.stringify(value, (_, inner) => inner ?? undefined));
const core = json(
  reference.describeBuiltinPiece(
    reference.builtinPiece(reference.CORE_PIECE_NAME),
  ),
);
// The outputs of the Reactor piece, without the fields of a model.
const written = reference.documentReferenceTree();
const life = reference.lifecycleTriggerTree();
const outputs = json({
  action: {
    "document-create": written,
    "document-dispatch": written,
    "document-get": reference.documentTree([]),
    "document-find": reference.documentFindTree(),
    "document-schema": reference.documentSchemaTree(),
    "document-types": reference.documentTypesTree(),
  },
  trigger: {
    "document-event": reference.documentEventTree([]),
    "document-created": life,
    "document-deleted": life,
  },
});
const record = process.argv.includes("--record");
for (const [name, value] of Object.entries({
  "core-blocks": core,
  "reactor-outputs": outputs,
})) {
  const file = new URL(
    `../crates/ph-workflow/schema/${name}.json`,
    import.meta.url,
  );
  if (record)
    writeFileSync(
      file,
      await format(JSON.stringify(value), { parser: "json" }),
    );
  else
    assert.deepEqual(
      JSON.parse(readFileSync(file, "utf8")),
      value,
      `TypeScript changed its ${name}. Run this script with --record`,
    );
}
if (record) process.exit(0);
console.log(
  `PASS the recorded core piece has the ${core.actions.length} actions and ${core.triggers.length} triggers of TypeScript`,
);

// The Rust server describes a piece with its own code.
const worker = (name) =>
  readFileSync(resolve("crates/ph-extensions", name), "utf8");
const rust = await load(
  worker("piece-props.mjs") +
    worker("piece-descriptor.mjs") +
    "\nexport { describePiece };",
);
const require = createRequire(import.meta.url);
const exports = [];
/** A published package and its piece, whose name goes to `exports`. */
const published = (name) => {
  const { version } = require(`@activepieces/piece-${name}/package.json`);
  const exported = require(`@activepieces/piece-${name}`);
  const [own, piece] = Object.entries(exported).find(
    ([, v]) => v?.actions && v?.triggers,
  );
  exports.push(own);
  return { packageName: `@activepieces/piece-${name}`, version, piece };
};
const names = ["http", "rss", "store", "subflows", "webhook"];
const pieces = names.map(published);
const { reactor } = await load(
  from("reactor", "workflow/pieces/reactor/index.ts"),
);
pieces.push({
  packageName: "@powerhousedao/piece-reactor",
  version: core.source.version,
  piece: reactor,
});

// Each declaration once as it should be, and once as a package can break it.
const run = async () => [];
const block = (props, extra) => ({ props, run, ...extra });
const oauth2 = {
  type: "OAUTH2",
  displayName: "Sign in",
  required: true,
  authUrl: "https://{site}.example/authorize",
  tokenUrl: "https://example.com/token",
  scope: ["read", 5],
  prompt: "consent",
  pkce: true,
  pkceMethod: "S256",
  authorizationMethod: "HEADER",
  extra: { access_type: "offline", count: 1 },
  props: { site: { type: "SHORT_TEXT", displayName: "Site" } },
};
const property = {
  type: "STATIC_DROPDOWN",
  displayName: "Choice",
  description: "One of these",
  placeholder: "None",
  required: true,
  advanced: true,
  defaultValue: "a",
  width: "half",
  icon: "star",
  variant: "cards",
  display: "list",
  formatProperty: "format",
  min: 1,
  max: 9,
  step: 2,
  reveals: ["more", 1],
  refreshOnSearch: true,
  showWhen: { prop: "mode", oneOf: ["x"] },
  emptyChoice: "Leave it empty",
  options: {
    disabled: true,
    placeholder: "Pick one",
    options: [
      { label: "A", value: "a", description: "First", icon: "a.svg", extra: 1 },
      { label: "B", value: { b: 1 }, description: "" },
    ],
  },
};
const broken = Object.fromEntries(Object.keys(property).map((k) => [k, 7]));
const group = { key: "g", display: "tabs", props: ["choice", 1] };
const retry = {
  maxAttempts: 4,
  backoff: "FIXED",
  initialDelaySeconds: 0,
  maxDelaySeconds: 9,
  retryOn: ["RateLimitError", 1],
};
const renewal = { strategy: "CRON", cronExpression: "0 0 * * *" };
const odd = (auth) => ({
  displayName: "Odd",
  description: "Every declaration",
  logoUrl: "https://example.com/odd.png",
  categories: ["CORE"],
  deprecated: true,
  minimumSupportedRelease: "0.1.0",
  auth,
  actions: () => ({
    plain: block(undefined, { errorHandlingOptions: {} }),
    full: block(
      {
        choice: property,
        list: { type: "ARRAY", properties: { choice: property, none: null } },
        remote: { type: "DROPDOWN", refreshers: ["choice", 1], options: run },
        fields: { type: "DYNAMIC", props: run },
        broken,
        nothing: null,
        untyped: {},
      },
      {
        displayName: "Full",
        description: "Has all",
        requireAuth: true,
        requireReactor: "read",
        defaultTimeoutSeconds: 1.5,
        defaultRetry: retry,
        outputSchema: { fields: [{ key: "id" }] },
        audience: "ai",
        classification: "READ",
        ports: ["else"],
        propertyGroups: [
          { ...group, label: "G", description: "D", icon: "i" },
          group,
          { key: 1 },
        ],
        errorHandlingOptions: { retryOnFailure: { defaultValue: true } },
      },
    ),
    guess: block(
      {},
      {
        defaultTimeoutSeconds: -1,
        defaultRetry: { maxAttempts: 0 },
        propertyGroups: [{ key: 1 }],
        errorHandlingOptions: { retryOnFailure: { defaultValue: true } },
      },
    ),
    partial: block(
      {},
      { defaultRetry: { maxAttempts: 1, backoff: "NEVER", retryOn: "x" } },
    ),
  }),
  triggers: () => ({
    poll: block(
      { choice: property },
      {
        type: "POLLING",
        testStrategy: "TEST_FUNCTION",
        display: "schedule",
        sampleData: { id: 1 },
        handshakeConfiguration: { strategy: "NONE" },
        renewConfiguration: { strategy: "NONE" },
        onStart: async () => Promise.resolve(),
      },
    ),
    hook: block(
      {},
      {
        type: "WEBHOOK",
        sampleData: null,
        handshakeConfiguration: {
          strategy: "QUERY_PRESENT",
          paramName: "challenge",
        },
        renewConfiguration: renewal,
        onStart: async (context) => context,
      },
    ),
    ...Object.fromEntries(
      ["MANUAL", "APP_WEBHOOK", "OTHER", "", undefined].map((type, i) => [
        "refused" + i,
        block({}, { type }),
      ]),
    ),
    renews: block(
      {},
      { type: "WEBHOOK", renewConfiguration: { strategy: "DAILY" } },
    ),
    renewed: block({}, { type: "WEBHOOK", renewConfiguration: "daily" }),
    renewedAt: block(
      {},
      {
        type: "WEBHOOK",
        renewConfiguration: { strategy: "CRON", cronExpression: 5 },
      },
    ),
  }),
});
const auths = [
  undefined,
  null,
  oauth2,
  { ...oauth2, authUrl: 1 },
  { ...oauth2, grantType: "client_credentials" },
  { type: "CUSTOM_AUTH", props: { key: property }, refresh: run },
  { type: "OIDC" },
  { displayName: "Untyped" },
  [oauth2, { type: "OIDC" }],
  [{ type: "OIDC" }, { type: "CUSTOM_AUTH", refresh: run }],
  [],
];
for (const auth of auths)
  pieces.push({ packageName: "odd", version: "1.0.0", piece: odd(auth) });
for (const { piece, ...origin } of pieces) {
  const { packageName: name, version } = origin;
  assert.deepEqual(
    json(rust.describePiece(piece, { name, version }).descriptor),
    json(reference.buildDescriptor(piece, origin)),
    name,
  );
}
console.log(
  `PASS ${pieces.length} pieces have the descriptors of TypeScript, with declarations that a package broke`,
);

const http = pieces[0];
const root = mkdtempSync(join(resolve("target"), "block-forms-"));
const text = async (...args) => {
  const child = promisify(execFile)(resolve("target/debug/ph-rs"), args, {
    cwd: root,
    timeout: 60000,
  });
  child.child.stdin.end(randomBytes(24).toString("hex") + "\n");
  return (await child).stdout;
};
const ph = async (...args) => JSON.parse(await text(...args));
let server;
try {
  const own = ["--data-dir", "data"];
  const create = ["identity", "create", "--password-stdin"];
  const { account } = await ph(...own, ...create);
  await ph(...own, "identity", "grant");
  const installed = pieces.slice(0, names.length);
  for (const [i, { packageName }] of installed.entries())
    await ph(
      ...["package", "import", resolve("node_modules", packageName)],
      ...[names[i], "--no-models", "--piece", exports[i]],
    );
  const token = await text(...own, "access-token", "--expiry", "600s");
  const settings = join(root, "server.json");
  const trigger = {
    id: "start",
    pieceName: core.source.packageName,
    pieceVersion: "1",
    triggerName: "manual",
  };
  writeFileSync(
    settings,
    JSON.stringify({
      node: {
        dataDir: "data",
        packages: names.map((name) => name + "/powerhouse.json"),
      },
      server: { port: 0 },
      authorization: { policy: "ADMIN_ONLY", admins: [account.address] },
      workflows: [{ id: "w", definition: { trigger, steps: [], edges: [] } }],
    }),
  );
  server = spawn(
    resolve("target/debug/ph-switchboard"),
    ["--config", settings],
    { cwd: root, stdio: ["ignore", "pipe", "inherit"] },
  );
  const [line] = await once(createInterface({ input: server.stdout }), "line", {
    signal: AbortSignal.timeout(60000),
  });
  const { url } = JSON.parse(line);
  const { createRuntimeClient } = reference;
  const client = createRuntimeClient(url + "/graphql/workflow-runtime", {
    token: async () => token.trimEnd(),
  });
  const ask = async (field, variables = {}, types = "") => {
    const call = `query${types && `(${types})`}{workflowRuntime{answer:${field}}}`;
    return (await client.gql(call, variables)).workflowRuntime.answer;
  };

  // The editor reads the answers of a TypeScript server for the same blocks.
  const known = [core, json(reference.buildDescriptor(http.piece, http))];
  let forms = 0;
  for (const descriptor of known) {
    const { packageName: pieceName, version: pieceVersion } = descriptor.source;
    const { displayName, logoUrl } = descriptor;
    const auth = reference.clientAuth(descriptor.auth);
    for (const kind of ["action", "trigger"])
      for (const entry of descriptor[kind + "s"]) {
        const ref = { pieceName, pieceVersion, kind, name: entry.name };
        const expected = { displayName, logoUrl, auth, [kind]: entry };
        const blockDescriptor = await ask(
          "blockDescriptor(block:$block)",
          { block: ref },
          "$block:BlockInput!",
        );
        assert.deepEqual(blockDescriptor, json(expected), entry.name);
        const typescript = createRuntimeClient("http://typescript.invalid", {
          token: async () => null,
          fetch: async () =>
            Response.json({
              data: { workflowRuntime: { blockDescriptor: expected } },
            }),
        });
        const form = await client.getBlockForm(ref);
        assert(form?.title, entry.name);
        assert.deepEqual(form, await typescript.getBlockForm(ref));
        forms++;
      }
    const missing = { pieceName, pieceVersion, kind: "action", name: "none" };
    assert.equal(await client.getBlockForm(missing), null);

    const listing = [descriptor, pieceName, pieceVersion];
    const catalog = await client.fetchPieceCatalog();
    assert.deepEqual(
      catalog.find(({ name }) => name === pieceName),
      json(reference.catalogEntry(...listing)),
    );
    for (const [field, result] of Object.entries({
      pieceActions: reference.actionsResult,
      pieceTriggers: reference.triggersResult,
      pieceDetail: reference.detailResult,
    }))
      assert.deepEqual(
        await ask(
          `${field}(packageName:$name)`,
          { name: pieceName },
          "$name:String!",
        ),
        json(result(...listing)),
        field,
      );
  }

  // The search over the installed pieces, and what a block gives to later ones.
  const descriptors = installed.map((v) =>
    json(reference.buildDescriptor(v.piece, v)),
  );
  const index = reference.indexPieces(
    descriptors.map((v) =>
      reference.localSearchPiece(v, v.source.packageName, v.source.version),
    ),
  );
  const queries = [
    ...["http", "HTTP request", "request", "send htpp", "reqest", "feed new"],
    ...["store", "Storage", "put", "web hook", "webhok", "catch", "flow"],
    ...["call sub-flow", "get", "é", "", "  ", "approval", "e", "response"],
    ...["respnose", "core", "communication", "developer tools", "nothing at"],
  ];
  let found = 0;
  for (const kind of ["action", "trigger"])
    for (const query of queries) {
      const { pieces: hits, ...rest } = await client.searchPieces(query, {
        kind,
      });
      const expected = json(reference.searchIndex(index, query, { kind }));
      assert.deepEqual(withoutNulls(hits), withoutNulls(expected), query);
      assert.equal(rest.status, "ready");
      found += hits.length;
    }
  assert(found > 20, `only ${found} pieces found`);
  const tree = (pieceName, pieceVersion, kind, name) =>
    ask(
      "blockOutputTree(block:$block)",
      { block: { pieceName, pieceVersion, kind, name } },
      "$block:BlockInput!",
    );
  let trees = 0;
  for (const { source: origin, ...descriptor } of descriptors)
    for (const kind of ["action", "trigger"])
      for (const block of descriptor[kind + "s"]) {
        const { outputSchema, sampleData } = block;
        const known =
          origin.packageName === "@powerhousedao/piece-reactor" &&
          outputs[kind][block.name];
        if (known) {
          assert.deepEqual(
            await tree(origin.packageName, origin.version, kind, block.name),
            { source: "static", nodes: known },
            block.name,
          );
          trees++;
          continue;
        }
        const fields = outputSchema?.fields?.length > 0;
        const nodes = fields
          ? reference.fromOutputSchema(outputSchema)
          : reference.fromSample(sampleData);
        const source = fields ? "schema" : nodes.length ? "sample" : "none";
        assert.deepEqual(
          await tree(origin.packageName, origin.version, kind, block.name),
          json({ source, nodes }),
          block.name,
        );
        trees++;
      }
  for (const [name, nodes] of Object.entries({
    schedule: reference.scheduleTriggerTree(),
    webhook: reference.webhookTriggerTree(),
  }))
    assert.deepEqual(
      await tree(core.source.packageName, "1", "trigger", name),
      json({ source: "static", nodes }),
    );
  console.log(
    `PASS ${queries.length} searches and the outputs of ${trees} blocks are those of TypeScript`,
  );
  const closed = once(server, "close");
  assert(await requestStop(server.pid));
  assert.equal((await closed)[0], 0);
  server = undefined;
  console.log(
    `PASS the TypeScript editor got ${forms} forms and the same catalog from the Rust server`,
  );
} finally {
  if (server) {
    const closed = once(server, "close");
    server.kill();
    await closed;
  }
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
