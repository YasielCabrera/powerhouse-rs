// The workflow and connection documents of TypeScript, row by row. TypeScript
// ships both models in its older stored format, so Rust has its own reducers.
// `--record` writes what the TypeScript reducers store for the actions in
// workflow-documents.json. Without it, the script checks that record.
// crates/ph-reactor/tests/workflow_models.rs compares Rust with the record.
// PH_TS_SOURCE names a TypeScript checkout. It needs no build.
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { hashDocumentStateForScope } from "@powerhousedao/shared/document-model";
import { build } from "esbuild";
import { format } from "prettier";

const source = process.env.PH_TS_SOURCE;
assert(source, "Set PH_TS_SOURCE to the TypeScript checkout");
const models = resolve(source, "packages/workflow/document-models");
const sources = {
  name: "sources",
  setup(build) {
    const to = (filter, target) =>
      build.onResolve({ filter }, ({ path, resolveDir }) =>
        build.resolve(target(path), { resolveDir, kind: "import-statement" }),
      );
    to(/^document-models\//, (path) =>
      resolve(models, path.slice("document-models/".length), "index.ts"),
    );
    to(/^@powerhousedao\/pieces-framework\/block-type$/, () =>
      resolve(source, "packages/pieces-framework/src/block-type.ts"),
    );
    to(/^document-model$/, () => "@powerhousedao/shared/document-model");
  },
};
async function load(model) {
  const from = (names, file) =>
    `export { ${names} } from ${JSON.stringify(resolve(models, model, "v1/gen", file))};`;
  const result = await build({
    stdin: {
      contents: [
        from("reducer", "reducer.ts"),
        from("utils", "utils.ts"),
        from("documentModel", "document-model.ts"),
      ].join("\n"),
      resolveDir: resolve("."),
    },
    bundle: true,
    write: false,
    format: "esm",
    platform: "node",
    logLevel: "error",
    nodePaths: [resolve("node_modules")],
    plugins: [sources],
  });
  const text = Buffer.from(result.outputFiles[0].contents).toString("base64");
  return import("data:text/javascript;base64," + text);
}
const plain = (value) => JSON.parse(JSON.stringify(value));

/** What clients see of the declaration. */
function declaration({ id, name, extension, description, specifications }) {
  const [{ version, modules }] = specifications;
  const operations = modules.flatMap((module) =>
    module.operations.map((operation) => ({
      module: module.name,
      type: operation.name,
      scope: operation.scope,
      errors: operation.errors.map((error) => [error.name, error.code]),
    })),
  );
  return { id, name, extension, description, version, operations };
}
async function observe({ model, documents }) {
  const { reducer, utils, documentModel } = await load(model);
  const observed = [];
  for (const { rows } of documents) {
    let document = utils.createDocument();
    const results = rows.map((row, index) => {
      const scope = row.scope ?? "global";
      const at = Date.UTC(2026, 0, 1) + index * 1000;
      document = reducer(document, {
        id: `row-${index}`,
        timestampUtcMs: new Date(at).toISOString(),
        scope,
        type: row.type,
        input: row.input,
      });
      const error = document.operations[scope].at(-1).error ?? null;
      return { error, hash: hashDocumentStateForScope(document, scope) };
    });
    observed.push({ rows: results, state: plain(document.state.global) });
  }
  const { state } = utils.createDocument();
  return {
    declaration: plain(declaration(documentModel)),
    initial: plain({ global: state.global, local: state.local }),
    observed,
  };
}

const path = new URL("./workflow-documents.json", import.meta.url);
const cases = JSON.parse(readFileSync(path, "utf8"));
const recorded = [];
for (const { model, documents } of cases) {
  const { observed, ...rest } = await observe({ model, documents });
  recorded.push({
    model,
    ...rest,
    documents: documents.map(({ name, rows }, index) => ({
      name,
      rows: rows.map(({ expect: _, ...row }, at) => ({
        ...row,
        expect: observed[index].rows[at],
      })),
      state: observed[index].state,
    })),
  });
}
if (process.argv.includes("--record")) {
  writeFileSync(
    path,
    await format(JSON.stringify(recorded), { parser: "json" }),
  );
} else {
  assert.deepEqual(
    cases,
    recorded,
    "TypeScript changed its workflow documents. Run this script with --record",
  );
}
const rows = recorded.flatMap(({ documents }) =>
  documents.flatMap((d) => d.rows),
);
console.log(
  `PASS: the workflow and connection documents of TypeScript, ${rows.length} rows`,
);
