// Compare both the generated SDL and the concrete host's exported schema with
// the code-first TypeScript generator. Descriptions are checked in graph.rs.
import { readFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import {
  Kind,
  parse,
  visit,
  buildASTSchema,
  validateSchema,
  lexicographicSortSchema,
  printSchema,
  buildClientSchema,
  getIntrospectionQuery,
} from "graphql";
import { buildDocumentModelSchema } from "@powerhousedao/reactor-api";
import { inspectDocumentModelDefinition } from "document-model";
import { loadRustModels } from "../crates/ph-model-wasm/js/model.mjs";
import { Sprint } from "./sprint.ts";

const model = (name) =>
  loadRustModels(
    readFileSync(
      new URL(
        "../target/wasm32-unknown-unknown/release/examples/" +
          name +
          "_model.wasm",
        import.meta.url,
      ),
    ),
  ).documentModels.at(-1);
const schemas = JSON.parse(
  execFileSync(
    fileURLToPath(
      new URL("../target/debug/examples/model_schema", import.meta.url),
    ),
    {
      encoding: "utf8",
      input: getIntrospectionQuery({
        inputValueDeprecation: true,
        descriptions: false,
      }),
      maxBuffer: 8 * 1024 * 1024,
    },
  ),
);

function normalize(definitions) {
  const ast = visit(
    { kind: Kind.DOCUMENT, definitions },
    {
      enter(node) {
        if (node.description) return { ...node, description: undefined };
      },
    },
  );
  const schema = buildASTSchema(ast);
  assert.deepEqual(validateSchema(schema), []);
  return printSchema(lexicographicSortSchema(schema));
}

function servedModel(data, declarations) {
  // The endpoint also advertises all *other* registered models and the
  // federation service. The live differential suite checks that surface.
  const schema = buildClientSchema(data);
  assert.deepEqual(validateSchema(schema), []);
  assert.ok(
    schema.getType("IDocument") && schema.getQueryType().getFields()._service,
  );
  const expected = new Set(declarations.map((d) => d.name?.value));
  const served = visit(parse(printSchema(schema)), {
    FieldDefinition: (n) => (n.name.value === "_service" ? null : undefined),
  });
  return normalize(
    served.definitions.filter((d) => expected.has(d.name?.value)),
  );
}

for (const m of [
  Sprint,
  model("board"),
  model("reactor_drive"),
  model("reactor_group"),
]) {
  assert.equal(inspectDocumentModelDefinition(m).kind, "structured");
  const { documentType, graphQLName } = m.definition.model;
  const specification = schemas[documentType].specification;
  assert.deepEqual(
    specification,
    m.documentModel.global.specifications.find(
      (s) => s.version === specification.version,
    ),
  );
  const { generated, subgraph } = buildDocumentModelSchema(m);
  // The standalone IDocument wrapper belongs to the TS gateway. The typed
  // endpoint uses MutationResult and the scoped state declarations.
  const declarations = [
    ...generated.filter((v) => v.name?.value !== graphQLName),
    ...subgraph.typeDefs.definitions,
  ];
  for (const stage of ["source", "service"]) {
    const expected = normalize(declarations);
    const data = schemas[documentType][stage];
    const actual =
      stage === "source"
        ? normalize(parse(data).definitions)
        : servedModel(data, declarations);
    assert.deepEqual(actual.split("\n"), expected.split("\n"));
  }
  console.log(
    "PASS  " +
      documentType +
      " generated and served " +
      declarations.length +
      " GraphQL declarations match the TypeScript code-first API",
  );
}
