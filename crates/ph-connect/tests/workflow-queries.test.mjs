// The workflow screens come from an npm package. The server must know every
// field that they ask for, also the ones that no other test opens.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import test from "node:test";
import { buildSchema, parse, validate } from "graphql";

const read = (path) => readFileSync(path, "utf8");
test("the server answers each operation of the published screens", () => {
  const schema = buildSchema(
    read("crates/ph-workflow/schema/workflow-runtime.graphql"),
  );
  const directory = "node_modules/@powerhousedao/workflow/dist/browser";
  let operations = 0;
  for (const file of readdirSync(directory)) {
    if (!file.endsWith(".js")) continue;
    const source = read(join(directory, file));
    const parts = new Map(
      [...source.matchAll(/const ([A-Z_]+) = (?:`([^`]*)`|"([^"]*)")/g)].map(
        ([, name, template, text]) => [name, template ?? text],
      ),
    );
    for (const [, template] of source.matchAll(
      /`((?:query|mutation)[\s(][^`]*)`/g,
    )) {
      let query = template;
      while (query.includes("${"))
        query = query.replace(/\$\{([^}]*)\}/g, (_, name) => {
          assert(parts.has(name), `unknown part ${name} in ${file}`);
          return parts.get(name);
        });
      const errors = validate(schema, parse(query));
      assert.deepEqual(
        errors.map((error) => error.message),
        [],
        query,
      );
      operations++;
    }
  }
  assert(operations > 20, `found only ${operations} operations`);
});
