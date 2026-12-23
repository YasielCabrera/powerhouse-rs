// A published package from the public npm registry. No account is needed.
import assert from "node:assert/strict";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { graphql, live } from "./live.mjs";

const registry = "https://registry.npmjs.org";
// An official package with document models, editors and a subgraph.
const name = "@powerhousedao/renown-package";
const version = "1.14.0";

await live("npm registry", async ({ folder, ph, json, start, step }) => {
  const query = (...args) =>
    json(["registry", "--registry", registry, ...args]);
  await step("A package comes down with its integrity", async () => {
    const file = "package.lock.json";
    await query("lock", `${name}@${version}`, "-o", file);
    const lock = readFileSync(join(folder, file), "utf8");
    assert.match(lock, /"sha512-/);
    await query("fetch", file, "source");
    assert(existsSync(join(folder, "source/package.json")));
  });
  await step("`ph-rs install` installs the package", async () => {
    writeFileSync(join(folder, "powerhouse.config.json"), "{}");
    await ph(["install", `${name}@${version}`, "--registry", registry, "-y"]);
    const { url } = await start({
      node: { dataDir: "server" },
      server: { port: 0 },
    });
    const { documentModels } = await graphql(
      url + "/graphql/r",
      "{documentModels{items{id}}}",
    );
    const models = documentModels.items.map((model) => model.id);
    assert(
      models.some((id) => id.startsWith("powerhouse/renown")),
      models,
    );
  });
});
