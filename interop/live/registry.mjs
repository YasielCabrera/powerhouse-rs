// Published packages from the public npm registry. No account is needed.
import assert from "node:assert/strict";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { live } from "./live.mjs";

const registry = "https://registry.npmjs.org";
// Official packages that all have models of the earlier format only, so a
// refusal that names these is correct. Each one has another problem that the
// installation has to pass before it can see the models.
const packages = [
  {
    // Its processors import a package that it does not declare.
    name: "@powerhousedao/renown-package",
    version: "1.14.0",
    says: [/processors: the code imports/, /powerhouse\/renown-user\b/],
  },
  // These two import themselves by name.
  {
    name: "@powerhousedao/todo-demo",
    version: "2.0.4",
    says: [/powerhouse\/todo-list/],
  },
  {
    name: "@powerhousedao/project-management",
    version: "1.0.6",
    says: [/powerhouse\/scopeofwork/],
  },
  {
    // Its peer dependencies conflict in npm.
    name: "@powerhousedao/vetra",
    version: "6.3.0-dev.30",
    says: [/npm installs them with --force/, /powerhouse\/document-editor/],
  },
];

await live("npm registry", async ({ folder, ph, json, step }) => {
  const query = (...args) =>
    json(["registry", "--registry", registry, ...args]);
  const [{ name, version }] = packages;
  await step("A package comes down with its integrity", async () => {
    const file = "package.lock.json";
    await query("lock", `${name}@${version}`, "-o", file);
    const lock = readFileSync(join(folder, file), "utf8");
    assert.match(lock, /"sha512-/);
    await query("fetch", file, "source");
    assert(existsSync(join(folder, "source/package.json")));
  });
  await step("`ph-rs registry info` lists the versions", async () => {
    const info = await query("info", name);
    assert(info.versions.includes(version) && info.distTags.latest);
  });
  await Promise.all(
    packages.map(({ name, version, says }, index) =>
      step(`${name} is refused for its models`, async () => {
        const project = `project-${index}`;
        mkdirSync(join(folder, project));
        writeFileSync(join(folder, project, "powerhouse.config.json"), "{}");
        const spec = `${name}@${version}`;
        const where = ["--project", project, "--registry", registry];
        const { stderr } = await ph(["install", spec, ...where, "-y"]).then(
          () => assert.fail("the package was installed"),
          (error) => error,
        );
        const models = /has document models of the earlier format only/;
        for (const text of [models, ...says]) assert.match(stderr, text);
        const config = join(folder, project, "powerhouse.config.json");
        assert.equal(readFileSync(config, "utf8"), "{}");
      }),
    ),
  );
});
