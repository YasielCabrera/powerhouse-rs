// Invoked only by an explicit project export or named host launch on a trusted project.
import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { writeFileSync } from "node:fs";
const CORE = "@powerhousedao/host-core";
const CLI = "@powerhousedao/ph-cli";
const [entry, project, name, path] = process.argv.slice(1);

function stop(message) {
  console.error(message);
  process.exit(1);
}
function resolve(folder, name) {
  try {
    // The real path, from where a package of pnpm finds its dependencies.
    return createRequire(join(folder, "package.json")).resolve(name);
  } catch (error) {
    if (error.code !== "MODULE_NOT_FOUND") throw error;
  }
}
/** The host-core of the project. It can be a dependency of ph-cli only. */
function installed() {
  const direct = resolve(project, CORE);
  if (direct) return direct;
  const cli = resolve(project, CLI + "/package.json");
  return cli && resolve(join(cli, ".."), CORE);
}
const found =
  entry ||
  installed() ||
  stop(
    `Cannot find ${CORE} in ${project}, directly or through ${CLI}. Install it there, or set --source to a prepared TypeScript checkout.`,
  );
const { exportHost } = await import(pathToFileURL(found));
if (!exportHost)
  stop(`${found} cannot export a host. Update ${CORE} in the project.`);
const record = await exportHost(project, name);
writeFileSync(path, JSON.stringify(record), { flag: "wx" });
