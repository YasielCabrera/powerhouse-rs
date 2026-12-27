// Bundled packages for tables.mjs, as `ph-rs package bundle` makes them.
import * as esbuild from "esbuild";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { bundleParts } from "../../ph-extensions/bundle.mjs";
import { archive } from "../../../interop/archive.mjs";

const root = resolve(".");
/** `parts` has pairs of a kind and an export of this file. */
export async function pack(name, source, parts, plugins = []) {
  const own = Object.fromEntries(
    parts.map(([, part]) => [part, { source: "./" + source, names: [part] }]),
  );
  const { files } = await bundleParts(esbuild, {
    parts: own,
    root,
    sdk: root,
    plugins,
  });
  const extensions = parts.map(([kind, part, options = {}]) => ({
    ...{ kind, export: part, path: part + ".js", options },
  }));
  return archive(name, Object.fromEntries(files), { extensions });
}
/** The fixture of the native server, without its question for a model. An
 * isolate cannot give a model that works without a promise. */
export const relational = () =>
  pack(
    "@team/goals",
    "interop/relational.ts",
    [
      ["subgraph", "Goals"],
      ["processor", "processorFactory"],
    ],
    [
      {
        name: "without-model",
        setup(build) {
          build.onLoad({ filter: /interop.relational\.ts$/ }, ({ path }) => {
            const text = readFileSync(path, "utf8");
            const contents = text.replace(
              /const model = await this\.readClient[^]*?expected sprint v1"\);/,
              "",
            );
            if (contents === text) throw Error("the fixture has changed");
            return { contents, loader: "ts" };
          });
        },
      },
    ],
  );
export const probe = (name = "@team/probe", ...parts) =>
  pack(name, "crates/ph-worker/tests/tables-code.ts", [
    ["subgraph", "Probe"],
    ...parts,
  ]);
