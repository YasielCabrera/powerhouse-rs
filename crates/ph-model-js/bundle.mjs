// Bundles the document models of a package into one file for QuickJS.
//   node crates/ph-model-js/bundle.mjs MODULE EXPORT OUTFILE [SDK] [OTHER]
// It takes esbuild from the project, or from the folder SDK. If the models need
// Node, it writes a module for Node into the file OTHER.
// `ph-rs package bundle --models` runs this too, and then its cases.
import { createRequire, isBuiltin } from "node:module";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";

/** The modules of Node with a small replacement in `shims/`. */
const SHIMS = ["buffer", "crypto"];
const here = (name) => fileURLToPath(new URL(name, import.meta.url));

/** Something that the author of the package has to change. */
export class Refused extends Error {}

/** Something that QuickJS does not have. Node can run these models. */
export class NeedsNode extends Refused {}

/** A module of the first of these folders that has it. */
function load(name, folders) {
  for (const folder of folders.filter(Boolean))
    try {
      return createRequire(join(folder, "package.json"))(name);
    } catch (error) {
      if (error.code !== "MODULE_NOT_FOUND") throw error;
    }
  throw new Refused(
    `This command needs ${name}. Run \`npm install --save-dev ${name}\` in this project`,
  );
}

/** Replaces some modules of Node, and collects who imports the other ones. */
function nodeModules(needed) {
  return {
    name: "node",
    setup(build) {
      build.onResolve({ filter: /.*/ }, ({ path, importer, kind }) => {
        const name = path.replace(/^node:/, "");
        // A package can have the name of a module of Node, such as `buffer`.
        if (!isBuiltin(path)) return;
        if (SHIMS.includes(name)) {
          const end = kind === "require-call" ? "cjs" : "mjs";
          return { path: here(`shims/${name}.${end}`) };
        }
        const from = importer && relative(process.cwd(), importer);
        needed.set(name, from || "the entry");
        // esbuild may still drop the import, if nothing uses it.
        return { path: name, namespace: "node", sideEffects: false };
      });
      build.onLoad({ filter: /.*/, namespace: "node" }, () => ({
        contents: "module.exports = {};",
        loader: "js",
      }));
    },
  };
}

/** Finds the models of a package in the same way as the Node host. */
function entry(specifier) {
  return {
    name: "entry",
    setup(build) {
      build.onResolve({ filter: /^package:models$/ }, async (args) => {
        const from = { resolveDir: args.resolveDir, kind: args.kind };
        if (/^(@[^/:]+\/)?[^/:.]+$/.test(specifier)) {
          const own = specifier + "/document-models";
          const models = await build.resolve(own, from);
          if (!models.errors.length) return models;
        }
        return build.resolve(specifier, from);
      });
    },
  };
}

/** Bundle a synchronous package without Node into a standalone script. */
export async function bundle(specifier, selected, outfile, sdk) {
  const esbuild = load("esbuild", [process.cwd(), sdk]);
  const needed = new Map();
  const build = esbuild.build({
    stdin: {
      resolveDir: process.cwd(),
      contents: `
        import * as api from "document-model";
        import { modelPackageScalars } from "document-model/scalars";
        import * as namespace from "package:models";
        import { codeFirstRuntime, encode, encodeError } from ${JSON.stringify(here("runtime.mjs"))};
        import { taken } from ${JSON.stringify(here("shims/missing.mjs"))};
        const bridge = codeFirstRuntime(api,modelPackageScalars);
        function sync(value) {
          if (typeof value?.then === "function") throw new Error("QuickJS needs synchronous exports");
          return value;
        }
        export const descriptions = encode(sync(bridge.open(namespace, ${JSON.stringify(selected)})));
        export function call(line) {
          taken();
          let answer;
          try {
            answer = encode({value:sync(bridge.call(JSON.parse(line)))});
          } catch (e) {
            answer = encodeError(e);
          }
          const missing = taken();
          return missing ? encodeError(new Error(missing)) : answer;
        }
      `,
    },
    bundle: true,
    platform: "browser",
    format: "iife",
    globalName: "PowerhouseCodeFirst",
    target: "es2022",
    minify: true,
    // The other forms name the files of this computer.
    legalComments: "inline",
    metafile: true,
    // Only a package that uses the global `Buffer` gets it.
    inject: [here("shims/global.mjs")],
    plugins: [entry(specifier), nodeModules(needed)],
    logLevel: "silent",
    outfile,
  });
  // An import of something that the replacement does not have. It is an error
  // for a name, and a warning for `import * as crypto`.
  const check = (messages = []) => {
    for (const { text, location } of messages) {
      if (!/ matching export in ".*shims.(buffer|crypto)\.mjs"/.test(text))
        continue;
      const name = text.match(/[Ii]mport "(.*?)"/)?.[1];
      throw new NeedsNode(
        `These models need Node: ${location?.file} uses ${name}, and QuickJS does not have it`,
      );
    }
  };
  const result = await build.catch((error) => {
    check(error.errors);
    throw error;
  });
  check(result.warnings);
  const [output] = Object.values(result.metafile.outputs);
  const used = [...needed].filter(
    ([name]) => output.inputs[`node:${name}`]?.bytesInOutput,
  );
  if (used.length)
    throw new NeedsNode(
      "These models need Node, and QuickJS does not have it: " +
        used.map(([name, from]) => `${from} uses node:${name}`).join(", "),
    );
}

/** Bundle the same for Node, with the version of document-model that the models
 * use. `host.mjs` reads the two exports. */
export async function bundleForNode(specifier, outfile, sdk) {
  const esbuild = load("esbuild", [process.cwd(), sdk]);
  await esbuild.build({
    stdin: {
      resolveDir: process.cwd(),
      contents: `
        import * as api from "document-model";
        import { modelPackageScalars } from "document-model/scalars";
        import * as models from "package:models";
        export const documentModelRuntime = { api, modelPackageScalars };
        export { models };
      `,
    },
    bundle: true,
    platform: "node",
    format: "esm",
    target: "node24",
    minify: true,
    legalComments: "inline",
    // Modules in the older format ask for the ones of Node.
    banner: {
      js: 'import { createRequire as nodeRequire } from "node:module"; const require = nodeRequire("/");',
    },
    plugins: [entry(specifier)],
    logLevel: "silent",
    outfile,
  });
}

/** The status of this program if it wrote the file for Node. */
const FOR_NODE = 3;
if (import.meta.main) {
  const [specifier, selected, outfile, sdk, other] = process.argv.slice(2);
  if (!specifier || !outfile) throw new Error("Expected MODULE EXPORT OUTFILE");
  await bundle(specifier, selected, outfile, sdk).catch(async (error) => {
    if (error instanceof NeedsNode && other) {
      await bundleForNode(specifier, other, sdk);
      console.error(error.message);
      process.exit(FOR_NODE);
    }
    // The code of this script says nothing about a mistake in a package.
    console.error(error instanceof Refused ? error.message : error);
    process.exit(1);
  });
}
