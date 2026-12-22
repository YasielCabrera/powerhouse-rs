import { build } from "esbuild";
import { fileURLToPath } from "node:url";

/** Bundle a synchronous, browser-compatible package into a standalone IIFE. */
export async function bundle(specifier, selected, outfile) {
  const runtime = fileURLToPath(new URL("./runtime.mjs", import.meta.url));
  await build({
    stdin: {
      resolveDir: process.cwd(),
      contents: `
        import * as api from "document-model";
        import { modelPackageScalars } from "document-model/scalars";
        import * as namespace from ${JSON.stringify(specifier)};
        import { codeFirstRuntime, checkedJson, wireError } from ${JSON.stringify(runtime)};
        const bridge = codeFirstRuntime(api,modelPackageScalars);
        function sync(value) {
          if (typeof value?.then === "function") throw new Error("QuickJS needs synchronous exports");
          return value;
        }
        export const descriptions = JSON.stringify(sync(bridge.open(namespace, ${JSON.stringify(selected)})), checkedJson);
        export function call(line) {
          try {
            const result = sync(bridge.call(JSON.parse(line)));
            return JSON.stringify({value:result}, checkedJson);
          } catch (e) {
            return JSON.stringify({error:wireError(e)});
          }
        }
      `,
    },
    bundle: true,
    platform: "browser",
    format: "iife",
    globalName: "PowerhouseCodeFirst",
    target: "es2022",
    minify: true,
    outfile,
  });
}

if (import.meta.main) {
  const [specifier, selected, outfile] = process.argv.slice(2);
  if (!specifier || !outfile) throw new Error("Expected MODULE EXPORT OUTFILE");
  await bundle(specifier, selected, outfile);
}
