import { build } from "esbuild";
import { join } from "node:path";

// Import the selected export at build time. QuickJS has no module loader.
export async function bundleModel(
  specifier: string,
  name: string,
  outfile: string,
) {
  if (!/^[A-Za-z_$][\w$]*$/.test(name)) throw new Error("Invalid export name");
  await build({
    stdin: {
      resolveDir: process.cwd(),
      contents: `
        import { ${name} as model } from ${JSON.stringify(specifier)};
        import { openModel } from "./interop/host.ts";
        const host = openModel(model);
        export const definition = JSON.stringify(host.definition);
        export const step = host.step;
      `,
    },
    bundle: true,
    platform: "browser",
    format: "iife",
    globalName: "PowerhouseModel",
    target: "es2022",
    minify: true,
    outfile,
  });
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  if (args.length !== 0 && args.length !== 3)
    throw new Error("Usage: npm run bundle -- MODULE EXPORT OUTPUT_NAME");
  const [specifier = "./interop/sprint.ts", name = "Sprint", output = "model"] =
    args;
  if (!/^[A-Za-z0-9_-]+$/.test(output))
    throw new Error("Use a simple output name without an extension");
  const outfile = join("target", output + ".js");
  await bundleModel(specifier, name, outfile);
  console.log("Bundled", name, "into", outfile);
}
