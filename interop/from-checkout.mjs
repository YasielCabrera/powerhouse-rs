// Optional second run against a pnpm-installed Powerhouse worktree. Resolve
// imports of the stack from its reactor-api package and read raw SDL as text.
import { readFileSync } from "node:fs";
import { createRequire, registerHooks } from "node:module";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const checkout = process.argv[2];
if (!checkout) throw new Error("Pass a Powerhouse monorepo checkout");
const anchor = pathToFileURL(
  resolve(checkout, "packages/reactor-api/index.mts"),
);
const requireFromCheckout = createRequire(anchor);
await import(pathToFileURL(requireFromCheckout.resolve("tsx")));
const local = new URL("./", import.meta.url).href;
registerHooks({
  resolve(specifier, context, next) {
    const localImport = context.parentURL?.startsWith(local);
    if (
      /^(document-model|@powerhousedao\/(reactor|reactor-api|shared\/document-(model|drive))|@renown\/sdk)(\/|$)/.test(
        specifier,
      )
    ) {
      const result = next(specifier, {
        ...context,
        conditions: [...context.conditions, "source"],
        parentURL: localImport ? anchor.href : context.parentURL,
      });
      if (
        localImport &&
        (!result.url.startsWith(
          pathToFileURL(resolve(checkout, "packages")).href + "/",
        ) ||
          !/\.m?ts$/.test(result.url))
      ) {
        throw new Error(
          "Expected workspace source for " + specifier + ", got " + result.url,
        );
      }
      return result;
    }
    return next(specifier, context);
  },
  load(url, context, next) {
    if (url.endsWith(".graphql")) {
      const schema = readFileSync(new URL(url), "utf8");
      return {
        format: "module",
        shortCircuit: true,
        source: "export default " + JSON.stringify(schema),
      };
    }
    return next(url, context);
  },
});
const { run } = await import("./demo.ts");
await run({
  filePath: resolve(
    checkout,
    "packages/reactor-mcp/test/fixtures/declared-model-package/document-models/ledger.ts",
  ),
  exportName: "Ledger",
});
