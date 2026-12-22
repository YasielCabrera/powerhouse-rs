// Reads the store of a TypeScript desktop app for `ph-rs import-desktop`. The
// database runs on a copy of the folder, so the original never changes.
import { cpSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { appendFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  branchesOf,
  documentsOf,
  effective,
  groupsFirst,
  plan,
  tables,
} from "../../ph-connect-worker/js/typescript-history.mjs";

const [source, models, output] = process.argv.slice(2);

// The TypeScript app writes this file next to its open store.
function owner() {
  try {
    const { pid } = JSON.parse(readFileSync(source + ".lock", "utf8"));
    process.kill(pid, 0);
    return pid;
  } catch (error) {
    // The process exists, but it belongs to another user.
    return error.code === "EPERM" ? "of another user" : undefined;
  }
}
const running = owner();
if (running)
  throw Error(
    `The earlier app still runs (process ${running}). Quit it first.`,
  );

const versions = { 16: "pglite-legacy-02", 17: "@electric-sql/pglite" };
const version = readFileSync(join(source, "PG_VERSION"), "utf8").trim();
if (!Object.hasOwn(versions, version))
  throw Error(
    `The store uses PostgreSQL ${version}, which this tool cannot read`,
  );
const { PGlite } = await import(versions[version]);

const temp = mkdtempSync(join(tmpdir(), "ph-desktop-store-"));
try {
  const directory = join(temp, "store");
  cpSync(source, directory, { recursive: true });
  const db = new PGlite(directory);
  await db.waitReady;
  const store = tables(db);
  const known = JSON.parse(readFileSync(models, "utf8"));
  for (const document of groupsFirst(await documentsOf(store, known))) {
    const branches = [];
    if (!document.reason && !document.drive)
      for (const [branch, scopes] of await branchesOf(store, document.id))
        branches.push({
          branch,
          jobs: plan(document, branch, scopes, new Set()),
          hashes: Object.fromEntries(
            [...scopes.values()]
              .flatMap(effective)
              .map((row) => [row.opId, row.hash]),
          ),
        });
    appendFileSync(output, JSON.stringify({ ...document, branches }) + "\n");
  }
  await store.close();
} finally {
  rmSync(temp, { recursive: true, force: true, maxRetries: 5 });
}
