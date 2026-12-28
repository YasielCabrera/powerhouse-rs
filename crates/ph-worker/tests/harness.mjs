// What the tests of the Worker share, on top of the common starter: the
// inside of the object, its disk and packages without an upload. Each check
// has a process of workerd and a disk of its own.
import { globSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { archive } from "../../../interop/archive.mjs";
import { Served, Worker } from "../../../interop/target.mjs";
import { entries } from "../../../interop/workerd.mjs";
import { bundle, folder } from "../js/build.mjs";

export {
  CREATE,
  EDIT,
  LATER,
  Native,
  OPEN,
  PUBLIC,
  rename,
  renown,
  until,
} from "../../../interop/target.mjs";
export { flow, step } from "../../../interop/workflows.mjs";

const out = folder(true);
await bundle(
  out,
  fileURLToPath(new URL("entry.mjs", import.meta.url)),
  "test.js",
);

/** With --serve, the tests use the server of `ph-rs cloud serve`. It has the
 * entry of the package, so a check that needs entry.mjs is left out. */
export const serve = process.argv.includes("--serve");
if (serve) process.argv.splice(process.argv.indexOf("--serve"), 1);

/** A Worker that also shows its inside. */
export class Host extends (serve ? Served : Worker) {
  entry = "test.js";
  /** Why this check cannot run against the server of `cloud serve`. */
  lacks;
  /** Only the entry of the tests has this. */
  #own(what) {
    if (!serve) return;
    this.lacks = what;
    throw Error(`${what} needs the entry of the tests`);
  }
  async launch() {
    const own = Object.keys(this.secrets).find((n) => n.startsWith("TEST_"));
    if (own) this.#own(own);
    const server = await super.launch();
    const host = this;
    if (!serve) return server;
    return Object.defineProperty(server, "bucket", {
      get: () => host.#own("the bucket"),
    });
  }
  /** Starts again with these packages. */
  async supply(packages) {
    this.#own("a package without an upload");
    const file = this.file + ".packages.json";
    writeFileSync(join(out, file), JSON.stringify(packages));
    this.bindings = [
      `(name = "TEST_PACKAGES", json = embed ${JSON.stringify(file)})`,
    ];
    await this.restart();
  }
  /** A request to the object with this name, or to the one of the settings. */
  fetch(path, { object, headers, ...init } = {}) {
    if (object || path.startsWith("/test/")) this.#own(object ?? path);
    const named = object ? { "x-test-object": object } : {};
    return super.fetch(path, { ...init, headers: { ...headers, ...named } });
  }
  /** All bytes on the disk. The server must not run. */
  bytes() {
    const files = globSync("**/*.sqlite*", { cwd: this.disk });
    return Buffer.concat(files.map((f) => readFileSync(join(this.disk, f))));
  }
  /** The jobs on the disk that did not end. The server must not run. */
  waiting() {
    return this.rows("reactor.queue");
  }
  /** What this function reads from or writes to each database of an object
   * with a store. The server must not run. */
  databases(use) {
    const files = globSync("**/*.sqlite", { cwd: this.disk });
    return files.flatMap((file) => {
      const database = new DatabaseSync(join(this.disk, file));
      try {
        const own = `SELECT 1 FROM sqlite_schema WHERE name = 'ph_store_kv'`;
        return database.prepare(own).get() ? use(database) : [];
      } finally {
        database.close();
      }
    });
  }
  /** What the server and entry.mjs wrote into the log. */
  entries() {
    return entries(this.server.log());
  }
  /** How many entries of the log have this message. A pattern can also match a
   * part of it, or of another field. */
  count(message) {
    const fits = (entry) =>
      message instanceof RegExp
        ? Object.values(entry).some((value) => message.test(value))
        : entry.message === message;
    return this.entries().filter(fits).length;
  }
  /** The entries of this namespace on the disk. The server must not run. */
  rows(namespace) {
    const query = `SELECT entry_key, payload FROM ph_store_kv
      WHERE namespace = ? AND payload IS NOT NULL`;
    return this.databases((database) => database.prepare(query).all(namespace));
  }
  usage(object) {
    return this.json("/test/usage", { object });
  }
}

/** A package with one file. Each part has its kind, export and options. */
export function pack(name, source, ...parts) {
  const path = "code.mjs";
  const extensions = parts.map(([kind, name, options = {}]) => ({
    ...{ kind, export: name, path, options },
  }));
  const { files } = archive(name, { [path]: source }, { extensions });
  const encoded = files.map(([path, bytes]) => [
    path,
    Buffer.from(bytes).toString("base64"),
  ]);
  const [[, manifest], ...rest] = encoded;
  return { manifest, files: Object.fromEntries(rest) };
}

/** From now on, the clock of the program runs with this factor. */
export const clock = (factor, ahead = 0) => ({
  TEST_CLOCK: `${Date.now()} ${Date.now() + ahead} ${factor}`,
});
/** The runs on the disk, the oldest one first. The server must not run. */
export const runs = (host) =>
  host
    .rows("workflow.runs")
    .map(({ payload }) => JSON.parse(payload).run)
    .sort((a, b) => a.firedAt - b.firedAt);

const failures = [];
export async function check(name, settings, run, secrets = {}) {
  const host = new Host(settings, secrets);
  const started = performance.now();
  try {
    await host.start();
    const note = await run(host);
    const time = Math.round(performance.now() - started);
    console.log(`ok   ${name} (${time} ms)${note ? ": " + note : ""}`);
  } catch (error) {
    if (host.lacks) {
      console.log(`skip ${name}: ${host.lacks} needs the entry of the tests`);
      return;
    }
    failures.push(name);
    // Without the requests that went well, the end of the log says more.
    const lines = host.server?.log().split("\n") ?? [];
    const log = lines
      .filter((line) => !line.includes(' 200","method":'))
      .join("\n")
      .slice(-8000);
    console.log(`FAIL ${name}`, error, `\nworkerd wrote: ${log}`);
  } finally {
    await host.close();
  }
}
export function finish() {
  if (failures.length) throw Error(`Failed: ${failures.join(", ")}`);
}
/** The number below which this part of the numbers is. */
export function part(numbers, share) {
  const sorted = numbers.toSorted((a, b) => a - b);
  return sorted[Math.floor((sorted.length - 1) * share)];
}
