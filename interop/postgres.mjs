// A PostgreSQL server of one test, on a free port and in a folder of its own.
// It needs the programs initdb and postgres, and no network.
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { globSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import pg from "pg";

/** The path of a program of PostgreSQL. Debian does not put it in PATH. */
function tool(name) {
  const { stdout } = spawnSync("pg_config", ["--bindir"], { encoding: "utf8" });
  const folders = [stdout?.trim(), ...globSync("/usr/lib/postgresql/*/bin")];
  const paths = folders.filter(Boolean).map((folder) => join(folder, name));
  const found = [name, ...paths].find(
    (path) => spawnSync(path, ["--version"]).status === 0,
  );
  if (found) return found;
  throw Error(`Install PostgreSQL. ${name} is missing`);
}

/** A port that nobody has now. */
export async function free() {
  const server = createServer();
  await new Promise((done) => server.listen(0, "127.0.0.1", done));
  const { port } = server.address();
  await new Promise((done) => server.close(done));
  return port;
}

export class Postgres {
  #folder = mkdtempSync(join(tmpdir(), "ph-pg-"));
  #password = randomBytes(16).toString("hex");
  #child;
  #log = "";
  #admin;

  /** `more` has settings of the server. */
  static async start(more = {}) {
    const server = new Postgres();
    try {
      await server.#start(more);
    } catch (error) {
      await server.stop();
      throw error;
    }
    return server;
  }
  async #start(more) {
    const data = join(this.#folder, "data");
    const password = join(this.#folder, "password");
    writeFileSync(password, this.#password, { mode: 0o600 });
    const options = ["--username=postgres", "--auth=scram-sha-256"];
    execFileSync(
      tool("initdb"),
      [
        ...options,
        ...["--locale=C", "--encoding=UTF8", "--no-sync"],
        ...["--pwfile", password, "-D", data],
      ],
      { stdio: "pipe" },
    );
    this.port = await free();
    const settings = {
      listen_addresses: "127.0.0.1",
      port: this.port,
      unix_socket_directories: "",
      fsync: "off",
      ...more,
    };
    const given = Object.entries(settings).flatMap(([name, value]) => [
      "-c",
      `${name}=${value}`,
    ]);
    this.#child = spawn(tool("postgres"), ["-D", data, ...given], {
      stdio: ["ignore", "ignore", "pipe"],
    });
    this.#child.stderr.on("data", (data) => (this.#log += data));
    const kill = () => this.#child.kill("SIGKILL");
    process.once("exit", kill);
    this.ended = new Promise((done) => this.#child.once("close", done));
    this.ended.then(() => process.off("exit", kill));
    for (let left = 300; !this.#admin; left--) {
      const client = new pg.Client(this.url());
      client.on("error", () => {});
      try {
        await client.connect();
        this.#admin = client;
      } catch (error) {
        if (!left || this.#child.exitCode !== null)
          throw Error(`PostgreSQL did not start: ${this.#log}`, {
            cause: error,
          });
        await sleep(100);
      }
    }
  }
  /** The address for this role, which has the password of the server. */
  url(role = "postgres", database = "postgres", port = this.port) {
    return `postgres://${role}:${this.#password}@127.0.0.1:${port}/${database}?sslmode=disable`;
  }
  get password() {
    return this.#password;
  }
  /** Runs SQL as the superuser, and gives the rows. */
  async query(text, values) {
    const answer = await this.#admin.query(text, values);
    return [answer].flat().at(-1).rows;
  }
  /** A role that can only sign in and make schemas in this database. */
  async role(name, options = "") {
    await this
      .query(`create role "${name}" login password '${this.#password}' ${options};
      grant create on database postgres to "${name}"`);
    return this.url(name);
  }
  /** How many connections packages have now, or this one. */
  async connections(name = "%") {
    const [{ count }] = await this.query(
      "select count(*)::int from pg_stat_activity where application_name like $1",
      ["powerhouse-package/" + name],
    );
    return count;
  }
  /** Everything that the server wrote. */
  log() {
    return this.#log;
  }
  async stop() {
    await this.#admin?.end().catch(() => {});
    // This one ends the connections and does not wait for them.
    this.#child?.kill("SIGINT");
    await this.ended;
    rmSync(this.#folder, { recursive: true, force: true, maxRetries: 5 });
  }
}
