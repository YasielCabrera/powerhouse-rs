// A fleet for the tests: three servers for requests and one for the background
// work, on one PostgreSQL and one bucket, behind an address that chooses a
// server by chance for each request.
//   PH_TEST_POOLER=pgbouncer|stand-in   a pooler in transaction mode between
import { rmSync } from "node:fs";
import { join } from "node:path";
import { key } from "../crates/ph-worker/js/local.mjs";
import { bucket } from "./bucket.mjs";
import { front } from "./front.mjs";
import { pooler } from "./pooler.mjs";
import { Postgres } from "./postgres.mjs";
import { Native, program, until } from "./target.mjs";

const PLACES = [
  ["first", "requests"],
  ["second", "requests"],
  ["third", "requests"],
  ["background", "background"],
];

/** The database server of all fleets in this process, until the last one ends. */
const shared = {
  users: 0,
  running: undefined,
  async open() {
    this.users++;
    this.running ??= (async () => {
      const postgres = await Postgres.start({ max_connections: 400 });
      const kind = process.env.PH_TEST_POOLER;
      try {
        const between = kind ? await pooler(kind, postgres) : undefined;
        return { postgres, between };
      } catch (error) {
        await postgres.stop();
        throw error;
      }
    })();
    return this.running;
  },
  async close() {
    if (--this.users) return;
    const { postgres, between } = await this.running.catch(() => ({}));
    this.running = undefined;
    await between?.stop();
    await postgres?.stop();
  },
};
let databases = 0;

export class Fleet extends Native {
  /** The servers that run now, by their place. */
  servers = new Map();
  /** What the servers wrote that are gone. */
  before = "";
  /** Chooses the server of each request. */
  random = Math.random;
  constructor(settings, secrets) {
    super(settings, { PH_RENOWN_PRIVATE_KEY: key(), ...secrets });
    const { node, attachments } = this.settings;
    this.settings.node = { ...node, identityStore: "store" };
    // The disk of one server is not there for the others.
    this.settings.attachments = { bucket: "files", ...attachments };
  }
  /** What the servers share. It stays when all of them end. */
  async open() {
    const { postgres, between } = await shared.open();
    const name = `fleet_${++databases}`;
    this.postgres = postgres;
    await postgres.query(`create database ${name}`);
    this.database = postgres.url("postgres", name);
    this.files = await bucket();
    const ports = () =>
      [...this.servers]
        .filter(([place]) => place !== "background")
        .map(([, { url }]) => new URL(url).port);
    this.front = await front(ports, () => this.random());
    const url = between
      ? postgres.url("postgres", name, between.port) +
        "&statement-cache-capacity=0"
      : this.database;
    this.variables = {
      PH_REACTOR_DATABASE_URL: url,
      // As few as on a platform with many small servers.
      REACTOR_DB_POOL_SIZE_HOST: "2",
      PH_INSTANCES: "many",
      // The tables of packages need more than a pooler gives.
      ...(between && { DATABASE_URL: this.database }),
      ...this.files.env,
    };
  }
  get places() {
    return PLACES.map(([place]) => place);
  }
  async startOne(place) {
    const [, role] = PLACES.find(([name]) => name === place);
    const settings = this.complete();
    // The address of the fleet is the one of the front.
    settings.server.port = 0;
    const variables = { ...this.secrets, ...this.variables, PH_ROLE: role };
    const folder = join(this.disk, place);
    const server = await program(folder, settings, variables);
    this.graphs = server.graphs;
    this.servers.set(place, server);
  }
  /** Ends one server, without a word or as its operator does. */
  async endOne(place, how = "kill") {
    const server = this.servers.get(place);
    this.servers.delete(place);
    await server?.[how]();
    this.before += server?.log() ?? "";
  }
  async launch() {
    this.opened ??= this.open();
    await this.opened;
    const end = (how) => () =>
      Promise.all(this.places.map((place) => this.endOne(place, how)));
    const log = () =>
      [...this.servers.values()].reduce(
        (all, server) => all + server.log(),
        this.before,
      );
    const server = {
      url: this.front.url,
      log,
      kill: end("kill"),
      stop: end("stop"),
    };
    // All of them have to be known before they can end.
    const starts = this.places.map((place) => this.startOne(place));
    const results = await Promise.allSettled(starts);
    const failed = results.find(({ status }) => status === "rejected");
    if (failed) {
      await server.kill();
      throw failed.reason;
    }
    return server;
  }
  /** Each server that answers requests, as a target of its own. */
  each() {
    return [...this.servers]
      .filter(([place]) => place !== "background")
      .map(([place, server]) =>
        Object.create(this, {
          place: { value: place },
          server: { value: server },
        }),
      );
  }
  async everywhere(check) {
    for (const one of this.each()) {
      let last;
      const passes = async () => {
        try {
          await check(one);
          return true;
        } catch (error) {
          last = error;
          return false;
        }
      };
      await until(`the same on the ${one.place} server`, passes).catch(
        (error) => {
          throw Object.assign(error, { cause: last });
        },
      );
    }
  }
  async close() {
    await this.server?.kill();
    this.people?.close();
    if (this.opened) {
      await this.opened.catch(() => {});
      this.front?.close();
      this.files?.close();
      await shared.close();
    }
    rmSync(this.disk, { recursive: true, force: true, maxRetries: 10 });
  }
}
