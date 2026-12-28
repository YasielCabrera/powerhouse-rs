// One Switchboard for a test, on each host that this repository has: the native
// program, several of them with one store (fleet.mjs), the Worker in workerd, or
// a server that runs already. A test sees
// only its address, a token and how to end it, so it runs against all of them.
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { Worker as Thread } from "node:worker_threads";
import { buildAndSignCredential } from "@renown/sdk";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";

// Each server that runs waits for the end of this program.
process.setMaxListeners(0);
const root = fileURLToPath(new URL("../", import.meta.url));

export const OPEN = {
  node: { examples: true },
  server: { allowPublicOpen: true },
  authorization: { policy: "OPEN" },
};
export const CREATE = `mutation ($parent: String) {
  Sprint { createDocument(name: "Release", parentIdentifier: $parent) { id } }
}`;
export const EDIT = `mutation ($id: String!, $actions: [JSONObject!]!) {
  mutateDocument(documentIdentifier: $id, actions: $actions) { id }
}`;
export const LATER = `mutation ($id: String!, $actions: [JSONObject!]!) {
  mutateDocumentAsync(documentIdentifier: $id, actions: $actions)
}`;
const READ = `query ($id: String!) {
  document(identifier: $id) { document { state } }
}`;
/** The address of each server for its clients. The tests use another one. */
export const PUBLIC = "https://switchboard.test";
export const rename = (name) => [
  { type: "RENAME_SPRINT", scope: "global", input: { name } },
];

/** Each operation that a server stores of this document. `query` sends a query
 * with its variables and gives the data. */
export async function operations(query, id) {
  const text = `query ($id: String!, $after: String) {
    documentOperations(filter: { documentId: $id },
      paging: { limit: 100, cursor: $after }) {
      items { id index skip hash error deniedReason action {
        id type scope input timestampUtcMs context { signer {
          app { name key } user { address networkId chainId } signatures
        } }
      } } cursor hasNextPage
    }
  }`;
  const all = [];
  for (let after = null, more = true; more;) {
    const page = (await query(text, { id, after })).documentOperations;
    all.push(...page.items);
    [after, more] = [page.cursor, page.hasNextPage];
  }
  return all;
}

/** Looks again and again, until this is true. */
export async function until(what, condition, seconds = 40) {
  const end = performance.now() + seconds * 1000;
  while (!(await condition())) {
    if (performance.now() > end)
      throw Error(`Not after ${seconds} seconds: ${what}`);
    await delay(20);
  }
}

/**
 * What the tests ask of a server. A host adds `launch`, which starts it on the
 * disk of this target and gives `url`, `log`, `kill` and `stop`. It may start
 * several processes, if one address leads to all of them.
 */
export class Target {
  /** For each request, for example a token. */
  headers = {};
  /** Whether clients send their files to the bucket, and not to the server. */
  direct = false;
  constructor(settings, secrets = {}) {
    this.disk = mkdtempSync(join(tmpdir(), "ph-target-"));
    this.settings = {
      ...settings,
      server: { publicUrl: PUBLIC, ...settings.server },
    };
    this.secrets = secrets;
  }
  get url() {
    return this.server.url;
  }
  async start() {
    const end = performance.now() + 20_000;
    while (true)
      try {
        this.server = await this.launch();
        return;
      } catch (error) {
        // A server that starts again keeps its port. In between, the system can
        // give this port to a connection of another program for a moment.
        const taken = /address already in use|one usage of each socket/i;
        if (!this.port || !taken.test(error.message) || performance.now() > end)
          throw error;
        await delay(200);
      }
  }
  /** Starts again so that the links in its answers lead to this server. */
  async publish() {
    this.port = Number(new URL(this.url).port);
    this.settings.server.publicUrl = this.url;
    await this.restart();
  }
  /** Ends the server without a word. */
  kill() {
    return this.server.kill();
  }
  /** Ends the server as its operator does. */
  stop() {
    return this.server.stop();
  }
  /** Kills the server and starts it again on the same disk. */
  async restart() {
    await this.kill();
    await this.start();
  }
  async close() {
    await this.server?.kill();
    this.people?.close();
    rmSync(this.disk, { recursive: true, force: true, maxRetries: 10 });
  }
  /** Runs a check on each server behind the address, until it passes there. An
   * installed package can come later to the others. */
  async everywhere(check) {
    await check(this);
  }
  /** Whether the first start already has this package. */
  include() {
    return false;
  }
  /** Installs a package from archive.mjs as an administrator. */
  async install(pack) {
    await this.offer(pack);
    const query = `mutation ($name: String!) { Packages {
      installPackage(name: $name) { package { name version } }
    } }`;
    return (await this.query(query, { name: pack.name })).Packages
      .installPackage.package;
  }
  /** A header without a value is not sent, also if the target has one. Each
   * request has its own connection, because the server can end a quiet one at
   * the moment when the next request uses it. */
  fetch(path, { headers, ...init } = {}) {
    const own = { connection: "close", ...this.headers, ...headers };
    const all = Object.entries(own);
    return fetch(this.url + path, {
      signal: AbortSignal.timeout(60_000),
      headers: all.filter(([, value]) => value !== undefined),
      ...init,
    });
  }
  async text(path) {
    return (await this.fetch(path)).text();
  }
  async json(path, init) {
    const answer = await this.fetch(path, init);
    const text = await answer.text();
    if (answer.status !== 200) throw Error(`${path}: ${answer.status} ${text}`);
    return JSON.parse(text);
  }
  /** The status and the body of an answer, also of one with errors. */
  async ask(query, variables = {}, { path = "/graphql", ...init } = {}) {
    const answer = await this.fetch(path, {
      method: "POST",
      ...init,
      headers: { "content-type": "application/json", ...init.headers },
      body: JSON.stringify({ query, variables }),
    });
    return { status: answer.status, ...(await answer.json()) };
  }
  async query(query, variables = {}, init) {
    const { status, data, errors } = await this.ask(query, variables, init);
    if (status !== 200 || errors)
      throw Error(`${status} ${JSON.stringify(errors)}`);
    return data;
  }
  async create({ parent, ...init } = {}) {
    const created = await this.query(CREATE, { parent }, init);
    return created.Sprint.createDocument.id;
  }
  /** The ID of a new drive. */
  async drive() {
    const query = `mutation {
      createEmptyDocument(documentType: "powerhouse/reactor-drive") { id }
    }`;
    return (await this.query(query)).createEmptyDocument.id;
  }
  edit(id, name, init) {
    return this.query(EDIT, { id, actions: rename(name) }, init);
  }
  /** The state of the Sprint. */
  async read(id, init) {
    const { document } = await this.query(READ, { id }, init);
    return document.document.state.global;
  }
  /** Each stored operation of this document. */
  operations(id, init) {
    return operations((...asked) => this.query(...asked, init), id);
  }
  /** The names that this document had, without the edits that were undone. */
  async names(id, init) {
    const query = `query ($id: String!, $after: String) {
      documentOperations(filter: { documentId: $id, scopes: ["global"] },
        paging: { limit: 100, cursor: $after }) {
        items { index skip action { input } } cursor hasNextPage
      }
    }`;
    const all = new Map();
    for (let after = null, more = true; more;) {
      const page = (await this.query(query, { id, after }, init))
        .documentOperations;
      for (const item of page.items) all.set(item.index, item);
      [after, more] = [page.cursor, page.hasNextPage];
    }
    const names = [];
    for (let index = Math.max(...all.keys()); index >= 0;) {
      const operation = all.get(index);
      if (!operation) throw Error(`Operation ${index} is missing`);
      names.unshift(operation.action.input.name);
      index -= operation.skip + 1;
    }
    return names;
  }
}

/** Starts the program `ph-switchboard` in this folder, with these settings and
 * variables. */
export async function program(folder, settings, variables) {
  mkdirSync(folder, { recursive: true });
  const file = join(folder, "settings.json");
  writeFileSync(file, JSON.stringify(settings));
  const child = spawn(
    join(root, "target/debug/ph-switchboard"),
    ["--config", file],
    {
      cwd: folder,
      env: { ...process.env, ...variables },
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    },
  );
  return first(child);
}

/** Waits for the first line of this server, which has its address. `kill`,
 * `stop` and `end` are for a process that is only the client of the server.
 * `end` is for the end of this program, which waits for nothing. With `url`, a
 * server that says that it is not ready has started too. */
export async function first(
  child,
  {
    kill = () => child.kill("SIGKILL"),
    stop = () => child.kill(),
    end = kill,
    url: known,
  } = {},
) {
  let log = "";
  const waits = new Promise((done) => {
    child.stderr.on("data", (data) => {
      log += data;
      if (known && log.includes("The server is not ready")) done([`{}`]);
    });
  });
  process.once("exit", end);
  const exit = once(child, "close").finally(() => process.off("exit", end));
  const late = setTimeout(end, 60_000);
  const line = await Promise.race([
    once(createInterface({ input: child.stdout }), "line"),
    waits,
    exit.then(() => {
      throw Error(`the server ended: ${log.slice(-3000)}`);
    }),
  ]).finally(() => clearTimeout(late));
  const { url = known, status } = JSON.parse(line[0]);
  const leave = (how) => async () => {
    await how();
    await exit;
  };
  const graphs = status?.subgraphs;
  return { url, graphs, log: () => log, kill: leave(kill), stop: leave(stop) };
}

/** The program `ph-switchboard` with a folder of its own. */
export class Native extends Target {
  /** The packages that its operator approved. */
  catalog = [];
  /** The routes of its GraphQL schemas, which only its output tells. */
  graphs;
  /** All settings of the program. */
  complete() {
    const { node, server, ...rest } = this.settings;
    // A start after a kill waits for the end of the lease.
    const own = { dataDir: "data", leaseMs: 3000, catalog: this.catalog };
    return {
      node: { ...node, ...own },
      server: { ...server, port: this.port ?? 0 },
      ...rest,
    };
  }
  async launch() {
    const server = await program(this.disk, this.complete(), this.secrets);
    this.graphs = server.graphs;
    return server;
  }
  /** Writes the files of a package to the disk and gives its manifest. */
  keep({ digest, files }) {
    const folder = join(this.disk, "packages", digest);
    for (const [path, bytes] of files) {
      mkdirSync(dirname(join(folder, path)), { recursive: true });
      writeFileSync(join(folder, path), bytes);
    }
    return join(folder, "powerhouse.json");
  }
  async offer(pack) {
    this.catalog.push({ manifest: this.keep(pack) });
    // Only a start reads the list.
    await this.restart();
  }
  /** A workflow piece starts only with the server. */
  include(pack) {
    if (!pack.extensions.some(({ kind }) => kind === "piece")) return false;
    const { node } = this.settings;
    node.packages = [...(node.packages ?? []), this.keep(pack)];
    return true;
  }
  /** Pieces may call the server at this port of 127.0.0.1. */
  meet() {
    this.settings.workflowLimits = {
      ...this.settings.workflowLimits,
      allowAddresses: ["127.0.0.1"],
    };
  }
}

/** The Worker of `build.mjs --examples`, in a process of workerd. */
export class Worker extends Target {
  /** The entry of the Worker in the folder of the build. */
  entry = "worker.js";
  /** Without it, the Worker has no bucket. */
  files = true;
  bindings = [];
  /** The address and the token of a ph-extension-host. */
  companion;
  /** The static files. Without them, the settings tell the Connect site. */
  assets;
  /** Several servers can run at once. */
  file = basename(this.disk) + ".capnp";
  async launch() {
    const { key, prepare, start } =
      await import("../crates/ph-worker/js/local.mjs");
    // The key is the identity of the server, so it stays.
    this.secrets = { PH_RENOWN_PRIVATE_KEY: key(), ...this.secrets };
    const site = join(this.disk, "site");
    const server = await start({
      assets:
        this.assets ??
        (this.settings.server.connect?.bundle
          ? prepare(this.settings, site, true)
          : undefined),
      data: join(this.disk, "objects"),
      files: this.files && join(this.disk, "files"),
      settings: this.settings,
      secrets: this.secrets,
      worker: this.entry,
      examples: true,
      bindings: this.bindings,
      companion: this.companion,
      ...(this.internet && { internet: this.internet }),
      file: this.file,
      port: this.port,
    });
    // The platform ends an object without a word.
    return { ...server, kill: server.stop };
  }
  /** All names of the internet lead to this port of 127.0.0.1. */
  meet(port) {
    this.internet = `external = (address = "127.0.0.1:${port}", http = ())`;
  }
  async close() {
    await super.close();
    const { folder } = await import("../crates/ph-worker/js/build.mjs");
    for (const end of ["", ".packages.json"])
      rmSync(join(folder(true), this.file + end), { force: true });
  }
  async offer({ digest, bytes }) {
    const path = `/operator/packages/${digest}`;
    const answer = await this.fetch(path, { method: "PUT", body: bytes });
    if (answer.status !== 200) throw Error(await answer.text());
  }
}

/** The same Worker as a person runs it on a private server: a project with the
 * packed server, which `ph-rs cloud serve` starts. */
export class Served extends Worker {
  /** More arguments of the command. */
  args = [];
  /** Whether it reaches this computer, where the tests play other servers. */
  local = true;
  /** Ends only workerd, and tells whether it ran. On Windows, it ends with the
   * command. */
  crash(child = this.server.child) {
    if (process.platform === "win32") return true;
    const found = ["-KILL", "-P", child.pid, "workerd"];
    return spawnSync("pkill", found).status === 0;
  }
  async launch() {
    const { key } = await import("../crates/ph-worker/js/local.mjs");
    const { default: runtime } = await import("workerd");
    const { unpacked } = await import("../crates/ph-worker/js/pack.mjs");
    this.secrets = { PH_RENOWN_PRIVATE_KEY: key(), ...this.secrets };
    const project = join(this.disk, "project");
    const scope = join(project, "node_modules/@powerhousedao");
    mkdirSync(scope, { recursive: true });
    mkdirSync(join(project, "src"), { recursive: true });
    const name = "@powerhousedao/ph-worker";
    unpacked(join(scope, "ph-worker"), true);
    writeFileSync(
      join(project, "src/worker.js"),
      `export { Switchboard, default } from "${name}";\n`,
    );
    const objects = [{ name: "SWITCHBOARD", class_name: "Switchboard" }];
    const config = {
      name: "test",
      main: "src/worker.js",
      compatibility_date: "2026-12-01",
      vars: { PH_CONFIG: this.settings },
      durable_objects: { bindings: objects },
      migrations: [{ tag: "v1", new_sqlite_classes: ["Switchboard"] }],
      r2_buckets: [{ binding: "PH_ATTACHMENTS", bucket_name: "files" }],
      worker_loaders: [{ binding: "LOADER" }],
      build: { command: `node node_modules/${name}/assets.mjs` },
      assets: {
        directory: "./.wrangler/assets",
        binding: "ASSETS",
        run_worker_first: ["/__ph/*"],
      },
    };
    writeFileSync(join(project, "wrangler.jsonc"), JSON.stringify(config));
    const lines = Object.entries(this.secrets).map(
      ([name, value]) => `${name}='${value}'\n`,
    );
    writeFileSync(join(project, ".prod.vars"), lines.join(""));
    const { address, token } = this.companion ?? {};
    if (!this.port) {
      const socket = createServer().listen(0, "127.0.0.1");
      await once(socket, "listening");
      this.port = socket.address().port;
      socket.close();
      await once(socket, "close");
    }
    const child = spawn(
      join(root, "target/debug/ph-rs"),
      [
        ...["cloud", "serve", project, "--data-dir", join(this.disk, "data")],
        ...["--port", this.port, "--workerd", runtime.default],
        ...(this.local ? ["--allow-private-network"] : []),
        ...(address ? ["--companion", address] : []),
        ...this.args,
      ].map(String),
      {
        env: { ...process.env, ...(token && { PH_COMPANION_TOKEN: token }) },
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      },
    );
    // The command goes on with a server that does not start, as the platform
    // does. The test then asks for the reason.
    const url = `http://127.0.0.1:${this.port}`;
    // Neither of the two programs can say a word before the end.
    const end = () => {
      const both = this.crash(child);
      return child.kill("SIGKILL") && both;
    };
    const kill = () => {
      const ended = child.exitCode !== null || child.signalCode !== null;
      if (!ended && !end()) throw Error("one of the two programs did not run");
    };
    return { ...(await first(child, { url, kill, end })), child };
  }
}

/** A server that somebody else started. */
class Running extends Target {
  constructor(url) {
    super({});
    this.server = { url, log: () => "", kill() {}, stop() {} };
  }
  async launch() {
    throw Error("a server that runs already cannot start again");
  }
}

/** An account with a credential. Its token names the credential. */
async function account() {
  const wallet = privateKeyToAccount(generatePrivateKey());
  const storage = new MemoryKeyStorage();
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(storage)
    .build();
  const credential = await buildAndSignCredential({
    signTypedData: (args) => wallet.signTypedData(args),
    address: wallet.address,
    chainId: 1,
    app: "Member",
    appId: keys.did,
  });
  const { address } = wallet;
  const token = async (expiresIn = 300) =>
    `Bearer ${await keys.getBearerToken(address, { expiresIn })}`;
  /** The secrets of a server that acts for this account. */
  const secrets = {
    PH_RENOWN_PRIVATE_KEY: JSON.stringify(await storage.loadKeyPair()),
    PH_ACCOUNT_CREDENTIAL: JSON.stringify(credential),
  };
  return { address, credential, token, secrets };
}
/** A service that confirms the credentials of two accounts. It forgets the
 * first one when `revoked` is true. */
async function accounts() {
  const [first, second] = await Promise.all([account(), account()]);
  // Both threads see a change of it at once.
  const flags = new Int32Array(new SharedArrayBuffer(4));
  const [one, two] = [first, second].map(({ address, credential }) => ({
    address,
    credential,
  }));
  const thread = new Thread(new URL("accounts.mjs", import.meta.url), {
    workerData: { first: one, second: two, flags },
  });
  const [url] = await once(thread, "message");
  return {
    url,
    set revoked(value) {
      Atomics.store(flags, 0, Number(value));
    },
    first,
    second,
    close: () => thread.terminate(),
  };
}
/** Runs this with such a service. */
export async function renown(run) {
  const service = await accounts();
  const { url, first } = service;
  try {
    await run(url, first.address, await first.token(), service);
  } finally {
    service.close();
  }
}

/** The hosts of a test. A fleet needs PostgreSQL, so only its tests load it. */
const HOSTS = {
  native: () => Native,
  worker: () => Worker,
  serve: () => Served,
  fleet: async () =>
    process.env.PH_TEST_IMAGE
      ? (await import("./vercel.mjs")).VercelProject
      : (await import("./fleet.mjs")).Fleet,
};
/** For the tests, `serve` is a Worker like the other one. */
export const host = (kind) => (kind === "serve" ? "worker" : kind);
/**
 * Starts a server and signs in as its administrator. `token` of the target is
 * the one of this account, and each request has it if it names no other.
 * `people.second` is an account without rights.
 *
 * - `kind`: `native`, `worker`, `serve`, `fleet`, or `url` for a server that runs at
 *   `url` already and accepts `token`.
 * - `settings`: the settings of a native server. The sign-in is added.
 * - `packages`: packages of archive.mjs, which the administrator installs.
 * - `companion`: the program of companion.mjs for a Worker.
 * - `args`: more arguments of `ph-rs cloud serve`.
 * - `internet`: the port of a server that plays the services of pieces.
 */
export async function start({
  kind,
  settings,
  secrets,
  packages = [],
  companion,
  args = [],
  internet,
  url,
  token,
}) {
  let target;
  if (kind === "url") {
    target = new Running(url);
    token &&= `Bearer ${token}`;
  } else {
    if (!HOSTS[kind]) throw Error(`A server cannot be ${kind}`);
    const people = await accounts();
    const { node = {}, authorization, ...rest } = settings;
    const signedIn = {
      ...rest,
      node: {
        ...node,
        renown: { source: "rest", url: people.url, ...node.renown },
      },
      // Without a choice, a native server for one computer is open.
      authorization: {
        policy: "DOCUMENT_PERMISSIONS",
        admins: [people.first.address],
        ...authorization,
      },
    };
    const Host = await HOSTS[kind]();
    target = new Host(signedIn, secrets);
    target.people = people;
    Object.assign(target, { companion, args });
    if (internet) target.meet(internet);
    token = await people.first.token(3600);
  }
  target.kind = host(kind);
  target.token = token;
  if (token) target.headers = { authorization: token };
  try {
    const later = packages.filter((pack) => !target.include(pack));
    if (target.people) await target.start();
    for (const pack of later) await target.install(pack);
    return target;
  } catch (error) {
    await target.close();
    throw error;
  }
}
