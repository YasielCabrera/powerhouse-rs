// What the tests of the Worker share. Each check has a process of workerd and
// a disk of its own.
import { once } from "node:events";
import {
  globSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { buildAndSignCredential } from "@renown/sdk";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { bundle, folder } from "../js/build.mjs";
import { key, start } from "../js/local.mjs";

const out = folder(true);
await bundle(
  out,
  fileURLToPath(new URL("entry.mjs", import.meta.url)),
  "test.js",
);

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
/** The address of each server for its clients. The tests use another one. */
export const PUBLIC = "https://switchboard.test";
const READ = `query ($id: String!) {
  document(identifier: $id) { document { state } }
}`;
export const rename = (name) => [
  { type: "RENAME_SPRINT", scope: "global", input: { name } },
];

/** Looks again and again, until this is true. */
export async function until(what, condition, seconds = 40) {
  const end = performance.now() + seconds * 1000;
  while (!(await condition())) {
    if (performance.now() > end)
      throw Error(`Not after ${seconds} seconds: ${what}`);
    await delay(20);
  }
}

/** A Worker that can be killed and started again on the same disk. */
export class Host {
  constructor(settings, secrets) {
    this.disk = mkdtempSync(join(tmpdir(), "ph-worker-"));
    // Several checks can run at once.
    this.file = basename(this.disk) + ".capnp";
    this.settings = {
      ...settings,
      server: { publicUrl: PUBLIC, ...settings.server },
    };
    this.secrets = secrets;
    /** Without it, the Worker has no bucket. */
    this.files = true;
    /** For each request, for example a token. */
    this.headers = {};
    this.bindings = [];
  }
  async start() {
    this.server = await start({
      data: join(this.disk, "objects"),
      files: this.files && join(this.disk, "files"),
      settings: this.settings,
      secrets: this.secrets,
      worker: "test.js",
      examples: true,
      bindings: this.bindings,
      ...(this.internet && { internet: this.internet }),
      file: this.file,
      port: this.port,
    });
  }
  /** Starts again with these packages. */
  async supply(packages) {
    const file = this.file + ".packages.json";
    writeFileSync(join(out, file), JSON.stringify(packages));
    this.bindings = [
      `(name = "TEST_PACKAGES", json = embed ${JSON.stringify(file)})`,
    ];
    await this.restart();
  }
  async restart() {
    await this.server.stop();
    await this.start();
  }
  async close() {
    await this.server?.stop();
    for (const end of ["", ".packages.json"])
      rmSync(join(out, this.file + end), { force: true });
    rmSync(this.disk, { recursive: true, force: true, maxRetries: 10 });
  }
  /** A request to the object with this name, or to the one of the settings. */
  fetch(path, { object, headers, ...init } = {}) {
    return fetch(this.server.url + path, {
      signal: AbortSignal.timeout(60_000),
      headers: {
        ...this.headers,
        ...headers,
        ...(object ? { "x-test-object": object } : {}),
      },
      ...init,
    });
  }
  async text(path) {
    return (await this.fetch(path)).text();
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
  /** The entries of this namespace on the disk. The server must not run. */
  rows(namespace) {
    const files = globSync("**/*.sqlite", { cwd: this.disk });
    return files.flatMap((file) => {
      const database = new DatabaseSync(join(this.disk, file));
      try {
        const query = `SELECT entry_key, payload FROM ph_store_kv
          WHERE namespace = ? AND payload IS NOT NULL`;
        const own = `SELECT 1 FROM sqlite_schema WHERE name = 'ph_store_kv'`;
        if (!database.prepare(own).get()) return [];
        return database.prepare(query).all(namespace);
      } finally {
        database.close();
      }
    });
  }
  async json(path, init) {
    const answer = await this.fetch(path, init);
    const text = await answer.text();
    if (answer.status !== 200) throw Error(`${path}: ${answer.status} ${text}`);
    return JSON.parse(text);
  }
  async query(query, variables = {}, { headers, ...init } = {}) {
    const answer = await this.json("/graphql", {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify({ query, variables }),
      ...init,
    });
    if (answer.errors) throw Error(JSON.stringify(answer.errors));
    return answer.data;
  }
  usage(object) {
    return this.json("/test/usage", { object });
  }
  async create({ parent, ...init } = {}) {
    const created = await this.query(CREATE, { parent }, init);
    return created.Sprint.createDocument.id;
  }
  edit(id, name, init) {
    return this.query(EDIT, { id, actions: rename(name) }, init);
  }
  /** The state of the Sprint. */
  async read(id, init) {
    const { document } = await this.query(READ, { id }, init);
    return document.document.state.global;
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

/** The ID of a new drive. */
export async function drive(host) {
  const created = await host.query(
    `mutation { createEmptyDocument(documentType: "powerhouse/reactor-drive") { id } }`,
  );
  return created.createEmptyDocument.id;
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
 * first one when `service.revoked` is true. */
export async function renown(run) {
  const [first, second] = await Promise.all([account(), account()]);
  const service = { revoked: false, first, second };
  const server = createServer((request, answer) => {
    const asked = new URL(request.url, "http://x").searchParams.get("address");
    const is = ({ address }) => address.toLowerCase() === asked?.toLowerCase();
    const found = is(second) ? second : first;
    const gone = found === first && service.revoked;
    answer.writeHead(gone ? 404 : 200, { "content-type": "application/json" });
    const { credential } = found;
    answer.end(JSON.stringify(gone ? {} : { credential }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const url = `http://127.0.0.1:${server.address().port}`;
    await run(url, first.address, await first.token(), service);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}
const failures = [];
export async function check(name, settings, run, secrets = {}) {
  const host = new Host(settings, {
    PH_RENOWN_PRIVATE_KEY: key(),
    ...secrets,
  });
  const started = performance.now();
  try {
    await host.start();
    const note = await run(host);
    const time = Math.round(performance.now() - started);
    console.log(`ok   ${name} (${time} ms)${note ? ": " + note : ""}`);
  } catch (error) {
    failures.push(name);
    const log = host.server?.log().slice(-4000);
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
