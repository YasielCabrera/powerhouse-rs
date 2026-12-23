// Clint is the assistant host of TypeScript. It has no Reactor of its own and
// attaches to a running server. Here that server is Rust. No language model
// and no network take part.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { registerHooks } from "node:module";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";
import { Sprint } from "./sprint.ts";

const CLIENT = "@powerhousedao/reactor-browser/graphql-client";
/// The client of Clint. With a checkout it is Clint's own source. Without one
/// it is the published client that Clint makes, with the same settings.
async function attachment() {
  const path = "packages/clint/src/integrations/powerhouse/remote-reactor.ts";
  const file = process.env.PH_TS_SOURCE && join(process.env.PH_TS_SOURCE, path);
  if (file && existsSync(file)) {
    const own = import.meta.url;
    // The checkout can be without a build of the client.
    registerHooks({
      resolve: (name, context, next) =>
        next(name, name === CLIENT ? { ...context, parentURL: own } : context),
    });
    return (await import(pathToFileURL(resolve(file)))).attachRemoteReactor;
  }
  const { GraphQLReactorClient } = await import(CLIENT);
  return ({ url, documentModels, token }) => {
    const endpoint = new URL(url).origin + "/graphql";
    const tokenProvider = token && (() => Promise.resolve(token));
    const client = new GraphQLReactorClient({
      url: endpoint,
      documentModels,
      ...(token ? { tokenProvider } : {}),
    });
    return { endpoint, client };
  };
}

const suffix = process.platform === "win32" ? ".exe" : "";
const tool = (name) => resolve("target/debug", name + suffix);
const root = mkdtempSync(join(tmpdir(), "ph-assistant-"));
const text = async (...args) => {
  const child = promisify(execFile)(
    tool("ph-rs"),
    ["--data-dir", "data", ...args],
    { cwd: root, timeout: 60000 },
  );
  child.child.stdin.end(randomBytes(24).toString("hex") + "\n");
  return (await child).stdout;
};
const ph = async (...args) => JSON.parse(await text(...args));
let server, exited;
try {
  const attach = await attachment();
  const { account } = await ph("identity", "create", "--password-stdin");
  await ph("identity", "grant");
  const drive = await ph("drive", "create", "Reviews");
  const type = Sprint.documentModel.global.id;
  const note = await ph(
    ...["document", "create", type, "Release"],
    ...["--drive", drive.header.id],
  );
  const id = note.header.id;
  const token = (await text("access-token", "--expiry", "3600s")).trimEnd();
  const settings = join(root, "server.json");
  writeFileSync(
    settings,
    JSON.stringify({
      node: { dataDir: "data", examples: true },
      server: { port: 0 },
      authorization: {
        policy: "ADMIN_ONLY",
        admins: [account.address],
        requireAuthenticatedCaller: true,
      },
    }),
  );
  server = spawn(tool("ph-switchboard"), ["--config", settings], {
    cwd: root,
    stdio: ["ignore", "pipe", "inherit"],
  });
  exited = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  const [line] = await once(lines, "line", {
    signal: AbortSignal.timeout(60000),
  });
  const { url } = JSON.parse(line);
  // A host file names the address of a drive.
  const address = `${url}/d/${drive.header.slug}`;
  const documentModels = [Sprint];
  const { endpoint, client } = await attach({
    url: address,
    documentModels,
    token,
  });
  assert.equal(endpoint, url + "/graphql");
  const found = await client.get(id);
  assert.equal(found.header.name, "Release");
  assert.equal(found.header.documentType, type);
  const goal = Sprint.actions.setGoal({ goal: "Ship the release" });
  const edited = await client.execute(id, "main", [goal]);
  assert.equal(edited.state.global.goal, "Ship the release");
  const again = await attach({ url, documentModels, token });
  const read = await again.client.get(id);
  assert.equal(read.state.global.goal, "Ship the release");
  // Without the token, the same client reads nothing.
  const guest = await attach({ url: address, documentModels });
  await assert.rejects(guest.client.get(id));
  console.log(
    "PASS the remote client of Clint read and edited a document on a Rust server with a token",
  );
} finally {
  if (server && server.exitCode === null) {
    await requestStop(server.pid);
    await exited;
  }
  rmSync(root, { recursive: true, force: true });
}
