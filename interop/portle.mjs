// Run the official Portle plugin on the Rust server. It publishes nothing: the
// host is not enrolled, and stubs take the place of its two binaries.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { basename, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";

const run = promisify(execFile);
const source = resolve(process.env.PH_TS_SOURCE, "packages/portle/src");
const { evaluateGate } = await import(pathToFileURL(join(source, "gate.ts")));
const ph = resolve("target/debug/ph-rs");
const server = resolve("target/debug/ph-switchboard");
const name = "@powerhousedao/portle";
const base = resolve("target/verification");
await mkdir(base, { recursive: true });
const root = await mkdtemp(join(base, "portle-"));
const file = (path) => join(root, path);
const stubs = {
  PORTLE_FRPC_BIN: file("frpc-stub"),
  PORTLE_CADDY_BIN: file("caddy-stub"),
};
const env = Object.fromEntries(
  Object.entries(process.env).filter(([k]) =>
    /^(PATH|SystemRoot|TMPDIR|TEMP|TMP|LD_LIBRARY_PATH|DYLD_LIBRARY_PATH)$/i.test(
      k,
    ),
  ),
);
const readiness = `{portleReadiness {
  publishable
  checks {id ok detail fix}
  warnings {id ok detail fix}
  me {address isAdmin}
}}`;

/** The output of the command line tool with the data of the client or of a server. */
async function text(data, ...args) {
  const child = run(ph, ["--data-dir", file(data), ...args], {
    cwd: root,
    env,
    timeout: 30000,
  });
  child.child.stdin.end(randomBytes(24).toString("hex") + "\n");
  return (await child).stdout;
}
const tool = async (...args) => JSON.parse(await text(...args));
async function withServer(settings, use) {
  const child = spawn(server, ["--config", settings], {
    cwd: root,
    env: { ...env, ...stubs },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const exited = once(child, "exit");
  const lines = createInterface({ input: child.stdout });
  const timer = setTimeout(() => child.kill("SIGKILL"), 60000);
  try {
    const first = await lines[Symbol.asyncIterator]().next();
    assert(!first.done, "Switchboard did not start");
    const { url } = JSON.parse(first.value);
    await use(async (query, authorization) => {
      const response = await fetch(url + "/graphql", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...(authorization ? { authorization } : {}),
        },
        body: JSON.stringify({ query }),
        signal: AbortSignal.timeout(20000),
      });
      return { status: response.status, ...(await response.json()) };
    });
    await requestStop(child.pid);
    const [code] = await exited;
    assert.equal(code, 0, "shutdown failed");
  } finally {
    clearTimeout(timer);
    lines.close();
    if (child.exitCode === null) child.kill("SIGKILL");
  }
}
/** The answer of TypeScript for a host with these facts. */
const expected = (facts, address) => {
  const { publishable, checks, warnings } = evaluateGate(facts, { address });
  const list = (items) =>
    items.map(({ id, ok, detail, fix = null }) => ({ id, ok, detail, fix }));
  return {
    publishable,
    checks: list(checks),
    warnings: list(warnings),
    me: { address: address ?? null, isAdmin: facts.admins.includes(address) },
  };
};

try {
  for (const stub of Object.values(stubs)) await writeFile(stub, "stub\n");
  await run(
    ph,
    [
      "package",
      "import",
      join(source, "switchboard.ts"),
      file("package"),
    ].concat("--name", name, "--no-models", "--plugin", "default"),
    { timeout: 30000 },
  );
  const { account } = await tool(
    "client",
    "identity",
    "create",
    "--password-stdin",
  );
  const proof = await tool("client", "identity", "credential");
  await writeFile(file("client.json"), JSON.stringify(proof), { mode: 0o600 });
  const token = "Bearer " + (await text("client", "access-token")).trimEnd();
  const settings = async (id, authorization) => {
    await tool(id, "identity", "grant", file("client.json"));
    await writeFile(
      file(id + ".json"),
      JSON.stringify({
        node: {
          dataDir: id,
          packages: ["package/powerhouse.json"],
        },
        server: { port: 0 },
        extensionEnvironment: { [name]: Object.keys(stubs) },
        authorization,
      }),
    );
    return file(id + ".json");
  };

  const open = await settings("open", { policy: "OPEN" });
  await withServer(open, async (ask) => {
    const facts = {
      policy: "OPEN",
      admins: [],
      defaultProtection: true,
      identityResolved: true,
      requireAuthenticatedCaller: false,
    };
    const anyone = await ask(readiness);
    assert.deepEqual(anyone.errors, undefined);
    assert.deepEqual(anyone.data.portleReadiness, expected(facts));
    const status = await ask("{portleStatus {enrolled}}", token);
    assert.equal(status.errors[0].extensions.code, "FORBIDDEN");
    assert.match(status.errors[0].message, /disabled while the host's/);
  });
  console.log("PASS  Portle judges an OPEN host as in TypeScript");

  const address = account.address.toLowerCase();
  const locked = await settings("locked", {
    policy: "ADMIN_ONLY",
    admins: [address],
    requireAuthenticatedCaller: true,
  });
  const check = await run(server, ["--config", locked, "--check"], {
    cwd: root,
    env: { ...env, ...stubs },
    timeout: 60000,
  });
  const { plugins, subgraphs } = JSON.parse(check.stdout);
  assert(plugins.includes("portle") && subgraphs.includes("portle"));
  await withServer(locked, async (ask) => {
    const facts = {
      policy: "ADMIN_ONLY",
      admins: [address],
      defaultProtection: true,
      identityResolved: true,
      requireAuthenticatedCaller: true,
    };
    const anonymous = await ask(readiness);
    assert.equal(anonymous.status, 401);
    const admin = await ask(readiness, token);
    assert.deepEqual(admin.errors, undefined);
    const report = admin.data.portleReadiness;
    assert.equal(report.me.address?.toLowerCase(), address);
    report.me.address = address;
    assert.deepEqual(report, expected(facts, address));
    assert.equal(report.publishable, true);

    const { errors, data } = await ask(
      "{portleStatus {enrolled stateDir urls binaries {frpc caddy} tunnel {state}}}",
      token,
    );
    assert.deepEqual(errors, undefined);
    const { stateDir, ...status } = data.portleStatus;
    // The project of the server, not the folder of the package.
    assert.equal(basename(resolve(stateDir, "../..")), basename(root));
    assert.deepEqual(status, {
      enrolled: false,
      urls: [],
      binaries: {
        frpc: stubs.PORTLE_FRPC_BIN,
        caddy: stubs.PORTLE_CADDY_BIN,
      },
      tunnel: { state: "down" },
    });
  });
  console.log(
    "PASS  Portle passes --check, refuses an anonymous caller and answers the administrator of an ADMIN_ONLY host",
  );
} finally {
  await rm(root, { recursive: true, force: true });
}
