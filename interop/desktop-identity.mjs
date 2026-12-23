import assert from "node:assert/strict";
import { cp, mkdtemp, readFile, rm, writeFile, stat } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { verifyCredentialSignature } from "@renown/sdk";

const root = process.env.PH_TS_SOURCE;
assert(root, "set PH_TS_SOURCE to a Powerhouse TypeScript checkout");
const dir = await mkdtemp(resolve("target/desktop-identity-"));
const ph = resolve("target/debug/ph-rs");
const secret = randomUUID() + " Æ";
function command(data, ...args) {
  const password = args.at(-1) === "--password-stdin";
  const child = spawnSync(ph, ["--data-dir", data, ...args], {
    cwd: dir,
    encoding: "utf8",
    input: password ? secret + "\n" : "",
    timeout: 40000,
  });
  if (child.status !== 0)
    throw Error(child.stderr || "identity command failed");
  return JSON.parse(child.stdout);
}
const run = (...args) => command("rust", "identity", ...args);
try {
  const source = join(dir, "local-key.ts");
  await cp(join(root, "packages/desktop/src/local-key.ts"), source);
  const ts = await import(pathToFileURL(source));
  const wallet = run("create", "--password-stdin");
  const address = wallet.account.address;
  const appDid = wallet.account.appKey;
  const key = join(dir, "rust/wallet.json");
  const keep = join(dir, ".credentials.json");
  assert.equal(wallet.mode, "wallet");
  assert.equal((await stat(key)).mode & 0o077, 0);
  assert.throws(() => run("create", "--password-stdin"), /already exists/);
  assert.equal(ts.readKeystore(key).address, address.slice(2));
  const grant = await ts.signDelegation({
    keyPath: key,
    password: secret,
    credentialsPath: keep,
    chainId: 1,
    appName: "TS Desktop",
    appDid,
  });
  assert.equal(grant.address.toLowerCase(), address);
  assert(await verifyCredentialSignature(grant.credential));
  const proof = run("credential");
  assert(await verifyCredentialSignature(proof));
  assert.equal(proof.credentialSubject.id, appDid);
  console.log(
    "PASS  TS desktop opens a Rust V3 wallet and verifies the Rust app delegation",
  );
  const vc = join(dir, "proof.json");
  await writeFile(vc, JSON.stringify(grant.credential));
  const local = command("rust", "logout");
  assert.equal(local.mode, "device");
  assert.equal(local.account.appKey, appDid);
  assert.notEqual(local.account.address, address);
  assert.equal(run("bind", vc).account.address.toLowerCase(), address);
  assert.throws(
    () => command("other", "identity", "bind", vc),
    /another app key/,
  );
  const { granted } = command("server", "identity", "grant", vc);
  assert.equal(granted.address.toLowerCase(), address);
  assert.equal(
    command("server", "identity", "revoke", address, appDid).revoked,
    1,
  );
  const record = JSON.parse(await readFile(vc));
  record.credentialSubject.app = "Refused edit";
  await writeFile(vc, JSON.stringify(record));
  assert.throws(() => run("bind", vc));
  assert.equal(run("status").account.address.toLowerCase(), address);
  console.log(
    "PASS  TS-issued login, independent server enrollment and revocation, wrong DID and altered credential refusal",
  );
  command("rust", "logout");
  const second = join(dir, "desktop.json");
  const secondAddress = await ts.createKeyFile(second, secret);
  const rust = run("login", "--wallet", second, "--password-stdin");
  assert.equal(rust.account.address, secondAddress.toLowerCase());
  run("credential", "--keep", keep);
  const map = JSON.parse(await readFile(keep, "utf8"));
  assert.equal(Object.keys(map).length, 2);
  assert(
    await verifyCredentialSignature(
      map[secondAddress.toLowerCase() + "|1|" + appDid],
    ),
  );
  console.log(
    "PASS  Rust opens a TS V3 wallet and merges a new delegation into the desktop credential keep",
  );
} finally {
  await rm(dir, { recursive: true, force: true });
}
