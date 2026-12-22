// Cross-check real SDK credentials and signed carriers in both directions.
// All keys are ephemeral. No Renown service or network access is needed.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { createInterface } from "node:readline";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/crypto";
import {
  buildAndSignCredential,
  createDelegation,
  signDelegatedAction,
  verifyAuthBearerToken,
  verifyCredentialSignature,
  verifyDelegation,
} from "@renown/sdk";
import { toTransportAction } from "@powerhousedao/shared/document-model";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";

const createKey = () =>
  new RenownCryptoBuilder()
    .withSubtleCrypto(crypto.subtle)
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
const [session, delegate, host] = await Promise.all([
  createKey(),
  createKey(),
  createKey(),
]);
const wallet = privateKeyToAccount(generatePrivateKey());
const user = { address: wallet.address, chainId: 1, networkId: "eip155" };
const credentialFor = (appId) =>
  buildAndSignCredential({
    signTypedData: (args) => wallet.signTypedData(args),
    address: user.address,
    chainId: user.chainId,
    app: "Code-first app",
    appId,
  });
const credential = await credentialFor(session.did);
assert(await verifyCredentialSignature(credential));
const environment = host.did;
const scope = { ops: ["PUBLISH_WORKFLOW"], res: "sample/workflow:123" };
const statement = await createDelegation({
  issuer: session.issuer,
  credential,
  delegate: delegate.did,
  environment,
  scope,
});
const timestampUtcMs = new Date().toISOString();
const action = await signDelegatedAction({
  action: {
    id: "01890000-0000-7000-8000-000000000001",
    type: "PUBLISH_WORKFLOW",
    timestampUtcMs,
    input: { publishedAt: timestampUtcMs },
    scope: "global",
  },
  target: { documentId: "sample", branch: "main" },
  crypto: delegate,
  appName: "Delegate",
  user,
  statement,
});
const child = spawn(
  "cargo",
  [
    "run",
    "--quiet",
    "--locked",
    "-p",
    "ph-identity",
    "--example",
    "identity-contract",
  ],
  {
    cwd: new URL("../", import.meta.url),
    stdio: ["pipe", "pipe", "inherit"],
  },
);
const exit = once(child, "close");
const output = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
async function read() {
  const { done, value } = await output.next();
  assert(!done, "Rust verifier exited before completing the Renown challenge");
  return JSON.parse(value);
}
try {
  const hello = await read();
  assert.equal(hello.jwk.kty, "EC");
  assert.equal(hello.jwk.crv, "P-256");
  const rustCredential = await credentialFor(hello.did);
  const bearer =
    "Bearer " +
    (await session.getBearerToken(user.address, {
      expiresIn: 300,
      aud: "reactor",
    }));
  const undated = "Bearer " + (await session.getBearerToken(user.address));
  const challenge = {
    now: Math.floor(Date.now() / 1000),
    bearer,
    undated,
    environment,
    action,
  };
  child.stdin.end(
    JSON.stringify({
      ...challenge,
      credential,
      rustCredential,
      transported: toTransportAction(action),
    }),
  );
  const response = await read();
  const [status] = await exit;
  assert.equal(status, 0);

  const verified = await verifyAuthBearerToken(
    response.token.slice("Bearer ".length),
    { audience: "reactor" },
  );
  assert.equal(verified.issuer, hello.did);
  assert.deepEqual(verified.verifiableCredential.credentialSubject, {
    ...user,
    id: hello.did,
  });
  const result = await verifyDelegation(response.statement, {
    user,
    key: delegate.did,
    signedAt: challenge.now,
    actionType: "PUBLISH_WORKFLOW",
  });
  assert.equal(result.ok, true, result.reason);
  assert.equal(result.claims.iss, hello.did);
  assert.deepEqual(result.claims.scp, scope);
  assert.equal(result.claims.env, environment);
  if (process.argv.includes("--write-fixture")) {
    const fixture = new URL(
      "../crates/ph-identity/tests/fixtures/renown.json",
      import.meta.url,
    );
    await writeFile(fixture, JSON.stringify(challenge, null, 2) + "\n");
  }
  console.log(
    "PASS Renown SDK ↔ Rust bearer, issuer credential, delegated action and signed statement.",
  );
} finally {
  if (child.exitCode === null) child.kill();
}
