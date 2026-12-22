// Use the published SDK with an operator-selected wallet and disposable keys.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createInterface } from "node:readline";
import {
  SwitchboardClient,
  buildAndSignCredential,
  profileMessage,
  revokeMessage,
  verifyCredentialSignature,
} from "@renown/sdk";
import { requestStop } from "@powerhousedao/host-core";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";

const wallet = () => privateKeyToAccount(generatePrivateKey());
const alice = wallet(),
  bob = wallet(),
  outsider = wallet(),
  address = alice.address;
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const binding = { address, chainId: 1, appDid: keys.did };
const sign = (account = alice, chainId = 1) =>
  buildAndSignCredential({
    address: account.address,
    chainId,
    appId: keys.did,
    app: "connect",
    signTypedData: (args) => account.signTypedData(args),
  });
const grant = await sign();
const token = await keys.getBearerToken(address, { expiresIn: 300 });
const directory = mkdtempSync(join(tmpdir(), "ph-renown-"));
let server, closed, origin, sdk;
async function start(enabled = true) {
  const config = join(directory, "server.json");
  writeFileSync(
    config,
    JSON.stringify({
      node: enabled
        ? { renownDirectory: { chainId: 1, accounts: [address, bob.address] } }
        : {},
      authorization: {
        requireAuthenticatedCaller: true,
        requireAuthenticatedCallerExemptPaths: ["/graphql/renown"],
      },
    }),
  );
  server = spawn(
    "target/debug/ph-switchboard",
    [
      "--port",
      "0",
      "--host",
      "127.0.0.1",
      "--data-dir",
      directory,
      "--config",
      config,
    ],
    {
      env: {
        ...Object.fromEntries(
          Object.entries(process.env).filter(([k]) => !k.startsWith("PH_")),
        ),
        RUST_LOG: "error",
      },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  closed = once(server, "exit");
  const [line] = await Promise.race([
    once(createInterface({ input: server.stdout }), "line", {
      signal: AbortSignal.timeout(20000),
    }),
    closed.then(() => {
      throw Error("Switchboard exited");
    }),
  ]);
  origin = JSON.parse(line).url;
  sdk = new SwitchboardClient(origin + "/graphql/renown");
}
async function stop() {
  if (!server) return;
  await requestStop(server.pid);
  const timeout = setTimeout(() => server?.kill("SIGKILL"), 15000);
  try {
    assert.equal((await closed)[0], 0);
  } finally {
    clearTimeout(timeout);
    server = undefined;
  }
}
async function status() {
  const res = await fetch(origin + "/graphql/r", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: "Bearer " + token,
    },
    body: JSON.stringify({ query: "{__typename}" }),
  });
  await res.text();
  return res.status;
}
const signMessage = async (wallet, message, timestamp) => ({
  timestamp,
  signature: await wallet.signMessage({ message }),
});
try {
  await start();
  assert.equal(await status(), 401);
  await assert.rejects(sdk.issueCredential(await sign(outsider)));
  await assert.rejects(sdk.issueCredential(await sign(alice, 2)));
  await assert.rejects(
    sdk.issueCredential({
      ...grant,
      credentialSubject: { ...grant.credentialSubject, app: "changed" },
    }),
  );
  assert.equal(await status(), 401);
  const doc = await sdk.issueCredential(grant);
  assert.equal(await sdk.issueCredential(grant), doc);
  const saved = await sdk.getCredential(binding);
  assert.equal(saved.id, grant.id);
  assert(await verifyCredentialSignature(saved));
  assert.equal(await status(), 200);
  console.log(
    "PASS SDK issued, verified and used one delegation. Unlisted, cross-chain and modified proofs denied",
  );
  const who = await sdk.upsertUserProfile(
    address,
    { username: "Alice" },
    { token },
  );
  assert.equal((await sdk.getProfileByAddress(address)).username, "Alice");
  await assert.rejects(
    sdk.upsertUserProfile(bob.address, { username: "Alice" }, { token }),
  );
  const replacement = { username: "京都 🐈" };
  const now = new Date(Date.now() + 50).toISOString();
  const auth = await signMessage(
    alice,
    await profileMessage(address, replacement, now),
    now,
  );
  await assert.rejects(
    sdk.upsertUserProfile(address, { username: "unbound" }, auth),
  );
  assert.equal(await sdk.upsertUserProfile(address, replacement, auth), who);
  await assert.rejects(sdk.upsertUserProfile(address, replacement, auth));
  assert.equal(
    (await sdk.getProfileByAddress(address)).username,
    replacement.username,
  );
  console.log(
    "PASS SDK bearer and wallet profile updates, cross-account rejection and signed replay protection",
  );
  await stop();
  await start(false);
  assert.equal(await status(), 401);
  await stop();
  await start();
  assert.equal(await status(), 200);
  const expired = new Date(Date.now() - 610000).toISOString();
  await assert.rejects(
    sdk.revokeCredential(
      grant.id,
      await signMessage(alice, revokeMessage(grant.id, expired), expired),
    ),
  );
  await assert.rejects(
    sdk.revokeCredential(
      grant.id,
      await signMessage(bob, revokeMessage(grant.id, now), now),
    ),
  );
  assert.equal(await status(), 200);
  await sdk.revokeCredential(
    grant.id,
    await signMessage(alice, revokeMessage(grant.id, now), now),
  );
  assert.equal(await status(), 401);
  await stop();
  await start();
  await assert.rejects(sdk.issueCredential(grant));
  assert.equal(await sdk.getCredential(binding), undefined);
  assert.equal((await sdk.getIssuedCredentials(binding)).length, 1);
  assert.equal(await status(), 401);
  const second = await sign();
  await sdk.issueCredential(second);
  assert.equal(await status(), 200);
  await sdk.revokeCredential(second.id, { token });
  assert.equal(await status(), 401);
  assert.equal((await sdk.getIssuedCredentials(binding)).length, 2);
  console.log(
    "PASS authority disabled and restored, personal and bearer revocation, no reissue after restart, historical proof retained",
  );
} finally {
  await stop();
  rmSync(directory, { force: true, recursive: true });
}
