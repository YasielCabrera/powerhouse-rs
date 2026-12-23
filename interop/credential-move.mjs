// Move a credential of the TypeScript SDK from a server that hosts its own
// credentials (RENOWN_SOURCE=self) to the directory of a Rust server.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import {
  RENOWN_READ_MODEL_SUBGRAPH,
  SwitchboardClient,
  buildAndSignCredential,
  createLocalCredentialVerifier,
} from "@renown/sdk";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { requestStop } from "@powerhousedao/host-core";
import { AuthService } from "@powerhousedao/reactor-api";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";

const wallet = privateKeyToAccount(generatePrivateKey());
const { address } = wallet;
const app = () =>
  new RenownCryptoBuilder().withKeyPairStorage(new MemoryKeyStorage()).build();
const [kept, revoked] = await Promise.all([app(), app()]);

// The read model of the Renown package, as the subgraph of the old server.
const rows = [];
function query({ query, variables: { input } }) {
  if (/renown_issueCredential/.test(query)) {
    const { proof } = input;
    rows.push({
      documentId: String(rows.length),
      credentialId: input.id,
      context: input.context ?? input["@context"],
      type: input.type,
      issuerId: input.issuer.id,
      issuerEthereumAddress: input.issuer.ethereumAddress,
      issuanceDate: input.issuanceDate,
      expirationDate: input.expirationDate,
      credentialSubjectId: input.credentialSubject.id,
      credentialSubjectApp: input.credentialSubject.app,
      credentialSchemaId: input.credentialSchema.id,
      credentialSchemaType: input.credentialSchema.type,
      proofVerificationMethod: proof.verificationMethod,
      proofEthereumAddress: proof.ethereumAddress,
      proofCreated: proof.created,
      proofPurpose: proof.proofPurpose,
      proofType: proof.type,
      proofValue: proof.proofValue,
      proofEip712Domain: JSON.stringify(proof.eip712.domain),
      proofEip712PrimaryType: proof.eip712.primaryType,
      revoked: false,
    });
    return { renown_issueCredential: String(rows.length - 1) };
  }
  assert.match(query, /renownCredentials/);
  return {
    renownCredentials: rows.filter(
      (row) =>
        row.credentialSubjectId === input.did &&
        row.issuerEthereumAddress.toLowerCase() === input.ethAddress &&
        (input.includeRevoked || !row.revoked),
    ),
  };
}
const old = createServer(async (req, res) => {
  let body = "";
  for await (const chunk of req) body += chunk;
  res.setHeader("content-type", "application/json");
  res.end(JSON.stringify({ data: query(JSON.parse(body)) }));
}).listen(0, "127.0.0.1");
await once(old, "listening");
const from = new SwitchboardClient(
  `http://127.0.0.1:${old.address().port}/graphql/${RENOWN_READ_MODEL_SUBGRAPH}`,
);
const auth = new AuthService({
  enabled: true,
  admins: [address],
  credentialVerificationCacheTtlMs: 0,
  verifyCredential: createLocalCredentialVerifier(async (text, variables) =>
    query({ query: text, variables }),
  ),
});

const folder = mkdtempSync(join(tmpdir(), "ph-credential-move-"));
function start(environment) {
  const env = Object.entries(process.env).filter(([k]) => !k.startsWith("PH_"));
  const server = spawn(
    "target/debug/ph-switchboard",
    ["--config", join(folder, "server.json")],
    {
      env: { ...Object.fromEntries(env), RUST_LOG: "error", ...environment },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  return { server, closed: once(server, "close") };
}
function configure(node) {
  const settings = {
    node: { dataDir: "data", ...node },
    server: { host: "127.0.0.1", port: 0 },
    authorization: {
      policy: "ADMIN_ONLY",
      admins: [address],
      requireAuthenticatedCaller: true,
      requireAuthenticatedCallerExemptPaths: ["/graphql/renown"],
    },
  };
  writeFileSync(join(folder, "server.json"), JSON.stringify(settings));
}
let running;
try {
  for (const keys of [kept, revoked])
    await from.issueCredential(
      await buildAndSignCredential({
        address,
        chainId: 1,
        app: "connect",
        appId: keys.did,
        signTypedData: (args) => wallet.signTypedData(args),
      }),
    );
  rows[1].revoked = true;
  const tokens = await Promise.all(
    [kept, revoked].map((keys) =>
      keys.getBearerToken(address, { expiresIn: 3600 }),
    ),
  );
  const accepted = async (token) =>
    !((await auth.verifyBearer(`Bearer ${token}`)) instanceof Response);
  assert.deepEqual(await Promise.all(tokens.map(accepted)), [true, false]);

  // Without the accounts, the server names the setting that it needs.
  configure({});
  const refused = start({ RENOWN_SOURCE: "self" });
  let reason = "";
  refused.server.stderr.on("data", (part) => (reason += part));
  assert.notEqual((await refused.closed)[0], 0);
  assert.match(reason, /node\.renownDirectory/);

  configure({ renownDirectory: { chainId: 1, accounts: [address] } });
  running = start({ RENOWN_SOURCE: "self" });
  running.server.stderr.pipe(process.stderr);
  const line = await Promise.race([
    once(createInterface({ input: running.server.stdout }), "line"),
    running.closed.then(() => Promise.reject(Error("the server exited"))),
  ]);
  const { url } = JSON.parse(line[0]);
  const status = async (token) => {
    const response = await fetch(url + "/graphql/r", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer " + token,
      },
      body: JSON.stringify({ query: "{__typename}" }),
    });
    await response.text();
    return response.status;
  };
  assert.deepEqual(await Promise.all(tokens.map(status)), [401, 401]);
  // The steps of docs/operations.md.
  const to = new SwitchboardClient(url + "/graphql/renown");
  for (const { did } of [kept, revoked]) {
    const credential = await from.getCredential({
      address,
      chainId: 1,
      appDid: did,
    });
    if (credential) await to.issueCredential(credential);
  }
  assert.deepEqual(await Promise.all(tokens.map(status)), [200, 401]);
  const [moved] = await to.getIssuedCredentials({
    address,
    chainId: 1,
    appDid: kept.did,
  });
  assert.equal(moved.id, rows[0].credentialId);
  console.log(
    "PASS a credential of a TypeScript server signs in to a Rust server, and a revoked one stays behind",
  );
} finally {
  if (running?.server.exitCode === null) {
    await requestStop(running.server.pid);
    const timer = setTimeout(() => running.server.kill("SIGKILL"), 15000);
    await running.closed;
    clearTimeout(timer);
  }
  old.close();
  old.closeAllConnections();
  rmSync(folder, { recursive: true, force: true });
}
// The analytics of reactor-api keep timers open.
process.exit(process.exitCode ?? 0);
