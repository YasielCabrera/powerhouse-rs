// End-to-end session and historical verification through two independent
// Renown authority transports. The wallet, app key and HTTP service are local.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { WebSocket } from "ws";
import { buildAndSignCredential } from "@renown/sdk";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { startServer } from "./server.ts";
import { Sprint } from "./sprint.ts";
import { rust } from "./mesh-peer.mjs";

const wallet = privateKeyToAccount(generatePrivateKey());
const address = wallet.address;
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const credential = await buildAndSignCredential({
  signTypedData: (args) => wallet.signTypedData(args),
  address,
  chainId: 1,
  app: "Member",
  appId: keys.did,
});
const p = credential.proof;
const row = {
  documentId: "profile",
  credentialId: credential.id,
  context: credential["@context"],
  type: credential.type,
  issuerId: credential.issuer.id,
  issuerEthereumAddress: credential.issuer.ethereumAddress,
  credentialSubjectId: credential.credentialSubject.id,
  credentialSubjectApp: credential.credentialSubject.app,
  credentialSchemaId: credential.credentialSchema.id,
  credentialSchemaType: credential.credentialSchema.type,
  issuanceDate: credential.issuanceDate,
  expirationDate: credential.expirationDate,
  proofVerificationMethod: p.verificationMethod,
  proofEthereumAddress: p.ethereumAddress,
  proofType: p.type,
  proofPurpose: p.proofPurpose,
  proofValue: p.proofValue,
  proofCreated: p.created,
  proofEip712Domain: JSON.stringify(p.eip712.domain),
  proofEip712PrimaryType: "VerifiableCredential",
};
let revoked = false;
let mode = "normal";
const requests = [];
const gate = createServer(async (req, res) => {
  try {
    const url = new URL(req.url, "http://localhost");
    assert.equal(req.headers.authorization, undefined);
    const rest = req.method === "GET";
    let issued = false;
    if (rest) {
      assert.equal(url.pathname, "/api/auth/credential");
      assert.equal(
        url.searchParams.get("address").toLowerCase(),
        address.toLowerCase(),
      );
      assert.equal(url.searchParams.get("chainId"), "1");
      for (const name of ["appId", "connectId"])
        assert.equal(url.searchParams.get(name), keys.did);
    } else {
      assert.equal(url.pathname, "/graphql/renown");
      let body = "";
      for await (const chunk of req) body += chunk;
      const {
        query,
        variables: { input },
      } = JSON.parse(body);
      assert.match(query, /renownCredentials/);
      assert.equal(input.did, keys.did);
      assert.equal(input.ethAddress, address.toLowerCase());
      assert.equal(input.driveId, "renown-" + address.toLowerCase());
      issued = input.includeRevoked;
    }
    requests.push({ issued, rest });
    res.writeHead(mode === "outage" ? 503 : 200, {
      "content-type": "application/json",
    });
    const invalid = mode === "invalid";
    const doc = invalid
      ? { ...credential, proof: { ...p, proofValue: "invalid" } }
      : credential;
    res.end(
      JSON.stringify(
        rest
          ? { credential: revoked ? null : doc }
          : {
              data: {
                renownCredentials: [
                  {
                    ...row,
                    revoked,
                    ...(invalid ? { proofValue: "invalid" } : {}),
                  },
                ],
              },
            },
      ),
    );
  } catch (e) {
    console.error(e);
    res.writeHead(500);
    res.end();
  }
});
gate.listen(0, "127.0.0.1");
await once(gate, "listening");
try {
  for (const source of ["rest", "switchboard"]) {
    const endpoint =
      "http://127.0.0.1:" +
      gate.address().port +
      (source === "rest" ? "" : "/graphql/renown");
    const host = await rust("--renown-" + source + "=" + endpoint);
    const token = await keys.getBearerToken(address, { expiresIn: 300 });
    const authorization = "Bearer " + token;
    const query = (header = authorization) =>
      fetch(host.url, {
        method: "POST",
        headers: { "Content-Type": "application/json", authorization: header },
        body: JSON.stringify({ query: "{documentModels{items{id}}}" }),
        signal: AbortSignal.timeout(6000),
      });
    const invalidate = () =>
      host.call("invalidate", { address, chain: 1, app: keys.did });
    let socket, hub;
    try {
      requests.length = 0;
      mode = "normal";
      revoked = false;
      assert.equal((await query("Bearer broken")).status, 401);
      assert.equal(requests.length, 0);
      const calls = await Promise.all(Array.from({ length: 8 }, () => query()));
      for (const response of calls) {
        assert.equal(response.status, 200);
        assert.ok((await response.json()).data.documentModels.items.length > 0);
      }
      assert.deepEqual(requests, [{ rest: source === "rest", issued: false }]);
      console.log(
        "PASS ",
        source,
        "· eight valid SDK bearers share one verified authority lookup, a malformed carrier sends nothing",
      );
      // A local grant cannot override the configured external authority.
      await host.call("enroll", { credential });
      // Nobody can say during an outage that the bearer is wrong.
      for (const [state, status] of [
        ["outage", 503],
        ["invalid", 401],
      ]) {
        mode = state;
        await invalidate();
        assert.equal((await query()).status, status);
      }
      mode = "normal";
      await invalidate();
      assert.equal((await query()).status, 200);
      socket = new WebSocket(
        host.url.replace(/^http/, "ws") + "/subscriptions",
        "graphql-transport-ws",
      );
      await once(socket, "open", { signal: AbortSignal.timeout(5000) });
      socket.send(
        JSON.stringify({ type: "connection_init", payload: { authorization } }),
      );
      const [msg] = await once(socket, "message", {
        signal: AbortSignal.timeout(5000),
      });
      assert.equal(JSON.parse(msg.toString()).type, "connection_ack");
      let file;
      if (source === "switchboard") {
        hub = await startServer([], undefined, {
          keys,
          address,
          token: async () => token,
          trusted: { key: host.did, address: host.address },
        });
        file = (await hub.create("lab/sprint")).header.id;
        await (
          await hub.write.execute(file, "main", [
            Sprint.actions.setGoal({ goal: "Before revocation" }),
          ])
        ).readable;
      }
      const closed = once(socket, "close", {
        signal: AbortSignal.timeout(5000),
      });
      revoked = true;
      assert.equal(await invalidate(), 1);
      assert.equal((await query()).status, 401);
      const [code, reason] = await closed;
      assert.equal(code, 4403);
      assert.equal(reason.toString(), "credential-revoked");
      console.log(
        "PASS ",
        source,
        "· outages, invalid wallet proofs and revoked grants remain denied even with a local grant",
      );
      if (hub) {
        const report = await host.call("sync", {
          peer: {
            id: "past",
            url: hub.url,
            drive: hub.driveId,
            authenticated: true,
          },
        });
        assert.equal(report.deadLetters, 0);
        assert.equal((await host.get(file)).state.goal, "Before revocation");
        assert.equal(requests.filter((r) => r.issued).length, 1);
        assert.equal((await query()).status, 401);
        console.log(
          "PASS  Historical proof lets a strict Rust receiver replay an earlier TS edit without restoring a revoked login",
        );
      }
    } finally {
      socket?.terminate();
      await hub?.close();
      await host.close();
    }
  }
} finally {
  gate.closeAllConnections();
  gate.close();
}
