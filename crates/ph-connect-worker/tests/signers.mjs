// Several people work on protected documents, each in a browser of their own. A
// grant names a person, so every worker must learn which account stands behind
// the key of an edit. The Rust server is the reference for each state.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { privateKeyToAccount, generatePrivateKey } from "viem/accounts";
import { buildAndSignCredential } from "@renown/sdk";
import { hashDocumentStateForScope } from "document-model";
import { rust, until } from "../../../interop/mesh-peer.mjs";
import { launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";

const account = () => privateKeyToAccount(generatePrivateKey());
const owner = account();
const alice = account();
const bob = account();
const sign = (wallet, appId) =>
  buildAndSignCredential({
    signTypedData: (args) => wallet.signTypedData(args),
    address: wallet.address,
    chainId: 1,
    app: "Browser tests",
    appId,
  });
// The credential as a Renown Switchboard serves it.
const row = (credential, revoked) => ({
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
  proofVerificationMethod: credential.proof.verificationMethod,
  proofEthereumAddress: credential.proof.ethereumAddress,
  proofType: credential.proof.type,
  proofPurpose: credential.proof.proofPurpose,
  proofValue: credential.proof.proofValue,
  proofCreated: credential.proof.created,
  proofEip712Domain: JSON.stringify(credential.proof.eip712.domain),
  proofEip712PrimaryType: "VerifiableCredential",
  revoked,
});
// By application key.
const issued = new Map();
const revoked = new Set();
// What only the browsers see: keys without an answer, and without a proof.
const down = new Set();
const unknown = new Set();
let peer, browser;
const body = async (req) => {
  const parts = [];
  for await (const part of req) parts.push(part);
  return Buffer.concat(parts);
};
const server = createServer(async (req, res) => {
  try {
    if (["/graphql/renown", "/graphql/server"].includes(req.url)) {
      const browser = req.url === "/graphql/renown";
      const { input } = JSON.parse(await body(req)).variables;
      const credential = issued.get(input.did);
      const known =
        !(browser && unknown.has(input.did)) &&
        credential?.issuer.ethereumAddress.toLowerCase() ===
          input.ethAddress.toLowerCase() &&
        (input.includeRevoked || !revoked.has(input.did));
      res.writeHead(browser && down.has(input.did) ? 503 : 200, {
        "content-type": "application/json",
      });
      const renownCredentials = known
        ? [row(credential, revoked.has(input.did))]
        : [];
      return res.end(JSON.stringify({ data: { renownCredentials } }));
    }
    if (req.url === "/graphql/r") {
      const answer = await fetch(peer.url, {
        method: "POST",
        body: await body(req),
        headers: {
          "content-type": "application/json",
          authorization: req.headers.authorization ?? "",
        },
      });
      res.writeHead(answer.status, { "content-type": "application/json" });
      return res.end(await answer.text());
    }
    serveFixtures(req, res);
  } catch (error) {
    console.error(error.message, error.cause?.code);
    res.writeHead(500);
    res.end();
  }
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
const origin = "http://127.0.0.1:" + server.address().port;
let drive;

// One browser of a person, with an application key of its own.
async function member(wallet, more = "") {
  const namespace = "team-" + randomUUID();
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(9000);
  page.on("pageerror", (error) => console.error(error.message));
  if (process.env.PH_DEBUG_BROWSER)
    page.on("console", (msg) => console.log(msg.text().slice(0, 400)));
  const open = async (more) => {
    await page.goto(origin);
    await page.waitForFunction(() => typeof boot === "function");
    await page.evaluate(
      ([namespace, more]) =>
        boot(namespace, true, 4, "sprint", undefined, more),
      [namespace, more],
    );
    return page.evaluate(() => session.admin("info"));
  };
  const user = { address: wallet.address, networkId: "eip155", chainId: 1 };
  const login = async () => {
    await page.evaluate((user) => session.identity(user), user);
    await page.waitForFunction(() => reloads.length);
    assert.equal(await page.evaluate(() => reloads[0]), "identity changed");
  };
  const { key } = await open(more);
  issued.set(key, await sign(wallet, key));
  await login();
  await page.evaluate(
    ({ drive, url }) =>
      session.sync(
        "add",
        "team",
        "drive.main." + drive,
        { type: "graphql", parameters: { url } },
        { branch: "main", scope: [], documentId: [] },
      ),
    { drive, url: origin + "/graphql/r" },
  );
  return {
    key,
    page,
    sync: () => page.evaluate(() => session.sync("exchange", "team")),
    edit: (id, goal) =>
      page.evaluate(
        async ({ goal, id }) => {
          const action = Sprint.actions.setGoal({ goal });
          const job = await client.write.execute(id, "main", [action]);
          return (await job.readable).job.result.allApplied;
        },
        { goal, id },
      ),
    goal: (id) =>
      page.evaluate(
        async (id) => (await client.read.get(id)).state.global.goal,
        id,
      ),
    // What the next version or a new day of the browser finds.
    async restart(more = "") {
      await page.evaluate(async () => {
        port.postMessage({ k: "test-stop" });
        await new Promise((resolve) => setTimeout(resolve, 500));
      });
      await open(more);
      await login();
    },
    close: () => context.close(),
  };
}
async function same(member, id) {
  const document = await member.page.evaluate((id) => client.read.get(id), id);
  const { state, hash } = await peer.get(id);
  assert.deepEqual(document.state.global, state);
  assert.equal(hashDocumentStateForScope(document), hash);
}
const grant = (id, principal, can, limits = {}) => ({
  id,
  description: id,
  effect: "allow",
  principal,
  capability: { can, ...limits },
});
const setsGoal = { scope: "global", operation: ["SET_GOAL"] };
async function protect(name, principal) {
  const id = await peer.call("file", { id: drive, type: "lab/sprint", name });
  await peer.apply(id, "SET_GOAL", { goal: "Start" });
  const operator = {
    match: { eq: [{ attr: "subject.key" }, { lit: peer.did }] },
  };
  const input = {
    version: 1,
    grants: [
      grant("owner", { address: owner.address }, "read"),
      grant("operator", operator, "execute"),
      grant("reader", { address: alice.address }, "read"),
      grant("team-reads", principal, "read"),
      grant("team-edits", principal, "execute", setsGoal),
    ],
  };
  await peer.call("auth", { id, kind: "INITIALIZE_AUTH", input });
  return id;
}

try {
  browser = await launch();
  peer = await rust(
    {
      address: owner.address,
      proofs: async ({ owner: key }) => [await sign(owner, key)],
    },
    `--renown-switchboard=${origin}/graphql/server`,
  );
  drive = await peer.create("powerhouse/reactor-drive", "Team");
  const team = await peer.call("file", {
    id: drive,
    type: "powerhouse/reactor-group",
    name: "Reviewers",
  });
  await peer.apply(team, "ADD_MEMBER", { address: bob.address });
  const personal = await protect("Personal", { address: bob.address });
  const shared = await protect("Shared", { group: team });
  const late = await protect("Late", { address: bob.address });
  const free = ["Open", "Notes"].map((name) =>
    peer.call("file", { id: drive, type: "lab/sprint", name }),
  );
  const [open, notes] = await Promise.all(free);

  const a = await member(alice);
  const old = await member(alice, "&unasked");
  const b = await member(bob);
  const b2 = await member(bob);
  const everyone = [a, old, b, b2];
  for (const member of everyone) await member.sync();
  for (const [id, by] of [
    [personal, "an address"],
    [shared, "a group"],
  ]) {
    assert.equal(await b.edit(id, "First key"), true);
    await b.sync();
    assert.equal((await peer.get(id)).state.goal, "First key");
    await a.sync();
    await same(a, id);
    assert.equal(await a.goal(id), "First key");
    await b2.sync();
    assert.equal(await b2.edit(id, "Second key"), true);
    await b2.sync();
    for (const member of [a, b]) {
      await member.sync();
      await same(member, id);
      assert.equal(await member.goal(id), "Second key");
    }
    console.log(
      "PASS a browser applies the edits of two keys of another person under a grant for " +
        by,
    );
  }

  // As every release before this one, which knew only its own credential.
  await old.sync();
  assert.equal(await old.goal(personal), "Start");
  await old.restart();
  for (const id of [personal, shared])
    await until(() => same(old, id), "the state after the update");
  console.log(
    "PASS an update applies the edits that an earlier release denied",
  );

  // The service hears of this key only after its first edit. The browser of
  // `b` stays open until the end of the test.
  const slow = await member(bob);
  await slow.sync();
  unknown.add(slow.key);
  assert.equal(await slow.edit(late, "Long before the proof"), true);
  await slow.sync();
  await b.sync();
  assert.equal(await b.goal(late), "Start");
  unknown.delete(slow.key);

  // A new application key, and the service does not answer.
  const b3 = await member(bob);
  await b3.sync();
  down.add(b3.key);
  assert.equal(await b3.edit(personal, "During an outage"), true);
  assert.equal(await b3.edit(open, "For everyone"), true);
  await b3.sync();
  assert.equal(await a.edit(notes, "From here"), true);
  assert.equal((await a.sync()).deadLetters, 0);
  assert.equal(await a.goal(personal), "Second key");
  // The rest of the drive goes on, in both directions.
  assert.equal(await a.goal(open), "For everyone");
  assert.equal((await peer.get(notes)).state.goal, "From here");
  down.clear();
  await until(() => same(a, personal), "the edit after the outage", 60_000);
  assert.equal(await a.goal(personal), "During an outage");
  console.log(
    "PASS only the edit waits while nobody can tell who signed it, and the rest of the drive goes on",
  );

  // The same with a browser that starts again after the proof came.
  const b4 = await member(bob);
  await b4.sync();
  unknown.add(b4.key);
  assert.equal(await b4.edit(personal, "Before the proof"), true);
  await b4.sync();
  await a.sync();
  assert.equal(await a.goal(personal), "During an outage");
  unknown.clear();
  await a.restart();
  await until(() => same(a, personal), "the edit with a late proof");
  assert.equal(await a.goal(personal), "Before the proof");
  console.log("PASS a proof that comes later applies the edit");

  await until(() => same(b, late), "the edit in an open browser", 120_000);
  assert.equal(await b.goal(late), "Long before the proof");
  console.log("PASS an open browser finds a proof that comes later");

  // What a key signed before its account revoked it stays valid.
  for (const { key } of [b, b2, b3, b4, slow]) revoked.add(key);
  const later = await member(alice);
  await later.sync();
  for (const id of [personal, shared, late]) await same(later, id);
  console.log("PASS a new browser accepts the edits of revoked keys");
} finally {
  await browser?.close();
  await peer?.close();
  server.closeAllConnections();
  server.close();
}
