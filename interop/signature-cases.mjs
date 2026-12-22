// A real TypeScript Reactor decides which signatures it refuses, and with
// which code. `--record` writes its decisions and rows to the case file that
// the Rust test `signatures` replays. Without it, the script checks that
// TypeScript still decides the same. All keys are ephemeral, and the only
// network access is a credential service on loopback.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import {
  ReactorBuilder,
  ReactorClientBuilder,
  ReactorEventTypes,
} from "@powerhousedao/reactor";
import {
  deriveOperationId,
  signActionV2,
  toTransportAction,
} from "@powerhousedao/shared/document-model";
import {
  buildAndSignCredential,
  createDelegation,
  createRenownTrustPolicy,
  delegationBinding,
} from "@renown/sdk";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { ConsoleLogger } from "document-model";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { ledger } from "./ledger.ts";

const path = new URL(
  "../crates/ph-reactor/tests/fixtures/signatures.json",
  import.meta.url,
);
const createKey = () =>
  new RenownCryptoBuilder()
    .withSubtleCrypto(crypto.subtle)
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
const [owner, second, stranger, delegate, host] = await Promise.all(
  Array.from({ length: 5 }, createKey),
);
const wallet = privateKeyToAccount(generatePrivateKey());
const user = { address: wallet.address, networkId: "eip155", chainId: 1 };
const credentials = await Promise.all(
  [owner, second].map(({ did }) =>
    buildAndSignCredential({
      signTypedData: (args) => wallet.signTypedData(args),
      address: user.address,
      chainId: user.chainId,
      app: "Signature cases",
      appId: did,
    }),
  ),
);

const entry = (points) => ({ id: randomUUID(), label: "x", points });
const draft = (input = entry(1)) => ({
  id: randomUUID(),
  type: "ADD_ENTRY",
  scope: "global",
  timestampUtcMs: new Date().toISOString(),
  input,
});
const identity = (key, as = user) => ({
  user: as,
  app: { name: "Signature cases", key: key.did },
});
const tuple = (action, target, key, previousStateHash = "", as = user) =>
  signActionV2({
    action,
    target,
    signer: identity(key, as),
    sign: (message) => key.sign(message),
    previousStateHash,
  });
const signedBy = (action, key, signatures, as = user) => ({
  ...action,
  context: { signer: { ...identity(key, as), signatures } },
});
const sign = async (action, target, key = owner) =>
  signedBy(action, key, [await tuple(action, target, key)]);
/** Change fields of the last tuple. */
const alter = (action, change) => {
  const signed = structuredClone(action);
  Object.assign(signed.context.signer.signatures.at(-1), change);
  return signed;
};

const scope = { ops: ["PUBLISH_WORKFLOW"], res: "" };
/** An action that `delegate` signs as the person, with a statement. */
async function delegated(target, options = {}) {
  const action = { ...draft({ publishedAt: "now" }), type: "PUBLISH_WORKFLOW" };
  const statement = await createDelegation({
    issuer: owner.issuer,
    credential: credentials[0],
    delegate: delegate.did,
    environment: host.did,
    scope: { ...scope, res: target.documentId },
    ...options,
  });
  const carrier = ["dlg1", owner.did, "", statement, ""];
  const binding = await delegationBinding(statement);
  const last = await tuple(action, target, delegate, binding);
  return { action, statement, carrier, last };
}

async function cases(target, create) {
  const list = [];
  const add = (name, action, path = "mutation", stored = {}) =>
    list.push({ name, path, action, stored });
  let action = draft();
  const once = await sign(action, target);
  add("one signature", once);
  add("the same action again", once);
  const repeated = await sign({ ...action, input: entry(2) }, target);
  add("an id that the stream already has", repeated);
  add("an id that the stream already has, load", repeated, "load");
  add(
    "a stored action that is signed again, load",
    await sign(action, target, second),
    "load",
  );

  for (const path of ["mutation", "load"]) {
    action = draft();
    const first = await tuple(action, target, owner);
    await delay(1100);
    add(
      `signed twice by one key, ${path}`,
      signedBy(action, owner, [first, await tuple(action, target, owner)]),
      path,
    );
    add(
      `signed again by another key, ${path}`,
      await (async () => {
        const next = draft();
        return signedBy(next, second, [
          await tuple(next, target, owner),
          await tuple(next, target, second),
        ]);
      })(),
      path,
    );
  }
  action = draft();
  const valid = await tuple(action, target, owner);
  const broken = [...valid.slice(0, 4), "0x" + "11".repeat(64)];
  add("last of two is invalid", signedBy(action, owner, [valid, broken]));
  add("first of two is invalid", signedBy(action, owner, [broken, valid]));
  action = draft();
  add(
    "last of two is by another key",
    signedBy(action, owner, [
      await tuple(action, target, owner),
      await tuple(action, target, second),
    ]),
  );

  const signed = () => sign(draft(), target);
  add("no signer", draft());
  add("a signer without a key", {
    ...draft(),
    context: { signer: { user, app: { name: "x", key: "" }, signatures: [] } },
  });
  add("no signatures", signedBy(draft(), owner, []));
  add("a signature of random bytes", alter(await signed(), { 4: broken[4] }));
  const short = await signed();
  short.context.signer.signatures[0][4] = "";
  add("an empty signature", short);
  add(
    "an uppercase signature",
    alter(await signed(), { 4: "0x" + "AA".repeat(64) }),
  );
  add(
    "a signing time that is not a number",
    alter(await signed(), { 0: "now" }),
  );
  add("a short v2 hash", alter(await signed(), { 2: "v2:short" }));
  add("a legacy hash", alter(await signed(), { 2: "a".repeat(27) + "=" }));
  add("another key in the tuple", alter(await signed(), { 1: second.did }));
  add("a changed input", { ...(await signed()), input: entry(9) });
  const renamed = await signed();
  renamed.context.signer.user = { ...user, address: "0x" + "22".repeat(20) };
  add("a changed account", renamed);
  const other = { did: "did:key:zNotAKey", sign: (m) => owner.sign(m) };
  add("a key that is not P-256", await sign(draft(), target, other));
  add(
    "a signature for another document",
    await sign(draft(), { ...target, documentId: "other" }),
  );
  add("a key without a credential", await sign(draft(), target, stranger));
  add("another operation time", await signed(), "load", {
    timestampUtcMs: "2026-01-01T00:00:00.000Z",
  });
  for (const path of ["mutation", "load"]) {
    const input = structuredClone(create.input);
    input.signing.nonce = randomUUID();
    input.documentId = input.signing.signature = "A".repeat(43);
    const wrong = { ...draft(input), type: create.type, scope: create.scope };
    add(
      `a document id of other content, ${path}`,
      await sign(wrong, { documentId: input.documentId, branch: "main" }),
      path,
    );
  }

  // Only a load accepts a delegation for another host.
  const carry = (name, { action }, signatures, key = delegate, as = user) =>
    add(name, signedBy(action, key, signatures, as), "load");
  let d = await delegated(target);
  carry("a delegation", d, [d.carrier, d.last]);
  d = await delegated(target);
  carry("a delegation after another signature", d, [
    await tuple(d.action, target, delegate),
    d.carrier,
    d.last,
  ]);
  d = await delegated(target);
  carry("a delegation, then an ordinary signature", d, [
    d.carrier,
    d.last,
    await tuple(d.action, target, delegate),
  ]);
  d = await delegated(target);
  carry("a statement that the signature does not cover", d, [
    d.carrier,
    await tuple(d.action, target, delegate),
  ]);
  d = await delegated(target);
  carry("a removed statement", d, [d.last]);
  d = await delegated(target);
  carry("a removed statement among two signatures", d, [
    await tuple(d.action, target, delegate),
    d.last,
  ]);
  d = await delegated(target);
  carry("two statements", d, [d.carrier, d.carrier, d.last]);
  d = await delegated(target);
  carry("a statement in place of another", d, [
    (await delegated(target)).carrier,
    d.last,
  ]);
  d = await delegated(target, { issuer: stranger.issuer });
  carry("a statement that a stranger issued", d, [d.carrier, d.last]);
  // The payload names the owner, but the stranger signed it.
  d = await delegated(target, {
    issuer: { did: owner.did, signer: stranger.issuer.signer },
  });
  carry("a forged statement", d, [d.carrier, d.last]);
  d = await delegated(target, { delegate: second.did });
  carry("a statement for another key", d, [d.carrier, d.last]);
  d = await delegated(target, { now: 1_700_000_000, lifetimeSeconds: 60 });
  carry("an expired statement", d, [d.carrier, d.last]);
  d = await delegated(target, { scope: { ...scope, ops: ["ADD_ENTRY"] } });
  carry("a statement for another operation", d, [d.carrier, d.last]);
  d = await delegated(target);
  const person = { ...user, address: "0x" + "33".repeat(20) };
  carry(
    "a statement of another person",
    d,
    [
      d.carrier,
      await tuple(
        d.action,
        target,
        delegate,
        await delegationBinding(d.statement),
        person,
      ),
    ],
    delegate,
    person,
  );
  return list;
}

const service = createServer((request, response) => {
  const query = new URL(request.url, "http://localhost").searchParams;
  const credential = credentials.find(
    (c) => c.credentialSubject.id === query.get("connectId"),
  );
  response.statusCode = credential ? 200 : 404;
  response.end(JSON.stringify({ credential }));
}).listen(0, "127.0.0.1");
await once(service, "listening");

async function decide(replay) {
  const logger = new ConsoleLogger(["reactor"]);
  logger.level = "error";
  logger.error = () => {};
  const trusted = replay?.credentials ?? credentials;
  credentials.splice(0, credentials.length, ...trusted);
  const signer = new RenownCryptoSigner(replay ? host : owner, "Cases", user);
  const { reactorModule, read, write } = await new ReactorClientBuilder()
    .withReactorBuilder(
      new ReactorBuilder()
        .withLogger(logger)
        .withExecutorConfig({ signatureVerification: "enforce" })
        .withDocumentModelSources([ledger])
        .withTrustPolicy(
          createRenownTrustPolicy({
            renownUrl: `http://127.0.0.1:${service.address().port}`,
            ownSigner: signer,
          }),
        ),
    )
    .withSigner(signer)
    .buildModule();
  const { reactor, eventBus } = reactorModule;
  const settle = async (job) => {
    while (!["READ_READY", "FAILED"].includes(job.status)) {
      await delay(5);
      job = await reactor.getJobStatus(job.id);
    }
    return job;
  };
  const refusals = [];
  eventBus.subscribe(ReactorEventTypes.SIGNATURE_REFUSED, (_, event) => {
    refusals.push(event);
  });
  const rows = async (id) =>
    Object.values(await reactor.getOperations(id)).flatMap((p) => p.results);
  try {
    let { documentId, base, cases: inputs } = replay ?? {};
    if (replay) {
      for (const operation of base) {
        const job = await reactor.load(documentId, "main", [operation]);
        assert.equal((await settle(job)).status, "READ_READY");
      }
    } else {
      const created = await read.newDocument(ledger.documentModel.global.id);
      await (
        await write.create(created)
      ).readable;
      documentId = created.header.id;
      base = await rows(documentId);
      inputs = await cases({ documentId, branch: "main" }, base[0].action);
    }
    const decided = [];
    for (const { name, path, action, stored } of inputs) {
      const target = action.input.documentId ?? documentId;
      refusals.length = 0;
      const operation = {
        id: deriveOperationId(target, action.scope, "main", action.id),
        index: 0,
        skip: 0,
        hash: "",
        timestampUtcMs: action.timestampUtcMs,
        ...stored,
        action,
      };
      await settle(
        path === "load"
          ? await reactor.load(target, "main", [operation])
          : await reactor.execute(target, "main", [action]),
      );
      const code = refusals[0]?.code ?? null;
      const row = (await rows(documentId)).find(
        (row) => row.id === operation.id,
      );
      decided.push({
        name,
        path,
        code,
        // What a refused action would have replaced is not of interest.
        hash: code === null && row && !row.error ? row.hash : null,
        operation: { ...operation, action: toTransportAction(action) },
      });
    }
    return { documentId, base, cases: decided };
  } finally {
    await reactor.kill?.().completed;
  }
}

const expand = (operation) => ({
  ...operation,
  action: {
    ...operation.action,
    context: operation.action.context?.signer && {
      signer: {
        ...operation.action.context.signer,
        signatures: operation.action.context.signer.signatures.map((s) =>
          s.split(", "),
        ),
      },
    },
  },
});
try {
  if (process.argv.includes("--record")) {
    const { documentId, base, cases } = await decide();
    const fixture = {
      source: "@powerhousedao/reactor 6.3.0-dev.30",
      documentId,
      documentType: ledger.documentModel.global.id,
      host: host.did,
      credentials,
      base: base.map((row) => ({
        ...row,
        action: toTransportAction(row.action),
      })),
      cases,
    };
    await writeFile(path, JSON.stringify(fixture, null, 2) + "\n");
  }
  const fixture = JSON.parse(await readFile(path, "utf8"));
  const { cases } = await decide({
    ...fixture,
    base: fixture.base.map(expand),
    cases: fixture.cases.map(({ operation, ...rest }) => {
      const { action, timestampUtcMs } = expand(operation);
      return { ...rest, action, stored: { timestampUtcMs } };
    }),
  });
  const summary = ({ name, code, hash }) => ({ name, code, hash });
  assert.deepEqual(cases.map(summary), fixture.cases.map(summary));
  for (const { name, code } of cases)
    console.log(`${code ?? "accepted"}: ${name}`);
} finally {
  service.close();
}
