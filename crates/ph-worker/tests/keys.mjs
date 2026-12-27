// The signing key and the key of the vault change while the server runs. The
// platform gives both keys, and a kill comes between the steps.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/keys.mjs
import assert from "node:assert/strict";
import { generateKeyPairSync, randomBytes } from "node:crypto";
import { check, clock, finish, flow, OPEN, renown, until } from "./harness.mjs";

const TOKEN = "the token of the webhook";
const READ = [202, 401];
const RUN = "{ id state report error }";
const KEY = "PH_RENOWN_PRIVATE_KEY";
const NEXT = "PH_RENOWN_NEXT_PRIVATE_KEY";
const VAULT = "PH_WORKFLOWS_SECRETS_MASTER_KEY";
const NEW_VAULT = "PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY";

/** A key pair in the form of the documentation. */
function signingKey() {
  const pair = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const [publicKey, privateKey] = [pair.publicKey, pair.privateKey].map((key) =>
    key.export({ format: "jwk" }),
  );
  return JSON.stringify({ publicKey, privateKey });
}
const start = async (host, kind) =>
  (
    await host.query(
      `mutation ($kind: String!) { startMaintenance(kind: $kind) ${RUN} }`,
      { kind },
    )
  ).startMaintenance;
/** The last run, when it is at its end. */
async function ended(host) {
  let run;
  await until("the end of the maintenance", async () => {
    run = (await host.query(`{ maintenance ${RUN} }`)).maintenance;
    return run.state !== "running";
  });
  return run;
}
/**
 * The answers of a webhook to its token and to another one. The token is
 * encrypted in the vault.
 */
async function delivery(host) {
  const { workflowRuntime } = await host.query(
    `{ workflowRuntime { webhookEndpoint(workflowId: "hook") { url } } }`,
  );
  const { pathname } = new URL(workflowRuntime.webhookEndpoint.url, host.url);
  const status = [];
  for (const token of [TOKEN, "another"])
    status.push(
      (
        await host.fetch(pathname, {
          method: "POST",
          headers: { "content-type": "application/json", "x-token": token },
          body: "{}",
        })
      ).status,
    );
  return status;
}
/** Starts with these secrets. One without a value is removed. */
const change = (host, secrets) => {
  Object.assign(host.secrets, secrets);
  for (const [name, value] of Object.entries(host.secrets))
    if (value === undefined) delete host.secrets[name];
  return host.restart();
};
/** The server does not start, and its log has this reason. */
async function refused(host, reason) {
  assert.equal((await host.fetch("/health")).status, 503);
  await until("the reason", () => host.count(reason));
}

await renown(async (url, admin, _, { first }) => {
  const settings = {
    ...OPEN,
    node: { ...OPEN.node, renown: { source: "rest", url } },
    server: { ...OPEN.server, inspectionAdmin: true },
    authorization: { policy: "ADMIN_ONLY", admins: [admin] },
    workflows: [flow("hook", "webhook", { scheme: "none" })],
  };
  const vault = [randomBytes(32), randomBytes(32)].map((b) =>
    b.toString("hex"),
  );
  const keys = [signingKey(), signingKey()];
  await check(
    "Both keys change in a server that runs",
    settings,
    async (host) => {
      host.headers = { authorization: await first.token(36_000) };
      const { workflowRuntime } = await host.query(
        `mutation ($value: String!) { workflowRuntime { createSecret(documentId: "hook", value: $value) { ref } } }`,
        { value: TOKEN },
      );
      const secretRef = workflowRuntime.createSecret.ref;
      const config = { scheme: "token", header: "x-token", secretRef };
      host.settings.workflows = [flow("hook", "webhook", config)];
      await host.restart();
      assert.deepEqual(await delivery(host), READ);
      for (const [kind, reason] of [
        ["key-rotation", NEXT],
        ["vault-rotation", NEW_VAULT],
      ]) {
        await start(host, kind);
        const run = await ended(host);
        assert.equal(run.state, "failed");
        assert(run.error.includes(reason), run.error);
      }

      // The key of the vault. The kill comes in the pause before the end.
      await change(host, { [NEW_VAULT]: vault[1] });
      const { id } = await start(host, "vault-rotation");
      const changed = () =>
        host
          .query(`{ maintenance ${RUN} }`)
          .then(({ maintenance }) => maintenance.report.values > 0);
      await until("the change of the values", changed);
      await host.restart();
      const rotation = await ended(host);
      assert.deepEqual([rotation.id, rotation.state], [id, "done"]);
      assert.deepEqual(await delivery(host), READ);
      await change(host, { [NEW_VAULT]: undefined });
      await refused(host, /master key does not match this store/);
      await change(host, { [VAULT]: vault[1] });
      assert.deepEqual(await delivery(host), READ);

      // The signing key, which changes with the next start.
      await change(host, { [NEXT]: keys[1] });
      const moves = async () => {
        await start(host, "key-rotation");
        const { state, error, report } = await ended(host);
        assert.equal(state, "done", error);
        return report;
      };
      const before = await moves();
      assert.match(before.previousAppKey, /^did:key:/);
      assert.match(before.appKey, /^did:key:/);
      assert.notEqual(before.appKey, before.previousAppKey);
      assert.equal(host.count(/signs with a new key/), 0);
      await host.restart();
      assert.equal(await host.text("/health"), "OK");
      assert.equal(host.count(/signs with a new key/), 1);
      assert.deepEqual(await moves(), before);
      await host.create();

      await change(host, { [NEXT]: undefined });
      await refused(host, /since its signing key was changed/);
      await change(host, { [KEY]: keys[1] });
      assert.deepEqual(await delivery(host), READ);
      await host.create();
      const log = host.server.log();
      for (const secret of [TOKEN, ...vault, ...keys.map((k) => JSON.parse(k))])
        assert(!log.includes(secret.privateKey?.d ?? secret), log);
    },
    // The pause of half a minute is a few seconds.
    { [KEY]: keys[0], [VAULT]: vault[0], ...clock(10) },
  );
});
finish();
