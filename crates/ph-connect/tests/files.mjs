import { createHash } from "node:crypto";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { SwitchboardClient, revokeMessage } from "@renown/sdk";

const createDraft = (tab) =>
  tab.evaluate(async () => {
    const result = await window.ph.reactorClient.write.createEmpty(
      "lab/sprint",
      { name: "Local draft" },
    );
    return (await result.document()).header.id;
  });
const visible = (tab, id) =>
  tab.evaluate(async (document) => {
    try {
      return (
        (await window.ph.reactorClient.read.get(document)).header.id ===
        document
      );
    } catch (error) {
      if (String(error).includes("DocumentNotFoundError")) return false;
      throw error;
    }
  }, id);

// The page has no injected bearer or HTTP interception. Only the test
// wallet signs a scoped delegation for this ephemeral Connect profile.
export async function attachments({
  origin,
  page,
  drive,
  id,
  other,
  until,
  wallet,
  reopen,
  read,
}) {
  const find = (name) => page.getByText(name, { exact: true }).first();
  const name = "Kamo River.txt";
  const buffer = Buffer.from("Field notes\nSamples #1, #3\n京都\n");
  const hash = createHash("sha256").update(buffer).digest("hex");
  const url = origin + "/attachments/" + hash + "?documentId=";
  assert.equal(
    (
      await fetch(origin + "/attachments/reservations", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ mimeType: "text/plain", fileName: name }),
      })
    ).status,
    401,
  );
  await page.goto(origin + "/d/" + drive);
  await find("Sample files").waitFor();
  const did = await page.evaluate(() => window.ph.renown.did);
  assert.match(did, /^did:key:/);
  const guest = await createDraft(page);
  assert(await visible(page, guest));
  const sibling = await page.context().newPage();
  await sibling.goto(origin + "/d/" + drive);
  await sibling.getByText("Sample files", { exact: true }).first().waitFor();
  assert.equal(await sibling.evaluate(() => window.ph.renown.did), did);
  await page.exposeFunction("approveDelegation", async (data) => {
    assert.equal(data.domain.chainId, 1);
    assert.equal(data.primaryType, "VerifiableCredential");
    assert.equal(data.message.issuer.ethereumAddress, wallet.address);
    assert.equal(data.message.credentialSubject.id, did);
    assert.equal(data.message.credentialSubject.app, "connect");
    return wallet.signTypedData(data);
  });
  await Promise.all([
    page.waitForEvent("domcontentloaded"),
    sibling.waitForEvent("domcontentloaded"),
    page.evaluate(async (address) => {
      await window.ph.renown.signIn({
        address,
        chainId: 1,
        signTypedData: window.approveDelegation,
      });
    }, wallet.address),
  ]);
  await find("Sample files").waitFor();
  await sibling.getByText("Sample files", { exact: true }).first().waitFor();
  assert.equal(
    await sibling.evaluate(() => window.ph.renown.user?.address),
    wallet.address,
  );
  assert.equal(
    await page.evaluate(() => window.ph.renown.user?.address),
    wallet.address,
  );
  assert.equal(await page.evaluate(() => window.ph.renown.did), did);
  assert(!(await visible(page, guest)));
  const local = await createDraft(page);
  assert(await visible(sibling, local));
  console.log("PASS Connect wallet sign-in and persistent app identity");
  await find("Sample files").click();
  await page.getByRole("heading", { name: "Sample files" }).waitFor();
  await page
    .getByLabel("Add a file")
    .setInputFiles({ name, mimeType: "text/plain", buffer });
  await find(name).waitFor();
  await until(
    async () =>
      (await read(id)).entries[0]?.attachment === "attachment://v1:" + hash,
    "Missing attachment reference at Switchboard",
  );
  assert.equal((await fetch(url + other)).status, 404);
  const operations = await fetch(origin + "/graphql/r", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query:
        'query($id:String!){documentOperations(filter:{documentIdOrSlug:$id,scopes:["global"]}){items{action{context{signer{signatures app{key} user{address}}}}}}}',
      variables: { id },
    }),
  }).then((res) => res.json());
  assert(!operations.errors, JSON.stringify(operations.errors));
  const { signer } =
    operations.data.documentOperations.items.at(-1).action.context;
  assert.equal(signer.app.key, did);
  assert.equal(signer.user.address, wallet.address);
  assert.equal(signer.signatures.length, 1);
  await until(
    async () => (await fetch(url + id, { method: "HEAD" })).status === 200,
    "Worker did not replicate the referenced bytes",
  );
  assert.deepEqual(
    Buffer.from(await (await fetch(url + id)).arrayBuffer()),
    buffer,
  );
  await page.reload();
  const [download] = await Promise.all([
    page.waitForEvent("download"),
    page.getByRole("button", { name: "Download " + name }).click(),
  ]);
  assert.equal(download.suggestedFilename(), name);
  assert.deepEqual(readFileSync(await download.path()), buffer);
  const target = await page.evaluate(
    async ([hash, documentId]) =>
      window.ph.attachmentService.getDownloadTarget("attachment://v1:" + hash, {
        documentId,
        expiresIn: 15,
      }),
    [hash, id],
  );
  assert.equal(target.kind, "presigned-get");
  assert.deepEqual(
    Buffer.from(await (await fetch(target.url)).arrayBuffer()),
    buffer,
  );
  console.log(
    "PASS Rust model package and Connect attachment upload, document scope and byte-for-byte download",
  );
  await Promise.all([
    page.waitForEvent("domcontentloaded"),
    sibling.waitForEvent("domcontentloaded"),
    page.evaluate(() => window.ph.renown.logout()),
  ]);
  for (const tab of [page, sibling]) {
    await tab.waitForFunction(
      () => !!window.ph?.renown?.did && !!window.ph?.reactorClient?.read,
    );
    assert(!(await tab.evaluate(() => window.ph.renown.user)));
    assert(await visible(tab, guest));
    assert(!(await visible(tab, local)));
  }
  await sibling.close();
  console.log(
    "PASS wallet login and logout refreshed both tabs and the server verified the Connect signer",
  );
  if (!reopen) return;
  const directory = new SwitchboardClient(origin + "/graphql/renown");
  const credential = await directory.getCredential({
    address: wallet.address,
    appDid: did,
    chainId: 1,
  });
  await Promise.all([
    page.waitForEvent("domcontentloaded"),
    page.evaluate(async (issuer) => {
      await window.ph.renown.login(issuer);
    }, credential.issuer.id),
  ]);
  await page.getByRole("button", { name: "Download " + name }).waitFor();
  assert(await visible(page, local));
  const { offline, start } = await reopen(page.url());
  await offline.getByRole("button", { name: "Download " + name }).waitFor();
  assert.equal(
    await offline.evaluate(() => window.ph.renown.user?.address),
    wallet.address,
  );
  assert(await visible(offline, local));
  assert(!(await visible(offline, guest)));
  const downloadOffline = async (tab, file, expected) => {
    const button = tab.getByRole("button", { name: "Download " + file });
    await button.waitFor();
    const [saved] = await Promise.all([
      tab.waitForEvent("download"),
      button.click(),
    ]);
    assert.deepEqual(readFileSync(await saved.path()), expected);
  };
  await downloadOffline(offline, name, buffer);
  const draftName = "Kyoto route.txt",
    draft = Buffer.from("Evening walk\nVia Maruyama Park\n円山公園\n");
  const draftHash = createHash("sha256").update(draft).digest("hex");
  await offline
    .getByLabel("Add a file")
    .setInputFiles({ name: draftName, mimeType: "text/plain", buffer: draft });
  await offline
    .getByRole("button", { name: "Download " + draftName })
    .waitFor();
  console.log(
    "PASS signed worker opened cached bytes and staged another attachment with Switchboard stopped",
  );
  const restarted = (await reopen(offline.url())).offline;
  await downloadOffline(restarted, draftName, draft);
  await start();
  const draftUrl = origin + "/attachments/" + draftHash + "?documentId=" + id;
  await until(
    async () => (await fetch(draftUrl, { method: "HEAD" })).status === 200,
    "Offline attachment did not reach the server",
  );
  assert.deepEqual(
    Buffer.from(await (await fetch(draftUrl)).arrayBuffer()),
    draft,
  );
  assert.equal(
    (await read(id)).entries.filter(
      (e) => e.attachment === "attachment://v1:" + draftHash,
    ).length,
    1,
  );
  console.log(
    "PASS second process restart, offline bytes, signed operation and exactly one remote reference",
  );
  const timestamp = new Date().toISOString();
  const signature = await wallet.signMessage({
    message: revokeMessage(credential.id, timestamp),
  });
  await directory.revokeCredential(credential.id, { signature, timestamp });
  await Promise.all([
    restarted.waitForEvent("domcontentloaded"),
    restarted.evaluate(async () => {
      await window.ph.renown.revalidate();
    }),
  ]);
  await restarted.waitForFunction(() => !!window.ph?.reactorClient?.read);
  assert(!(await restarted.evaluate(() => window.ph.renown.user)));
  assert(!(await visible(restarted, local)));
  assert(await visible(restarted, guest));
  await until(
    () =>
      restarted.evaluate(
        async ([key, hash]) =>
          (
            await window.ph.reactorClient.read.get(key)
          ).state.global.entries.some(
            (item) => item.attachment === "attachment://v1:" + hash,
          ),
        [id, draftHash],
      ),
    "Guest Reactor did not receive the public file after revocation",
  );
  await downloadOffline(restarted, draftName, draft);
  console.log(
    "PASS guest profile independently fetched authorized bytes after revocation",
  );
  console.log(
    "PASS independent private drafts, signed cold offline launch and live revocation on reconnect",
  );
}
