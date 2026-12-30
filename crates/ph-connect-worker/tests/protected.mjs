// An isolated browser profile talks to a real Rust Switchboard. The wallet
// key stays in this test controller and the app signing key stays in Wasm.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { privateKeyToAccount, generatePrivateKey } from "viem/accounts";
import { buildAndSignCredential } from "@renown/sdk";
import { rust } from "../../../interop/mesh-peer.mjs";
import { launch } from "./launch.mjs";
import { serveFixtures } from "./fixtures.mjs";
const account = () => privateKeyToAccount(generatePrivateKey());
const owner = account(),
  alice = account(),
  bob = account();
const sign = (wallet, appId) =>
  buildAndSignCredential({
    signTypedData: (args) => wallet.signTypedData(args),
    address: wallet.address,
    chainId: 1,
    app: "Browser tests",
    appId,
  });
const asUser = (wallet) => ({
  address: wallet.address,
  networkId: "eip155",
  chainId: 1,
});
const user = asUser(alice);
const namespace = "wallet-" + randomUUID();
let peer, browser, issued, session, proof, visitor;
let ttl = 3600,
  sent = 0,
  cookies = 0,
  redirects = 0;
const server = createServer(async (req, res) => {
  try {
    if (req.method === "POST" && req.url === "/credentials") {
      const parts = [];
      for await (const chunk of req) parts.push(chunk);
      const { appKey } = JSON.parse(Buffer.concat(parts));
      // Each site has an application key of its own, so the account signs for
      // the one that asks.
      const credential = visitor
        ? await sign(visitor, appKey)
        : appKey === session.key && proof;
      if (!credential) {
        res.writeHead(403);
        return res.end();
      }
      return res.end(
        JSON.stringify({
          credential,
          issued: [issued],
          strict: true,
          validUntil: Math.floor(Date.now() / 1000) + ttl,
        }),
      );
    }
    if (req.url === "/trap") redirects++;
    if (req.url === "/redirect" || req.url === "/graphql/r") {
      const content = [];
      for await (const chunk of req) content.push(chunk);
      if (req.headers.cookie) cookies++;
      if (!req.headers.authorization?.startsWith("Bearer ")) {
        res.writeHead(401);
        return res.end();
      }
      sent++;
      if (req.url === "/redirect") {
        res.writeHead(307, { location: "/trap" });
        return res.end();
      }
      const result = await fetch(peer.url, {
        method: "POST",
        body: Buffer.concat(content),
        redirect: "error",
        headers: {
          "content-type": "application/json",
          authorization: req.headers.authorization,
        },
      });
      res.writeHead(result.status, { "content-type": "application/json" });
      return res.end(await result.text());
    }
    serveFixtures(req, res);
  } catch (e) {
    console.error(e.message, e.cause?.code);
    res.writeHead(500);
    res.end();
  }
});
// Clear Storage of one account removes the stores of all accounts, but not one
// that another worker has open.
async function clearsAccounts() {
  const site = "accounts-" + randomUUID();
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(20000);
  page.on("pageerror", (e) => console.error(e.message));
  ttl = 3600;
  // The page tells the account before it asks for anything, as in Connect.
  const open = async (wallet, at = site) => {
    await page.goto(origin);
    await page.waitForFunction(() => typeof boot === "function");
    visitor = wallet;
    await page.evaluate(
      async ({ site, user }) => {
        const started = boot(site);
        while (!globalThis.port)
          await Promise.race([started, new Promise((r) => setTimeout(r, 10))]);
        // The worker answers nothing else to a page whose account it refuses.
        const refused = new Promise((_, reject) =>
          port.addEventListener("message", ({ data }) => {
            if (data?.k === "identity-rejected") reject(Error(data.reason));
          }),
        );
        port.postMessage({ k: "identity", user });
        await Promise.race([started, refused]);
        globalThis.kept = [];
        globalThis.session.router.on("storage-kept", ({ text }) =>
          kept.push(text),
        );
      },
      { site: at, user: wallet ? asUser(wallet) : null },
    );
  };
  const create = (name) =>
    page.evaluate(
      async (name) =>
        (await client.createEmpty("lab/sprint", { name })).header.id,
      name,
    );
  const events = async () =>
    (await page.evaluate(() => session.query(sql)))[0].n;
  // The account ends its session, so that the next one gets the worker.
  const leave = async () => {
    await page.evaluate(() => session.identity(null));
    await page.waitForFunction(() => reloads.includes("identity changed"));
  };
  const clear = async () => {
    await page.evaluate(() => session.admin("clearStorage"));
    await page.waitForFunction(() => reloads.includes("storage cleared"));
    return page.evaluate(() => kept);
  };
  const stores = async () => {
    const [found, files] = await page.evaluate(async () => {
      const all = await indexedDB.databases();
      return [/^\/pglite\/ph-rust-v1-(.+)$/, /^ph-files-v1-(.+)$/].map(
        (store) => all.map(({ name }) => store.exec(name)?.[1]).filter(Boolean),
      );
    });
    // The attached files of a store come and go with it.
    assert.deepEqual(files.toSorted(), found.toSorted());
    return found;
  };
  // Another tab keeps a store, as a second worker does.
  const hold = async (name) => {
    const other = await context.newPage();
    await other.goto(origin);
    await other.evaluate(
      (name) =>
        new Promise((held) => {
          navigator.locks.request("ph-rust-v1-" + name, () => {
            held();
            return new Promise((release) => (globalThis.release = release));
          });
        }),
      name,
    );
    return other;
  };
  await open(null);
  await create("Guest");
  await open(alice);
  const id = await create("Alice");
  const [aliceStore] = (await stores()).filter((name) => name !== site);
  assert.match(aliceStore, /^account-/);
  await leave();
  await open(bob);
  await create("Bob");
  assert.equal((await stores()).length, 3);
  // Another worker has the store of one account.
  const holder = await hold(aliceStore);
  const [text, ...more] = await clear();
  assert.deepEqual(more, []);
  assert.match(text, RegExp(alice.address, "i"));
  assert.doesNotMatch(text, RegExp(bob.address, "i"));
  assert.deepEqual(await stores(), [aliceStore]);
  await holder.close();
  await open(alice);
  assert.equal(
    await page.evaluate(
      async (id) => (await client.read.get(id)).header.name,
      id,
    ),
    "Alice",
  );
  await leave();
  await open(bob);
  assert.equal(await events(), 0);
  await create("Bob");
  await leave();
  // An earlier version wrote no list of the accounts. The stores that it made
  // tell their site, and another one at this address keeps its own.
  const before = await stores();
  await open(alice, "accounts-" + randomUUID());
  await create("Elsewhere");
  await leave();
  const elsewhere = (await stores()).filter((name) => !before.includes(name));
  assert.match(elsewhere[0], /^account-/);
  await page.evaluate(
    () =>
      new Promise((resolve, reject) => {
        const request = indexedDB.deleteDatabase("ph-rust-v1-accounts");
        request.onsuccess = resolve;
        request.onerror = () => reject(request.error);
      }),
  );
  await open(null);
  assert.equal((await stores()).length, 3 + elsewhere.length);
  await page.waitForFunction(
    async (names) => {
      const { held } = await navigator.locks.query();
      return !held.some(({ name }) => names.includes(name));
    },
    elsewhere.map((name) => "ph-rust-v1-" + name),
  );
  // The version of the database, and when each of its files was written.
  const written = (name) =>
    page.evaluate(
      (name) =>
        new Promise((resolve, reject) => {
          const opening = indexedDB.open("/pglite/ph-rust-v1-" + name);
          opening.onerror = () => reject(opening.error);
          opening.onsuccess = () => {
            const db = opening.result;
            const files = db.transaction("FILE_DATA").objectStore("FILE_DATA");
            files.getAll().onsuccess = ({ target }) => {
              const times = target.result.map((file) => Number(file.timestamp));
              db.close();
              resolve([db.version, ...times]);
            };
          };
        }),
      name,
    );
  const untouched = await written(elsewhere[0]);
  // A tab of the other site has its store open. That is no matter of this one.
  const neighbor = await hold(elsewhere[0]);
  assert.deepEqual(await clear(), []);
  assert.deepEqual((await stores()).sort(), elsewhere.sort());
  assert.deepEqual(await written(elsewhere[0]), untouched);
  await neighbor.close();

  // The worker waits for its own store. The other accounts are cleared anyway.
  await open(bob);
  await create("Bob");
  await leave();
  await open(null);
  await create("Guest");
  await page.goto(origin);
  await page.waitForFunction(() => typeof boot === "function");
  const guest = await hold(site);
  // Nobody can read this store in time, so nobody knows whose it is.
  const slow = await context.newPage();
  await slow.goto(origin);
  await slow.evaluate(
    (name) =>
      new Promise((started, reject) => {
        const opening = indexedDB.open("/pglite/ph-rust-v1-" + name);
        opening.onerror = () => reject(opening.error);
        opening.onsuccess = () => {
          const files = opening.result
            .transaction("FILE_DATA", "readwrite")
            .objectStore("FILE_DATA");
          const go = () => (files.count().onsuccess = go);
          go();
          started();
        };
      }),
    elsewhere[0],
  );
  const waits = await page.evaluate(
    (site) =>
      new Promise((resolve) => {
        boot(site).catch(() => {});
        const ask = () => {
          if (!globalThis.port) return setTimeout(ask, 10);
          const texts = [];
          port.addEventListener("message", ({ data }) => {
            if (data?.k === "storage-kept") texts.push(data.text);
            if (data?.k === "reload") resolve(texts);
          });
          port.postMessage({ k: "identity", user: null });
          port.postMessage({ k: "admin", id: "all", method: "clearStorage" });
        };
        ask();
      }),
    site,
  );
  assert.equal(waits.length, 1);
  assert.match(waits[0], /^The documents of the guest are still/);
  assert.match(waits[0], /can still have documents of an account that/);
  await slow.close();
  assert.deepEqual((await stores()).sort(), [site, ...elsewhere].sort());
  await guest.close();
  await context.close();
  console.log(
    "PASS clear storage removes the stores of all accounts, and names the one that another worker has open",
  );
}
server.listen(0, "127.0.0.1");
await once(server, "listening");
const origin = "http://127.0.0.1:" + server.address().port;
try {
  browser = await launch();
  const context = await browser.newContext();
  await context.addCookies([
    { name: "unrelated", value: "local", url: origin },
  ]);
  const tab = async () => {
    const page = await context.newPage();
    page.setDefaultTimeout(9000);
    page.on("pageerror", (e) => console.error(e.message));
    if (process.env.PH_DEBUG_BROWSER)
      page.on("console", (msg) => console.log(msg.text().slice(0, 400)));
    await page.goto(origin);
    await page.waitForFunction(() => typeof boot === "function");
    await page.evaluate((ns) => boot(ns), namespace);
    return page;
  };
  const page = await tab();
  const info = () => page.evaluate(() => session.admin("info"));
  session = await info();
  const login = async (account, reason = "identity changed") => {
    await page.evaluate((user) => {
      reloads.length = 0;
      session.identity(user);
    }, account);
    await page.waitForFunction(() => reloads.length);
    assert.equal(await page.evaluate(() => reloads.at(-1)), reason);
  };
  const credential = await sign(alice, session.key);
  peer = await rust({
    address: owner.address,
    async proofs({ owner: key }) {
      issued = await sign(owner, key);
      return [issued, credential];
    },
  });
  const drive = await peer.create("powerhouse/reactor-drive", "Protected");
  const id = await peer.call("file", {
    id: drive,
    type: "lab/sprint",
    name: "Review",
  });
  const auth = async (kind, input) => peer.call("auth", { id, kind, input });
  const grant = (name, principal, can, limits = {}) => ({
    id: name,
    description: name,
    effect: "allow",
    principal,
    capability: { can, ...limits },
  });
  const byKey = (key) => ({
    match: { eq: [{ attr: "subject.key" }, { lit: key }] },
  });
  await peer.apply(id, "SET_GOAL", { goal: "For members" });
  await auth("INITIALIZE_AUTH", {
    version: 1,
    grants: [
      grant("owner", { address: owner.address }, "read"),
      grant("operator", byKey(peer.did), "execute"),
      grant("member", { address: user.address }, "read"),
      grant("reviewer", byKey(session.key), "execute", {
        scope: "global",
        operation: ["SET_GOAL"],
      }),
    ],
  });
  const goal = (p = page) =>
    p.evaluate(async (id) => (await client.read.get(id)).state.global.goal, id);
  const locked = async (p = page) => {
    await assert.rejects(goal(p), /SessionRequired|SessionExpired/);
    await assert.rejects(
      p.evaluate(() => session.sync("list")),
      /SessionRequired|SessionExpired/,
    );
    await assert.rejects(
      p.evaluate(() => session.query(sql)),
      /SessionRequired|SessionExpired/,
    );
  };
  await locked();
  proof = await sign(alice, peer.did);
  await login(user, "identity rejected");
  proof = credential;
  await login(asUser(bob), "identity rejected");
  await login({ ...user, chainId: 10 }, "identity rejected");
  proof = {
    ...credential,
    credentialSubject: { ...credential.credentialSubject, app: "modified" },
  };
  await login(user, "identity rejected");
  proof = credential;
  ttl = -1;
  await login(user, "identity rejected");
  await locked();
  assert.equal(sent, 0);
  console.log(
    "PASS wrong application key, account, chain, altered proof and expired grant all leave profile locked",
  );
  ttl = 3600;
  const claims = await peer.call("enroll", { credential });
  await login(user);
  assert.deepEqual((await info()).user, user);
  const other = await tab();
  const add = (name, path) =>
    page.evaluate(
      ({ name, drive, url }) =>
        session.sync(
          "add",
          name,
          "drive.main." + drive,
          { type: "graphql", parameters: { url } },
          { branch: "main", scope: [], documentId: [] },
        ),
      { name, drive, url: new URL(path, origin).href },
    );
  const sync = (name = "team") =>
    page.evaluate((name) => session.sync("exchange", name), name);
  await assert.rejects(
    add("foreign", "http://127.0.0.1:1/graphql/r"),
    /RemoteDenied/,
  );
  await assert.rejects(add("bad", "/trap"), /RemoteDenied/);
  await add("redirect", "/redirect");
  await assert.rejects(sync("redirect"), /sent a redirect/);
  assert.equal(redirects, 0);
  assert.equal(sent, 1);
  await page.evaluate(() => session.sync("remove", "redirect"));
  console.log(
    "PASS approved endpoints only, failed redirect before cookie, token or data reached the trap",
  );
  await add("team", "/graphql/r");
  await assert.rejects(
    page.evaluate(() => session.sync("bindRemote", "team", null)),
    /IdentityMismatch/,
  );
  const initial = await sync();
  assert.equal(initial.deadLetters, 0);
  assert.equal(await goal(other), "For members");
  const update = async (goal) =>
    other.evaluate(
      async ({ goal, id }) => {
        const job = await client.write.execute(id, "main", [
          Sprint.actions.setGoal({ goal }),
        ]);
        return (await job.readable).job.result.allApplied;
      },
      { goal, id },
    );
  assert.equal(await update("Verified browser"), true);
  await sync();
  assert.equal((await peer.get(id)).state.goal, "Verified browser");
  assert.equal(cookies, 0);
  console.log(
    "PASS private backfill and signed browser edit accepted under separate read and execute grants",
  );
  await update("Awaiting delivery");
  await login(null);
  const stopped = sent;
  await locked();
  await locked(other);
  await assert.rejects(update("After logout"), /SessionRequired/);
  proof = await sign(bob, session.key);
  await login(asUser(bob), "identity rejected");
  await locked(other);
  assert.equal(sent, stopped);
  proof = credential;
  await login(user);
  await sync();
  assert.equal((await peer.get(id)).state.goal, "Awaiting delivery");
  console.log(
    "PASS logout locks both tabs, another verified wallet cannot take over and the signer resumes its edit",
  );
  assert.equal(await peer.call("revoke", { claims }), true);
  await peer.apply(id, "SET_GOAL", { goal: "After revocation" });
  await assert.rejects(sync(), /401|403|auth|credential|admitted/i);
  assert.equal(await goal(other), "Awaiting delivery");
  await login(null);
  proof = null;
  await login(user, "identity rejected");
  await locked();
  proof = credential;
  await peer.call("enroll", { credential });
  ttl = 4;
  await login(user);
  await sync();
  assert.equal(await goal(other), "After revocation");
  await page.waitForFunction(
    () =>
      reloads.filter((reason) => reason === "identity changed").length === 2,
  );
  await locked();
  await locked(other);
  assert.equal(cookies, 0);
  console.log(
    "PASS remote revocation stops replication, authority denial prevents login, session expiry relocks every tab",
  );
  await clearsAccounts();
} finally {
  await browser?.close();
  await peer?.close();
  server.closeAllConnections();
  server.close();
}
