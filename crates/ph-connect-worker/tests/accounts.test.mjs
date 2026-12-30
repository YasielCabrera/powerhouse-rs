import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { openJournal } from "../../ph-store-browser/js/pglite.mjs";
import { choose, named, owned, ownerOf } from "../js/accounts.mjs";
import { profileNamespace } from "../js/session.mjs";

const profile = (letter) => "account-" + letter.repeat(64);
const store = (name) => "/pglite/ph-rust-v1-" + name;
const account = (address) => JSON.stringify(["eip155", 1, address]);

test("a site clears the stores that it recorded, and not the ones of others", () => {
  const known = new Map([
    [profile("a"), { site: "one", account: account("0xaa") }],
    [profile("b"), { site: "two", account: account("0xbb") }],
  ]);
  const found = ["one", "two", profile("a"), profile("b")].map(store);
  const chosen = choose("one", known, found);
  assert.deepEqual(chosen, {
    stores: [
      { profile: "one", name: "the guest" },
      { profile: profile("a"), name: "the account 0xaa" },
    ],
    unlisted: [],
  });
});

test("a store of an earlier version belongs to the site of its account", async () => {
  const more = ["ph-rust-v1-keys", "/pglite/ph-projections-v1-other", "app"];
  const found = [...["one", profile("a")].map(store), ...more];
  assert.deepEqual(choose("one", new Map(), found), {
    stores: [{ profile: "one", name: "the guest" }],
    unlisted: [profile("a")],
  });
});

test("the files of a store tell its account to a reader that does not open it", async (t) => {
  const temp = await mkdtemp(join(tmpdir(), "ph-accounts-"));
  t.after(() => rm(temp, { recursive: true, force: true }));
  const user = (letters) => ({
    address: "0x" + letters.repeat(20),
    chainId: 1,
    networkId: "eip155",
  });
  const pin = ({ address }) =>
    JSON.stringify(["key", "eip155", 1, address.toLowerCase()]);
  const [own, other] = [user("aB"), user("cD")];
  const directory = join(temp, "db");
  const journal = await openJournal({ directory, lock: false });
  await journal.settings("account", pin(own));
  // A document can name another account in the same way.
  await journal.settings("note", pin(other));
  await journal.close();

  const found = new Set();
  const files = await readdir(directory, {
    recursive: true,
    withFileTypes: true,
  });
  for (const file of files.filter((file) => file.isFile()))
    for (const account of named(
      await readFile(join(file.parentPath, file.name)),
    ))
      found.add(account);
  assert.deepEqual([...found].sort(), [
    account("0x" + "ab".repeat(20)),
    account("0x" + "cd".repeat(20)),
  ]);
  const name = await profileNamespace("one", own);
  assert.match(await owned("one", name, found), /^the account 0xabab/);
  assert.equal(await owned("two", name, found), undefined);
  assert.equal(await owned("one", profile("a"), found), undefined);
  assert.equal(await owned("one", name, new Set()), undefined);
});

test("a large store tells its account before all of it is read", async () => {
  const user = { address: "0x" + "ab".repeat(20), chainId: 1 };
  const name = await profileNamespace("one", { ...user, networkId: "eip155" });
  const text = (address) => new TextEncoder().encode(account(address));
  let read = 0;
  // The rest of the store takes longer than anybody waits.
  const store = async (visit) => {
    for (const address of ["0x" + "cd".repeat(20), user.address]) {
      read++;
      if (await visit(text(address))) return;
    }
    await new Promise(() => {});
  };
  assert.match(await ownerOf("one", name, store, 5000), /^the account 0xabab/);
  assert.equal(read, 2);
  // Nobody knows whose this one is, which is not the same as another site.
  await assert.rejects(ownerOf("two", name, store, 50), /were not read/);
  const all = async (visit) => void (await visit(text(user.address)));
  assert.equal(await ownerOf("two", name, all, 5000), undefined);
});
