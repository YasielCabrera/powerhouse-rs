// The stores of the accounts in this browser. The name of such a store is a
// hash, so only this list tells to which site and account it belongs.
import { done, update } from "./lists.mjs";
import { within } from "./retirement.mjs";
import { accountId, accountNamespace } from "./session.mjs";

const inside = (change) => update("ph-rust-v1-accounts", "profiles", change);
const STORE = /^\/pglite\/ph-rust-v1-(.+)$/;
const ACCOUNT = /^account-[0-9a-f]{64}$/;
/** The name for a person of what `accountId` gives. */
export const title = (account) =>
  account ? `the account ${JSON.parse(account)[2]}` : "the guest";

export const record = (profile, site, user) =>
  inside((table) =>
    done(table.put({ site, account: accountId(user) }, profile)),
  );
export const forget = (profile) =>
  inside((table) => done(table.delete(profile)));

/**
 * The stores of `site` in the list, with a name for a person. `known` is the
 * list, and `found` has the databases of the browser. An earlier version wrote
 * no list, so `unlisted` has the account stores that can belong to any site at
 * this address.
 */
export function choose(site, known, found) {
  const stores = [{ profile: site, name: title(null) }];
  for (const [profile, { site: owner, account }] of known)
    if (owner === site) stores.push({ profile, name: title(account) });
  const names = found.map((name) => STORE.exec(name)?.[1]).filter(Boolean);
  const unlisted = names.filter(
    (name) => ACCOUNT.test(name) && !known.has(name),
  );
  return { stores, unlisted };
}

/**
 * The accounts in the bytes of a database file. A store has its own account
 * there as JSON, after the app key, and can have others in its documents.
 */
export const named = (bytes) =>
  (
    new TextDecoder("latin1")
      .decode(bytes)
      .match(/"eip155",\d{1,16},"0x[0-9a-f]{40}"\]/g) ?? []
  ).map((account) => "[" + account);

/**
 * The name for a person of a store that is in no list, if one of these
 * accounts has it at `site`. The name of the store is a hash of both.
 */
export async function owned(site, profile, found) {
  for (const account of found)
    if ((await accountNamespace(site, account)) === profile)
      return title(account);
}

/**
 * The same for the files that `read` gives, one after the other, to the function
 * in its argument. This function returns true when no other file is needed. Fails
 * if the files are not read in time, because nobody knows the account then.
 */
export async function ownerOf(site, profile, read, ms = 20000) {
  const seen = new Set();
  let name;
  let late = false;
  const reading = read(async (bytes) => {
    const others = new Set(named(bytes).filter((one) => !seen.has(one)));
    for (const account of others) seen.add(account);
    name ??= await owned(site, profile, others);
    return late || Boolean(name);
  }).then(() => true);
  const complete = await within(reading, ms);
  late = true;
  if (!complete) throw Error(`The files were not read in ${ms / 1000} seconds`);
  return name;
}

export async function find(site) {
  const known = await inside(async (table) => {
    const [keys, values] = await Promise.all([
      done(table.getAllKeys()),
      done(table.getAll()),
    ]);
    return new Map(keys.map((key, i) => [key, values[i]]));
  });
  // An older browser does not list its databases.
  const found = (await indexedDB.databases?.()) ?? [];
  return choose(
    site,
    known,
    found.map(({ name }) => name),
  );
}
