// A false wrangler. It keeps the account in account.json beside this file and
// writes each call into calls.jsonl. FAIL names a call that ends with an error,
// or it is "decline" for a person who says no to the upload, or "silent" for an
// upload that arrives and ends with an error.
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";

const place = (name) => new URL(name, import.meta.url);
// Without this, a variable can choose another Worker.
const args = process.argv.slice(2).filter((arg) => arg !== "--env=");
if (args.length === process.argv.length - 2) throw Error("no environment");
const call = args.join(" ");
appendFileSync(place("calls.jsonl"), JSON.stringify(call) + "\n");
let account = { buckets: [], secrets: {} };
try {
  account = JSON.parse(readFileSync(place("account.json"), "utf8"));
} catch {}
let version = "";
try {
  version = readFileSync(place("version"), "utf8");
} catch {}
const fail = (text) => {
  console.error(`X [ERROR] ${text}`);
  process.exit(1);
};
const bucket = args.at(-1);
if (process.env.FAIL && call.startsWith(process.env.FAIL)) fail("no luck");
if (call.startsWith("secret list")) {
  if (!account.worker) fail('Worker "notes" not found.');
  const names = Object.keys(account.secrets);
  const type = "secret_text";
  console.log(JSON.stringify(names.map((name) => ({ name, type }))));
} else if (call.startsWith("r2 bucket lifecycle list")) {
  if (!account.buckets.includes(bucket))
    fail("The specified bucket does not exist. [code: 10006]");
} else if (call.startsWith("r2 bucket create")) account.buckets.push(bucket);
else if (call === "secret bulk") {
  account.worker = true;
  Object.assign(account.secrets, JSON.parse(readFileSync(0, "utf8")));
} else if (call === "deployments status --json") {
  // It creates each version in the hour of its number.
  if (!account.worker) fail("This Worker does not exist. [code: 10007]");
  const created_on = `2026-01-01T${version.padStart(2, "0")}:00:00.123Z`;
  const versions = [{ version_id: version, percentage: 100 }];
  if (version) console.log(JSON.stringify({ created_on, versions }));
  else fail("The Worker notes has no deployments.");
} else if (args[0] === "rollback") writeFileSync(place("version"), args[1]);
else if (args[0] !== "deploy") fail(`unknown: ${call}`);
else if (
  process.env.WRANGLER_OUTPUT_FILE_PATH &&
  process.env.FAIL !== "decline"
) {
  version = String(Number(version) + 1);
  writeFileSync(place("version"), version);
  if (process.env.FAIL === "silent") fail("the network is away");
  writeFileSync(
    process.env.WRANGLER_OUTPUT_FILE_PATH,
    `{"type":"wrangler-session"}\n{"type":"deploy","version_id":"${version}"}\n`,
  );
}
writeFileSync(place("account.json"), JSON.stringify(account));
