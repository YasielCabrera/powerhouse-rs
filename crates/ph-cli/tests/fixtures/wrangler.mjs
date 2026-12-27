// A false wrangler. It keeps the account in account.json beside this file and
// writes each call into calls.jsonl. FAIL names a call that ends with an error,
// or it is "decline" for a person who says no to the upload.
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
} else if (args[0] !== "deploy") fail(`unknown: ${call}`);
else if (
  process.env.WRANGLER_OUTPUT_FILE_PATH &&
  process.env.FAIL !== "decline"
)
  writeFileSync(
    process.env.WRANGLER_OUTPUT_FILE_PATH,
    `{"type":"wrangler-session"}\n{"type":"deploy","version_id":"1"}\n`,
  );
writeFileSync(place("account.json"), JSON.stringify(account));
