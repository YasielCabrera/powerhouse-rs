// A false vercel, gcloud or fly. It keeps the account in platform.json beside
// this file and writes each call into calls.jsonl. FAIL names a call that ends
// with an error.
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";

const place = (name) => new URL(name, import.meta.url);
const [tool, ...args] = process.argv.slice(2);
const call = [tool, ...args].join(" ");
appendFileSync(place("calls.jsonl"), JSON.stringify(call) + "\n");
let account = { secrets: {}, made: [] };
try {
  account = JSON.parse(readFileSync(place("platform.json"), "utf8"));
} catch {}
const fail = (text) => {
  console.error(text);
  process.exit(1);
};
const input = () => readFileSync(0, "utf8");
const make = (what) => {
  if (account.made.includes(what)) fail(`Error: ${what} already exists.`);
  account.made.push(what);
};
if (process.env.FAIL && call.startsWith(process.env.FAIL)) fail("no luck");
const known = {
  vercel() {
    if (args[0] === "env" && args[1] === "list")
      for (const name of Object.keys(account.secrets))
        console.log(` ${name}   Encrypted   Production   1m ago`);
    else if (args[0] === "env" && args[1] === "add") {
      const value = args.includes("--value") ? args.at(-3) : input();
      if (args[2] !== "PORT") make(args[2]);
      account.secrets[args[2]] = value;
    } else if (!["link", "deploy"].includes(args[0])) fail("unknown");
  },
  gcloud() {
    if (args[0] === "secrets" && args[1] === "list")
      for (const name of account.made) console.log(name);
    else if (args[0] === "secrets" && args[1] === "create") make(args[2]);
    else if (args[1] === "versions") {
      if (args[2] === "list") console.log(args[3] in account.secrets ? 1 : "");
      else if (args.includes("--data-file=-"))
        account.secrets[args[3]] = input();
    } else if (args[0] === "iam") make(args[3]);
    else if (args[0] === "run") {
      const [, time] = readFileSync(args[3], "utf8").match(/deployed: "(\d+)"/);
      if (time === "0") fail("nothing changed, so there is no new copy");
    } else if (args[0] !== "secrets") fail("unknown");
  },
  fly() {
    if (args[0] === "apps" && args[1] === "list")
      console.log(JSON.stringify(account.made.map((Name) => ({ Name }))));
    else if (args[0] === "apps") make(args[2]);
    else if (args[0] === "secrets") {
      if (!account.made.includes("notes")) fail('Could not find App "notes"');
      if (args[1] === "list")
        console.log(
          JSON.stringify(
            Object.keys(account.secrets).map((name) => ({ name })),
          ),
        );
      else
        for (const line of input().trim().split("\n")) {
          const [, name, value] = line.match(/^(\w+)=(['"].*['"])$/);
          account.secrets[name] = value.slice(1, -1);
        }
    } else if (args[0] !== "deploy") fail("unknown");
  },
};
known[tool]();
writeFileSync(place("platform.json"), JSON.stringify(account));
