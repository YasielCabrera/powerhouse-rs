// Compile a reviewed Connect revision once. No app entry, account, server
// address, executable model, worker or runtime configuration is read here.
import { readFileSync, writeFileSync, copyFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { execFileSync } from "node:child_process";
import { buildClient } from "./client.mjs";
import { offline } from "./offline.mjs";
import { save } from "../../ph-connect-worker/js/licenses.mjs";

const root = process.env.PH_TS_SOURCE;
if (!root || !process.argv[2])
  throw Error("Expected a prepared Connect source and output directory");
const out = resolve(process.argv[2]);
const info = JSON.parse(readFileSync(join(root, "apps/connect/package.json")));
const revision = execFileSync("git", ["-C", root, "rev-parse", "HEAD"], {
  encoding: "utf8",
}).trim();
if (
  !/^[0-9a-f]{40,64}$/.test(revision) ||
  info.name !== "@powerhousedao/connect" ||
  info.license !== "AGPL-3.0-only"
)
  throw Error("Unknown Connect revision, package or license");
await buildClient({
  root,
  out,
  production: true,
  capture: true,
  bundled: "ph-bundled-packages-virtual",
});
await offline({ root, out, capture: true });
save();
copyFileSync(join(root, "LICENSE"), join(out, "LICENSE.txt"));
writeFileSync(
  join(out, "NOTICE.txt"),
  [
    "Powerhouse Connect, generic drive explorer and service worker",
    "Upstream https://github.com/powerhouse-inc/powerhouse",
    "Checkout " + revision + " (" + info.version + ")",
    "Prepared by the powerhouse-rs Connect build tools",
    info.license +
      " (see LICENSE.txt). Retain dependency notices in compiled files.",
    "The bundled packages are in licenses.json, or in THIRD-PARTY-LICENSES.txt of a site.",
    "",
  ].join("\n"),
);
writeFileSync(
  join(out, "ph-shell.json"),
  JSON.stringify(
    {
      format: "ph-connect-shell",
      schemaVersion: 1,
      version: info.version,
      revision,
      license: info.license,
      rpc: 4,
    },
    null,
    2,
  ) + "\n",
);
