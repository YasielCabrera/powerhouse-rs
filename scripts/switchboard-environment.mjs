#!/usr/bin/env node
// List every environment variable that the TypeScript Switchboard reads. A
// test in ph-switchboard requires an answer to each one. After a change of the
// pinned version, run: PH_TS_SOURCE=/path/to/powerhouse node scripts/switchboard-environment.mjs
import { globSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = process.env.PH_TS_SOURCE;
if (!root) throw Error("set PH_TS_SOURCE to the TypeScript checkout");
const sources = [
  "apps/switchboard/src",
  "packages/reactor/src",
  "packages/reactor-api/src",
  "packages/reactor-attachments/src",
  "packages/reactor-privacy/src",
  "packages/reactor-workflow/src",
  "packages/renown/src",
  "packages/shared/clis",
];
const ignored = new Set([
  // The runtime or the build sets these. They are not settings.
  ..."NODE_ENV NODE_TLS_REJECT_UNAUTHORIZED PATH PATHEXT VITEST".split(" "),
  ..."WORKSPACE_GIT_SHA WORKSPACE_VERSION".split(" "),
  // The ph command line and the development server read these.
  ..."DB_PATH DO_NOT_TRACK PG_CONNECTION_STRING PG_DISABLED".split(" "),
  ..."PH_CALLER_CWD PH_CONNECT_LOG_LEVEL PH_CONNECT_RENOWN_URL".split(" "),
  ..."PH_DEPRECATIONS_WARNED PH_LOCAL_PACKAGE PH_NO_TELEMETRY".split(" "),
  ..."PH_RETIRED_FLAGS_WARNED PH_VETRA_CONNECT_PORT".split(" "),
  // A marker in a workflow, not a variable.
  "PH_SECRET_REF",
]);
// The OpenTelemetry SDK reads the first three, the image's entrypoint the rest.
const names = new Set(
  "OTEL_SDK_DISABLED OTEL_TRACES_SAMPLER OTEL_TRACES_SAMPLER_ARG PH_PACKAGES SKIP_DB_MIGRATIONS".split(
    " ",
  ),
);
const read =
  /\benv(?:ironment)?(?:\.|\[")([A-Z][A-Z0-9_]{2,})|"((?:ATTACHMENT|FEATURE|OTEL|PH|REACTOR|RENOWN|S3|SENTRY|VETRA)_[A-Z0-9_]+)"|\b(PYROSCOPE_[A-Z_]+)/g;
for (const source of sources)
  for (const file of globSync("**/*.{ts,mts}", { cwd: join(root, source) })) {
    if (/\.test\.m?ts$/.test(file)) continue;
    const text = readFileSync(join(root, source, file), "utf8");
    for (const [, ...found] of text.matchAll(read)) {
      const name = found.find(Boolean);
      if (!ignored.has(name)) names.add(name);
    }
  }
const target = fileURLToPath(
  new URL(
    "../crates/ph-switchboard/src/config/typescript-environment.txt",
    import.meta.url,
  ),
);
writeFileSync(
  target,
  "# Written by scripts/switchboard-environment.mjs from the pinned TypeScript source.\n" +
    [...names].sort().join("\n") +
    "\n",
);
