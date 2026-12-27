#!/usr/bin/env node
// Checks the locked dependencies of the project, and of the desktop shell that
// the installer builds.
//   npm run dependencies               both of these
//   npm run dependencies -- policy     licenses, bans and sources
//   npm run dependencies -- advisories known weaknesses
// deny.toml has the rules and exceptions for crates, and this file for npm.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { appJsonSchema, projectShell } from "@powerhousedao/desktop";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const DENY = "0.22.3";
const LOCKS = [
  "package-lock.json",
  "interop/versions/previous/package-lock.json",
  "examples/cloud/package-lock.json",
];
// The server of the template. The registry does not have it yet.
const SERVER = JSON.parse(
  readFileSync("crates/ph-worker/npm/package.json", "utf8"),
);
// Packages with a license that the project does not accept in general, or
// without a `license` field. Each one is the license and the reason.
const ACTIVEPIECES = [
  "MIT",
  "The repository of the piece has the license. Only tests load it.",
];
const POWERHOUSE = ["AGPL-3.0-only", "The LICENSE file of the package."];
const APOLLO = [
  "Elastic-2.0",
  "Part of the TypeScript Switchboard, which commands and tests load from node_modules. No program or image of this project contains it.",
];
// `wrangler` brings a library for images, which local tests of Images use. It is
// a tool of the person who deploys, and no part of the server.
const images = (license, ...systems) =>
  systems.map((system) => [
    `@img/sharp-${system}`,
    [license, "A part of wrangler. Nothing of this project contains it."],
  ]);
const LGPL = "LGPL-3.0-or-later";
const EXCEPTIONS = {
  ...Object.fromEntries([
    ...images(
      LGPL,
      ...["darwin-arm64", "darwin-x64", "linux-arm", "linux-arm64"]
        .concat("linux-ppc64", "linux-riscv64", "linux-s390x", "linux-x64")
        .concat("linuxmusl-arm64", "linuxmusl-x64")
        .map((system) => `libvips-${system}`),
    ),
    ...images(`Apache-2.0 AND ${LGPL} AND MIT`, "wasm32"),
    ...images(
      `Apache-2.0 AND ${LGPL}`,
      ...["win32-arm64", "win32-ia32", "win32-x64"],
    ),
  ]),
  "@activepieces/piece-http": ACTIVEPIECES,
  "@activepieces/piece-rss": ACTIVEPIECES,
  "@activepieces/piece-store": ACTIVEPIECES,
  "@activepieces/piece-subflows": ACTIVEPIECES,
  "@activepieces/piece-webhook": ACTIVEPIECES,
  "@apollo/composition": APOLLO,
  "@apollo/federation-internals": APOLLO,
  "@apollo/gateway": APOLLO,
  "@apollo/query-graphs": APOLLO,
  "@apollo/query-planner": APOLLO,
  "@openfeature/env-var-provider": [
    "Apache-2.0",
    "The LICENSE file of the package.",
  ],
  "@powerhousedao/desktop": POWERHOUSE,
  "@powerhousedao/shared": POWERHOUSE,
  "spdx-exceptions": ["CC-BY-3.0", "A list of names, and not code."],
};

const mode = process.argv[2];
assert(
  process.argv.length < 4 && [undefined, "policy", "advisories"].includes(mode),
  "Usage: npm run dependencies [-- policy|advisories]",
);
let failed = false;
const report = (name, problems) => {
  console.log(`${problems.length ? "FAIL" : "ok  "} ${name}`);
  for (const problem of problems) console.log(`     ${problem}`);
  failed ||= problems.length > 0;
};
const run = (name, command, args, options) => {
  const { error, status } = spawnSync(command, args, {
    stdio: "inherit",
    ...options,
  });
  report(name, status === 0 ? [] : [error?.message ?? `exit code ${status}`]);
};

// Crates
const deny = resolve(
  "target/tools/bin/cargo-deny" + (process.platform === "win32" ? ".exe" : ""),
);
const version = spawnSync(deny, ["--version"], { encoding: "utf8" }).stdout;
if (version?.trim() !== `cargo-deny ${DENY}`) {
  console.log(`Installing cargo-deny ${DENY} below target/tools`);
  const { status } = spawnSync(
    "cargo",
    `install --quiet --locked --force --root target/tools cargo-deny@${DENY}`.split(
      " ",
    ),
    { stdio: "inherit" },
  );
  assert.equal(status, 0, "cargo-deny was not installed");
}
const checks = {
  policy: ["licenses", "bans", "sources"],
  advisories: ["advisories"],
};
// A crate that names no license can still have the file of a known one.
const allow = (...lints) =>
  ["no-license-field", ...lints].flatMap((lint) => ["-A", lint]);
const wanted = mode ? checks[mode] : Object.values(checks).flat();
run(`Cargo.lock: ${wanted.join(", ")}`, deny, [
  ...["--workspace", "--all-features", "--locked", "check"],
  ...allow(),
  ...wanted,
]);

// `ring` does the cryptography of the programs. One feature of a
// dependency is enough to bring a second library into them. Tests may have it.
if (mode !== "advisories") {
  const problems = [];
  for (const name of ["ph-switchboard", "ph-cli", "ph-desktop"]) {
    const { status, stdout, stderr } = spawnSync(
      "cargo",
      ["tree", "--locked", "--package", name, "--edges", "normal,build"].concat(
        ["--target", "all", "--prefix", "none", "--format", "{p}"],
      ),
      { encoding: "utf8", maxBuffer: 1 << 26 },
    );
    if (status !== 0) problems.push(stderr);
    else if (/^aws-lc-(rs|sys) /m.test(stdout))
      problems.push(`${name} contains aws-lc-rs beside ring`);
  }
  report("one crypto library", problems);
}

// The lock file of the desktop shell has no manifest here. Make the project
// that an installer builds, as crates/ph-cli/js/tauri.mjs does.
const work = mkdtempSync(join(tmpdir(), "ph-dependencies-"));
try {
  const { shellDir, binName } = projectShell({
    hostDir: work,
    app: appJsonSchema.parse({
      identifier: "dev.example.app",
      productName: "Example",
      icon: "icon.png",
    }),
    connectPort: 3000,
  });
  const manifest = join(shellDir, "Cargo.toml");
  writeFileSync(
    manifest,
    readFileSync(manifest, "utf8")
      .replace("[package]", '[package]\nlicense = "AGPL-3.0-only"')
      .replace("[dependencies]", '[dependencies]\nserde_json = "1"') +
      "\n[workspace]\n",
  );
  writeFileSync(
    join(shellDir, "Cargo.lock"),
    readFileSync("crates/ph-cli/templates/tauri.lock.in", "utf8").replace(
      "__PH_APP_BINARY__",
      binName,
    ),
  );
  run(`tauri.lock.in: ${wanted.join(", ")}`, deny, [
    ...["--manifest-path", manifest, "--locked"],
    ...["--config", resolve("deny.toml"), "check"],
    // The rules are for both files, and the shell does not need all of them.
    ...allow(
      "license-not-encountered",
      "license-exception-not-encountered",
      "advisory-not-detected",
    ),
    ...wanted,
  ]);
} finally {
  rmSync(work, { recursive: true, force: true });
}

// npm packages
if (mode !== "advisories") {
  const [, list] = /^allow = \[([^\]]*)\]/m.exec(
    readFileSync("deny.toml", "utf8"),
  );
  const accepted = new Set(
    [...list.matchAll(/"([^"]+)"/g)].map(([, name]) => name),
  );
  // Only npm packages have this license.
  accepted.add("BlueOak-1.0.0");
  const accepts = (license) => {
    const tokens = license.match(/[()]|[^\s()]+/g) ?? [];
    const one = () => {
      if (tokens[0] !== "(") return accepted.has(tokens.shift());
      tokens.shift();
      const value = any();
      return tokens.shift() === ")" && value;
    };
    const all = () => {
      let value = one();
      while (tokens[0] === "AND") value = (tokens.shift(), one()) && value;
      return value;
    };
    const any = () => {
      let value = all();
      while (tokens[0] === "OR") value = (tokens.shift(), all()) || value;
      return value;
    };
    return any() && tokens.length === 0;
  };
  const unused = new Set(Object.keys(EXCEPTIONS));
  for (const lock of LOCKS) {
    const problems = [];
    const { packages } = JSON.parse(readFileSync(lock, "utf8"));
    for (const [path, entry] of Object.entries(packages)) {
      if (!path) continue;
      const name = entry.name ?? path.split("node_modules/").at(-1);
      const id = `${name} ${entry.version}`;
      const unpublished = SERVER.private && name === SERVER.name;
      if (
        !unpublished &&
        (!entry.resolved?.startsWith("https://registry.npmjs.org/") ||
          !entry.integrity)
      )
        problems.push(`${id} is not from registry.npmjs.org with a checksum`);
      if (typeof entry.license === "string" && accepts(entry.license)) continue;
      // The exception does not cover a new license of the same package.
      const [license] = EXCEPTIONS[name] ?? [];
      if (license && license === (entry.license ?? license))
        unused.delete(name);
      else problems.push(`${id} has the license ${entry.license ?? "(none)"}`);
    }
    report(`${lock}: licenses, sources`, problems);
  }
  report(
    "npm exceptions",
    [...unused].map((name) => `${name} does not need its exception`),
  );
}
if (mode !== "policy")
  for (const lock of LOCKS)
    run(
      `${lock}: advisories`,
      process.platform === "win32" ? "npm.cmd" : "npm",
      ["audit", "--package-lock-only"],
      { cwd: dirname(lock), shell: process.platform === "win32" },
    );
process.exitCode = failed ? 1 : 0;
