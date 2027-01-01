#!/usr/bin/env node
// The verification profiles are additive. Each name here is a required
// check. A missing dependency or a failing child fails the selected run.
import { spawn } from "node:child_process";
import { availableParallelism } from "node:os";
import {
  closeSync,
  existsSync,
  globSync,
  mkdirSync,
  openSync,
  rmSync,
  writeFileSync,
  readFileSync,
} from "node:fs";
import { resolve, join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const root = fileURLToPath(new URL("../", import.meta.url));
process.chdir(root);
const { positionals, values } = parseArgs({
  allowPositionals: true,
  options: {
    "no-build": { type: "boolean" },
    "keep-going": { type: "boolean" },
    jobs: { type: "string" },
    help: { type: "boolean" },
  },
});
const names = [
  "build",
  "core",
  "interop",
  "source",
  "postgres",
  "versions",
  "browser",
  "desktop",
  "projects",
  "worker",
];
// The parts of some profiles. They let several machines share the work. A pull
// request runs `peers`, `stores`, `databases` and `instances` only for some
// changes.
const parts = {
  core: ["rust", "hosts"],
  rust: ["servers", "desktop-crates", "apps", "crates"],
  servers: ["ph-cli", "ph-switchboard"],
  worker: ["bundle", "adapters", "cell"],
  cell: ["cell-alone", "cell-native"],
  interop: ["peers", "programs"],
  postgres: ["stores", "databases", "fleet"],
  databases: ["instances"],
};
const partial = Object.values(parts).flat();
if (values.help) {
  console.log(
    "Usage: node scripts/verify.mjs [" +
      [...names, ...partial].join(" | ") +
      " | all]... [--keep-going] [--no-build] [--jobs N]",
  );
  process.exit(0);
}
if (positionals.some((v) => v !== "all" && ![...names, ...partial].includes(v)))
  throw Error("Unknown profile. Use --help.");
const full = positionals.includes("all");
const profiles = new Set(
  full ? names : positionals.length ? positionals : ["core"],
);
const reportFile = "verify-" + [...profiles].join("-") + ".json";
for (const [whole, some] of Object.entries(parts))
  if (profiles.has(whole)) for (const part of some) profiles.add(part);
const target = resolve("target");
const env = {
  ...process.env,
  CARGO_TARGET_DIR: target,
  PH_LEDGER_TARGET: target,
  PH_GUEST_TARGET: target,
  APOLLO_TELEMETRY_DISABLED: "true",
};
if (env.PH_TS_SOURCE) env.PH_TS_SOURCE = resolve(env.PH_TS_SOURCE);
if (!env.PLAYWRIGHT_BROWSERS_PATH && existsSync(join(target, "browsers")))
  env.PLAYWRIGHT_BROWSERS_PATH = join(target, "browsers");
if (profiles.has("source") || profiles.has("browser")) {
  if (
    !env.PH_TS_SOURCE ||
    !existsSync(join(env.PH_TS_SOURCE, "apps/connect/src/reactor.worker.ts"))
  )
    throw Error(
      "Set PH_TS_SOURCE to a Powerhouse TypeScript checkout. Only the fixtures and browser client sources are read.",
    );
}
const node = process.execPath;
const exe = (name) =>
  join(target, "debug", name + (process.platform === "win32" ? ".exe" : ""));
const tests = [];
// Steps in one lane run in order. Separate lanes share no output files and
// may overlap. Builds run before every other lane. Steps that open native windows
// or observe input run alone afterwards.
const BUILD = "build",
  // A build in a folder of its own, beside those of BUILD. Only later lanes can
  // need its result.
  BESIDE = "build beside",
  DISPLAY = "display";
let lane = BUILD;
const add = (name, bin, args = [], extra = {}) =>
  tests.push({ name, bin, args, extra, lane });
const js = (name, path, ...args) => add(name, node, [path, ...args]);
const cargo = (name, ...args) =>
  add(name, "cargo", [args.shift(), "--locked", ...args]);
const play = (name, ...args) => js(name, "interop/" + args.shift(), ...args);
const wasm = ["--release", "--target", "wasm32-unknown-unknown"];
// What a model exports for a WebAssembly host.
const guest = ["--features", "ph-model/guest"];
// These crates also run without an operating system. A crate stays here once it
// is in the list. What needs a system belongs in a section of its manifest for
// native targets, or behind a feature `native` that is on by default.
const portable = [
  "ph-ai",
  "ph-analytics",
  "ph-api",
  "ph-attachment-core",
  "ph-attachment-sync",
  "ph-attachments",
  "ph-connect",
  "ph-drive",
  "ph-extensions",
  "ph-history",
  "ph-host",
  "ph-http",
  "ph-identity",
  "ph-mcp",
  "ph-model",
  "ph-model-js",
  "ph-model-wasm",
  "ph-packages",
  "ph-policy",
  "ph-privacy",
  "ph-processors",
  "ph-reactor",
  "ph-rt",
  "ph-runtime",
  "ph-sdk",
  "ph-secrets",
  "ph-store",
  "ph-store-object",
  "ph-switchboard",
  "ph-sync",
  "ph-sync-graphql",
  "ph-system-models",
  "ph-telemetry",
  "ph-worker",
  "ph-workflow",
];
const pg = profiles.has("postgres");
const source = profiles.has("source");
const hosts = profiles.has("hosts");
const packed = profiles.has("bundle");
// The tests of the Worker take equally long in both parts. Only the second one
// needs the native programs.
const alone = profiles.has("cell-alone");
const native = profiles.has("cell-native");
const cell = alone || native;
// `desktop-crates` has all crates that need the library of `ph-switchboard`,
// which takes longest to compile. A machine that also runs one of the first two
// parts compiles it only once. No other part needs it.
const rustParts = {
  "ph-cli": ["ph-cli"],
  "ph-switchboard": ["ph-switchboard"],
  "desktop-crates": ["ph-desktop", "ph-tracker", "ph-window"],
  apps: ["ph-extensions", "ph-privacy", "ph-telemetry", "ph-workflow"],
};
const rust = Object.keys(rustParts)
  .concat("crates")
  .some((name) => profiles.has(name));
const packages = (flag, wanted) =>
  Object.entries(rustParts)
    .filter(([name]) => profiles.has(name) === wanted)
    .flatMap(([, names]) => names.flatMap((name) => [flag, name]));
const tested = profiles.has("crates")
  ? ["--workspace", ...packages("--exclude", false)]
  : packages("-p", true);
// Without `--tests`, Cargo also builds the examples, which take a tenth of the
// time. Clippy checks them, and `hosts` builds and runs them.
const everyTest = ["--all-features", "--tests"];
// Cargo runs the ignored tests together only when all of their inputs exist.
const ignored = rust && pg && source;
// These need no guests, bundles or separate executables of the workspace.
const onlyRust = [...profiles].every((name) =>
  [
    "rust",
    ...parts.rust,
    ...parts.servers,
    "worker",
    ...parts.worker,
    ...parts.cell,
    "stores",
    "databases",
    "instances",
  ].includes(name),
);
if (!values["no-build"]) {
  if (!onlyRust)
    cargo(
      "Workspace",
      "build",
      "--workspace",
      "--all-features",
      "--examples",
      "--bins",
    );
  // The Worker exchanges files with a native server. One call, because another
  // choice of crates changes their features, and Cargo builds them again.
  else if (cell)
    cargo(
      native ? "Native programs" : "Program that approves packages",
      "build",
      ...(native ? ["ph-switchboard", "ph-cli", "ph-extensions"] : [])
        .concat("ph-packages")
        .flatMap((name) => ["-p", name]),
      ...(native ? ["--bins"] : []),
      ...["--example", "lock", "--features", "ph-packages/quickjs"],
    );
  // Link the test binaries now. A later cargo test must not replace an
  // executable that another lane is starting.
  if (rust)
    cargo("Workspace tests", "test", ...tested, ...everyTest, "--no-run");
}
if (!values["no-build"] && alone)
  cargo(
    "Example models",
    "build",
    "-p",
    "ph-examples",
    "--example",
    "example_models",
    ...guest,
    ...wasm,
  );
// The TypeScript Reactor that follows a drive of the Worker loads it too, and so
// does the one that wrote a database.
if (!values["no-build"] && (!onlyRust || cell || profiles.has("databases")))
  cargo("Ledger", "build", "-p", "ledger", "--features", "guest", ...wasm);
if (!values["no-build"] && !onlyRust) {
  cargo(
    "Code-first models",
    "build",
    "-p",
    "ph-sprint-example",
    "-p",
    "ph-field-notes",
    "-p",
    "ph-system-models",
    "--lib",
    "--examples",
    ...guest,
    ...wasm,
  );
  cargo(
    "Tracker Wasm",
    "build",
    "-p",
    "ph-tracker",
    "--no-default-features",
    ...guest,
    ...wasm,
  );
  // A model is import-free. Building with the Yew editor in one Cargo
  // invocation enables browser-only dependency features on the guest too.
  cargo(
    "Tracker editor",
    "build",
    "-p",
    "ph-tracker-web",
    "--no-default-features",
    ...wasm,
  );
  js("QuickJS bundle", "interop/bundle.ts");
  js("Model definitions", "interop/definitions.ts");
}
if (source && !ignored)
  cargo(
    "Names of the TypeScript commands",
    "test",
    "-p",
    "ph-cli",
    "--all-features",
    "--bin",
    "ph-rs",
    "--",
    "--ignored",
  );
// One Cargo call, so that the crates share their dependencies. A check needs no
// matching artifacts, so it also runs with --no-build. The answer is the same on
// each system, and CI asks on Linux.
if (profiles.has("crates") && process.platform !== "win32")
  cargo(
    "Portable crates",
    "check",
    "--target",
    "wasm32-unknown-unknown",
    "--no-default-features",
    "--features",
    "ph-identity/renown-http",
    ...portable.flatMap((name) => ["-p", name]),
  );
lane = "rust";
if (rust) {
  js(
    "Rust workspace",
    "scripts/test-programs.mjs",
    "--locked",
    ...tested,
    ...everyTest,
    ...(ignored ? ["--", "--include-ignored"] : []),
  );
  // Cargo fails here for a package without a library.
  if (tested.join(" ") !== "-p ph-cli")
    cargo(
      "Examples in the documentation",
      "test",
      ...tested,
      "--all-features",
      "--doc",
    );
}
// The same tests again, on a host that keeps the permissions of 8 documents in
// memory. With the features of the step above, nothing has to be built again.
if (profiles.has("crates"))
  add(
    "Few permissions in memory",
    "cargo",
    [
      "test",
      "--locked",
      ...tested,
      "--all-features",
      "--no-fail-fast",
      "--test",
      "all",
      "--",
      ...[
        "accounts",
        "administration",
        "composition",
        "drives",
        "drive_link",
        "graph",
        "licensed",
        "outages",
        "permissions",
        "polls",
        "sockets",
        "streams",
      ].map((name) => name + "::"),
    ],
    { PH_TEST_ACCESS_CACHE: "8" },
  );
if (hosts) {
  js("TypeScript", "node_modules/typescript/bin/tsc", "--noEmit");
  if (!ignored) {
    cargo(
      "Wasm guests",
      "test",
      "-p",
      "ph-model-wasm",
      "--lib",
      "--test",
      "all",
      "--",
      "--ignored",
      "a_batch_counts",
      "a_batch_has_the_instructions",
      "artifacts::",
    );
    cargo(
      "Host portability",
      "test",
      "-p",
      "ph-packages",
      "--features",
      "quickjs",
      "--test",
      "all",
      "--",
      "--ignored",
      "portability::",
    );
    // With the features of the workspace build, Cargo compiles only the tests.
    cargo(
      "Published workflow pieces",
      "test",
      "--workspace",
      "--all-features",
      "--test",
      "all",
      "--",
      "--ignored",
      "activepieces::",
      "workflow_pieces::",
    );
  }
  play("Workflow client of the TypeScript editor", "workflow-client.mjs");
  cargo("Proof replica", "run", "--example", "replica");
  cargo(
    "Many peers reconnecting",
    "run",
    "-p",
    "ph-sync",
    "--example",
    "outage",
    "--",
    "8",
    "8",
    "5",
  );
  const files = globSync([
    "interop/*.test.{ts,mjs}",
    "crates/ph-*/js/*.test.mjs",
    "crates/ph-*/tests/*.test.mjs",
    "scripts/*.test.mjs",
    "scripts/load/*.test.mjs",
  ]).sort();
  if (!files.length) throw Error("Missing interop tests");
  add("JavaScript hosts and journals", node, ["--test", ...files]);
  play("Proof journeys", "demo.ts");
  js("Portable contract kit", "scripts/pack-contracts.mjs", "--test");
  js("Portable model cases", "contracts/models.mjs");
  js("Portable operation cases", "contracts/operations.mjs");
  js(
    "Wasm model cases in TypeScript",
    "contracts/models.mjs",
    "--suite",
    "contracts/models/sprint.json",
    "--driver",
    "wasm=" +
      JSON.stringify([
        node,
        "interop/model-driver.mjs",
        join(target, "wasm32-unknown-unknown/release/ph_sprint_example.wasm"),
      ]),
  );
  js(
    "Graceful conformance",
    "contracts/run.mjs",
    "--reports",
    "target/conformance/graceful",
  );
  js(
    "Crash conformance",
    "contracts/run.mjs",
    "--reports",
    "target/conformance/crash",
    "--crash",
  );
  js(
    "Paged conformance",
    "contracts/run.mjs",
    "--reports",
    "target/conformance/paged",
    "--paged",
  );
  // Not beside the other steps, because some of them build the server again.
  play("Behavior of a Switchboard", "switchboards.mjs", "--kind", "native");
}
if (profiles.has("stores") && !ignored)
  cargo(
    "PostgreSQL recovery and failover",
    "test",
    "-p",
    "ph-store-pg",
    "--",
    "--include-ignored",
  );
if (profiles.has("instances") && !ignored) {
  cargo(
    "Several servers with one store",
    "test",
    "-p",
    "ph-runtime",
    "--features",
    "postgres",
    "--test",
    "all",
    "--",
    "--include-ignored",
    "fleet::",
  );
  cargo(
    profiles.has("databases") ? "Extension databases" : "Several servers",
    "test",
    "-p",
    "ph-switchboard",
    "--test",
    "all",
    "--",
    "--include-ignored",
    ...(profiles.has("databases")
      ? [
          "relational::",
          "package_access::",
          "package_database::",
          "package_updates::",
          "startup_postgres::",
          "platform::",
        ]
      : []),
    "identity_store::",
    "fleet::",
  );
}
if (profiles.has("fleet")) {
  if (!ignored)
    cargo(
      "TypeScript server in PostgreSQL",
      "test",
      "-p",
      "ph-cli",
      "--test",
      "all",
      "--",
      "--include-ignored",
      "server_import::",
    );
  play("Behavior of several servers", "switchboards.mjs", "--kind", "fleet");
}
lane = "peers";
// What two peers must agree on: operations, signatures, permissions and answers.
// None of these needs the Worker, which takes long to build.
if (profiles.has("peers")) {
  js("Live peer contracts", "contracts/live.mjs");
  for (const script of [
    "policy-contract.mjs",
    "identity-contract.mjs",
    "signature-cases.mjs",
    "placement-contract.mjs",
    "priority.mjs",
    "request-peer.ts",
    "replaced.ts",
    "processor-reach.mjs",
    "platform.mjs",
    "decimals.mjs",
    "group-cases.mjs",
    "document-drive.mjs",
    "drive-cases.mjs",
    "model-schema.mjs",
    "defaults.mjs",
    "field-options.mjs",
    "reducer-cases.mjs",
    "reactor-api.mjs",
    "graphql-answers.mjs",
    "package-answers.mjs",
    "document-changes.mjs",
    "clients.mjs",
    "drafts.mjs",
    "streams.mjs",
    "online.mjs",
    "drive-links.mjs",
    "protected.mjs",
    "late-edit.mjs",
    "search-order.mjs",
    "same-slug.mjs",
    "upgrade-order.mjs",
    "refused-edits.mjs",
    "start-time.mjs",
    "first-sync.mjs",
    "drive-order.mjs",
    "earlier-protocol.mjs",
  ]) {
    play(script, script);
  }
  play("mesh.mjs", "mesh.mjs", "native");
}
if (profiles.has("programs")) {
  for (const script of [
    "analytics-contract.mjs",
    "serve-peer.ts",
    "deployment.mjs",
    "host-stop.mjs",
    "store-taken.mjs",
    "renown.mjs",
    "renown-directory.mjs",
    "credential-move.mjs",
    "sign-in.mjs",
    "licensed.mjs",
    "cutover.mjs",
    "hypercore.mjs",
    "desktop-import.mjs",
    "server-import.mjs",
    "design-documents.mjs",
    "mcp.mjs",
    "import.mjs",
    "registry.mjs",
    "npm.mjs",
    "npm-registry.mjs",
    "live/stand-ins.mjs",
  ]) {
    play(script, script);
  }
  play("Relay in a Worker", "mesh.mjs", "worker");
  if (profiles.has("desktop")) lane = DISPLAY;
  play(
    "Conventional package discovery",
    "import.mjs",
    "--discover",
    ...(profiles.has("desktop") &&
    ["darwin", "win32", "linux"].includes(process.platform)
      ? ["--desktop"]
      : []),
  );
  play(
    "Portable TypeScript deployment",
    "import.mjs",
    "--standalone",
    ...(profiles.has("desktop") &&
    ["darwin", "win32", "linux"].includes(process.platform)
      ? ["--desktop"]
      : []),
  );
}
lane = "peers";
if (source) {
  js(
    "Colors, font and icons of the desktop app",
    "scripts/desktop-look.mjs",
    "--check",
  );
  add("Toolbar in a package editor", node, ["interop/editor-toolbar.mjs"]);
  add("Host export and replay flags", node, ["interop/host.mjs"]);
  add("Metric names and labels", node, ["interop/metric-labels.mjs"]);
  add("Live host launch and stop", node, ["interop/host-run.mjs"]);
  add("Switchboard lifecycle plugins", node, ["interop/plugins.mjs"]);
  add("Portle plugin", node, ["interop/portle.mjs"]);
  if (!ignored)
    cargo(
      "Authoring fixtures",
      "test",
      "-p",
      "ph-model-js",
      "--test",
      "all",
      "--",
      "--ignored",
      "checkout::",
    );
  add("Workflow input contract", node, ["interop/piece-props-contract.mjs"]);
  add("Workflow block forms", node, ["interop/block-forms.mjs"]);
  add("Workflow documents", node, ["interop/workflow-documents.mjs"]);
  add("Workflow rules", node, ["interop/workflow-rules.mjs"]);
  play("Original desktop identity", "desktop-identity.mjs");
  play("Reading list", "reading-list.mjs");
}
// The checkout has the original attachment of the assistant host.
if (source || profiles.has("programs"))
  play("Assistant host with a Rust server", "assistant.mjs");
if (profiles.has("versions"))
  play(
    "Previous release and cross-version mesh",
    "versions/matrix.mjs",
    "--reuse",
  );
const built = values["no-build"] ? ["--no-build"] : [];
lane = BUILD;
if (packed)
  js("Worker with a Switchboard", "crates/ph-worker/js/build.mjs", ...built);
if (profiles.has("adapters")) {
  js(
    "Store in a Durable Object",
    "crates/ph-store-object/tests/workerd.mjs",
    ...built,
  );
  play(
    "Outgoing requests of a Worker",
    "fetch-client.mjs",
    "--workerd",
    ...built,
  );
  if (!values["no-build"])
    js("Routes in WebAssembly", "crates/ph-rt/tests/hosts.mjs", "ph-api");
}
// Peers and browsers also talk to a Worker.
if (cell || profiles.has("programs") || profiles.has("browser")) {
  lane = BESIDE;
  js(
    "Worker with the example models",
    "crates/ph-worker/js/build.mjs",
    "--examples",
    ...built,
  );
}
// Each of these has its own runtime, port and folder. The longest ones come
// first, so that the short ones fill the gaps. Some build what they need when
// they run alone, and take this option.
const builders = ["companion", "models", "node-models", "objects", "uploads"];
for (const [name, file, ...args] of [
  ...(alone
    ? [
        ["Models in the Worker", "models"],
        ["Host of the Worker", "host"],
        ["Tables of packages in the Worker", "tables"],
        ["Several objects of the Worker", "objects"],
        ["Subscriptions of the Worker", "sockets"],
        ["Crash of the Worker", "crash"],
        ["Packages of the Worker", "packages"],
        ["Alarm of the Worker", "alarm"],
        ["Maintenance of the Worker", "maintenance"],
        ["Keys of the Worker", "keys"],
        ["Drives that move between objects", "moves"],
        ["Pieces of the Worker", "pieces"],
        ["Crash loop in the Worker", "loop"],
        ["Purge in the Worker", "purge"],
        ["Log and telemetry of the Worker", "telemetry"],
        ["Large store of the Worker", "large"],
        ["Workflows of the Worker", "workflows"],
        ["Uploads of packages", "uploads"],
        ["Two versions of the Worker", "versions"],
        ["Edits in the Worker", "edit"],
      ]
    : []),
  ...(native
    ? [
        ["Files of the Worker", "files"],
        ["Large pushes to the Worker", "push"],
        ["Old operations of the Worker", "segments"],
        ["Deployment of the Worker", "cloud"],
        ["Move of a server to a Worker and back", "move"],
        ["Memory of the Worker", "memory"],
        ["Container of the Worker", "container"],
        ["Companion of the Worker", "companion"],
        ["Models that need Node", "node-models"],
        ["Archives of the Worker", "archive"],
        ["Static files of the Worker", "site"],
        ["Worker on a private server", "serve", "--serve"],
        ["Crashes of a private server", "crash", "5", "--serve"],
      ]
    : []),
]) {
  lane = "worker " + file;
  js(
    name,
    `crates/ph-worker/tests/${file}.mjs`,
    ...(builders.includes(file) ? ["--no-build"] : []),
    ...args,
  );
}
if (native) {
  lane = "worker switchboards";
  play("Behavior of the Worker", "switchboards.mjs", "--kind", "worker");
  // After the one before: three at once are too much for a small computer.
  play(
    "Behavior of the Worker on a private server",
    "switchboards.mjs",
    ...["--kind", "serve"],
  );
  lane = "worker switchboards with objects";
  play(
    "Behavior of a Worker with two objects",
    "switchboards.mjs",
    ...["--kind", "worker", "--objects", "2"],
  );
}
if (profiles.has("browser")) {
  lane = BUILD;
  play("Outgoing requests with fetch", "fetch-client.mjs");
  if (!values["no-build"]) {
    js("Tasks and timers in WebAssembly", "crates/ph-rt/tests/hosts.mjs");
    js(
      "Rust browser worker",
      "crates/ph-connect-worker/js/build.mjs",
      "--limit",
    );
    js(
      "Rust browser worker with workflows",
      "crates/ph-connect-worker/js/build.mjs",
      "--runtime-only",
      "--workflows",
      "--limit",
    );
    js(
      "Original Connect tab and reference worker",
      "crates/ph-connect-worker/tests/connect/build.mjs",
    );
    js(
      "Connect production client",
      "crates/ph-connect-worker/tests/product/build.mjs",
    );
  }
  for (const browser of full
    ? ["chromium", "firefox", "webkit"]
    : (env.PH_BROWSER ?? "chromium").split(",")) {
    lane = browser;
    add(
      browser + " worker",
      node,
      ["crates/ph-connect-worker/tests/browser.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " bursts of changes",
      node,
      ["crates/ph-connect-worker/tests/burst.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " several tabs",
      node,
      ["crates/ph-connect-worker/tests/tabs.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " package processors",
      node,
      ["crates/ph-connect-worker/tests/processors.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " client compatibility",
      node,
      ["interop/clients.mjs", "--browser"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " page of another origin",
      node,
      ["interop/cross-origin.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " worker recovery",
      node,
      ["crates/ph-connect-worker/tests/recovery.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " long history",
      node,
      ["crates/ph-connect-worker/tests/history.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " many attached files",
      node,
      ["crates/ph-connect-worker/tests/stored-files.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " wallet session",
      node,
      ["crates/ph-connect-worker/tests/protected.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " signers of other people",
      node,
      ["crates/ph-connect-worker/tests/signers.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " Connect",
      node,
      ["crates/ph-connect-worker/tests/connect/journey.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " Switchboard-hosted Connect",
      node,
      ["crates/ph-connect/tests/site.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " Connect from a Worker",
      node,
      ["crates/ph-connect/tests/site.mjs", "--worker"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " local document authoring",
      node,
      ["crates/ph-connect/tests/site.mjs", "--local"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " site settings",
      node,
      ["crates/ph-connect/tests/settings.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " workflow screens",
      node,
      ["crates/ph-connect/tests/workflows.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " drives of another server",
      node,
      ["crates/ph-connect/tests/remotes.mjs"],
      { PH_BROWSER: browser },
    );
    add(
      browser + " site recovery",
      node,
      ["crates/ph-connect/tests/recovery.mjs"],
      { PH_BROWSER: browser },
    );
    for (const part of ["moves", "interrupted", "declined", "releases"])
      add(
        browser + " move from a TypeScript site " + part,
        node,
        ["crates/ph-connect/tests/upgrade.mjs", part],
        { PH_BROWSER: browser },
      );
    for (const host of ["connect", "cli", "desktop"]) {
      add(
        browser + " host export " + host,
        node,
        ["crates/ph-connect/tests/site.mjs", "--host", host],
        { PH_BROWSER: browser },
      );
    }
    for (const variant of ["reference", "owner", "remote", "router"]) {
      add(
        browser + " Connect UI " + variant,
        node,
        ["crates/ph-connect-worker/tests/product/journey.mjs", variant],
        { PH_BROWSER: browser },
      );
    }
  }
  // The limit of a stored value that this test guards exists in Chromium.
  lane = "growth";
  add(
    "5,000 edits of one document",
    node,
    ["crates/ph-connect-worker/tests/growth.mjs"],
    { PH_BROWSER: "chromium" },
  );
  lane = "history";
  add(
    "300,000 small edits",
    node,
    ["crates/ph-connect-worker/tests/history.mjs", "--small"],
    { PH_BROWSER: "chromium" },
  );
  lane = "sites";
  play("GraphiQL", "graphiql.mjs");
  add(
    "Standalone and compound host launch",
    node,
    ["interop/host-run.mjs", "--web"],
    {
      PH_BROWSER: full
        ? "chromium,firefox,webkit"
        : (env.PH_BROWSER ?? "chromium"),
    },
  );
  lane = "archive";
  add(
    "Reusable Connect compiler archive",
    node,
    ["crates/ph-connect/tests/shell.mjs"],
    {
      PH_BROWSER: full
        ? "chromium,firefox,webkit"
        : (env.PH_BROWSER ?? "chromium"),
    },
  );
  // Generated projects share one Cargo target and binary names.
  lane = "projects";
  add(
    "Generated Rust web editors",
    node,
    ["crates/ph-connect/tests/rust.mjs"],
    {
      PH_BROWSER: full
        ? "chromium,firefox,webkit"
        : (env.PH_BROWSER ?? "chromium"),
    },
  );
  lane = "sites";
  add(
    "Rust project tracker on the web",
    node,
    ["crates/ph-connect/tests/tracker.mjs"],
    {
      PH_BROWSER: full
        ? "chromium,firefox,webkit"
        : (env.PH_BROWSER ?? "chromium"),
    },
  );
  add(
    "Connect from approved packages",
    node,
    ["crates/ph-connect/tests/site.mjs", "--composed"],
    { PH_BROWSER: "chromium" },
  );
  add(
    "Connect from a conventional editors array",
    node,
    ["crates/ph-connect/tests/site.mjs", "--composed", "--discover"],
    { PH_BROWSER: "chromium" },
  );
  add("Rust npm package in a browser", node, ["interop/npm.mjs", "--browser"], {
    PH_BROWSER: full
      ? "chromium,firefox,webkit"
      : (env.PH_BROWSER ?? "chromium"),
  });
  play("Operations", "operations.mjs");
}
const desktop = profiles.has("desktop");
lane = "projects";
if (profiles.has("projects")) {
  play("Typed Rust consumer", "bindings.mjs");
  play("Generated notes", "starter.mjs");
  if (desktop) lane = DISPLAY;
  play(
    "Generated tracker",
    "tracker-starter.mjs",
    ...(desktop ? ["--desktop"] : []),
  );
}
lane = DISPLAY;
if (desktop) {
  const screenshot = (name) => join(target, "verification", name + ".png");
  add("Native desktop", exe("ph-desktop"), [
    "--smoke-test",
    screenshot("native"),
  ]);
  const exports = join(target, "verification", "exports");
  rmSync(exports, { recursive: true, force: true });
  mkdirSync(exports, { recursive: true });
  add("Export a document twice", exe("ph-desktop"), [
    "--smoke-export",
    exports,
    "--smoke-test",
    screenshot("export"),
  ]);
  add("Account panel", exe("ph-desktop"), [
    "--smoke-account",
    "--smoke-test",
    screenshot("account"),
  ]);
  add("Share a document", exe("ph-desktop"), [
    "--smoke-sharing",
    "--smoke-test",
    screenshot("sharing"),
  ]);
  add("Share in a small window", exe("ph-desktop"), [
    "--smoke-sharing",
    "--width",
    "720",
    "--height",
    "520",
    "--smoke-test",
    screenshot("sharing-small"),
  ]);
  play("Offline tracker", "tracker.mjs");
  if (
    profiles.has("browser") &&
    ["darwin", "linux", "win32"].includes(process.platform)
  ) {
    play("Desktop Connect and original host lifecycle", "window.mjs");
  }
  if (["darwin", "win32", "linux"].includes(process.platform)) {
    play("Links and downloads of a desktop window", "window-bridge.mjs");
    js(
      "Build React editor",
      "crates/ph-desktop/js/bundle.mjs",
      "./crates/ph-desktop/tests/editor.tsx",
      "SprintEditor",
      "lab/sprint",
      "target/editor",
      "--read-drive",
    );
    add("Embedded TypeScript editor", exe("ph-desktop"), [
      "--package",
      "target/editor/powerhouse.json",
      "--smoke-test",
      screenshot("react"),
    ]);
    play("Installed TypeScript desktop package", "import.mjs", "--desktop");
  } else
    console.info(
      "This desktop platform supports native editors. The Wry profile runs on macOS, Windows or Linux with X11.",
    );
}
if (!tests.length) throw Error("No checks selected.");
const dir = join(target, "verification");
mkdirSync(dir, { recursive: true });
const report = {
  profiles: [...profiles],
  platform: process.platform,
  architecture: process.arch,
  node: process.version,
  reference: JSON.parse(readFileSync("package.json", "utf8")).dependencies[
    "@powerhousedao/reactor"
  ],
  startedAt: new Date().toISOString(),
  steps: [],
};
const destination = join(dir, reportFile);
const jobs = Number(
  values.jobs ??
    Math.min(5, Math.max(1, Math.floor(availableParallelism() / 3))),
);
if (!Number.isInteger(jobs) || jobs < 1)
  throw Error("--jobs needs a positive integer");
report.jobs = jobs;
const logs = join(dir, "steps");
mkdirSync(logs, { recursive: true });
const running = new Set();
for (const signal of ["SIGINT", "SIGTERM"])
  process.once(signal, () => {
    for (const child of running) child.kill(signal);
    process.exit(signal === "SIGINT" ? 130 : 143);
  });
const order = new Map(tests.map((test, index) => [test, index]));
let failed = false;
/** The tests that Cargo ran, or nothing if a file that was asked for had none. */
function executed(log, args) {
  const ran = [...log.matchAll(/^test (.+) \.\.\. ok$/gm)].map(
    ([, name]) => name,
  );
  const files = args.filter((arg) => arg.endsWith("::"));
  const all = files.every((file) => ran.some((name) => name.startsWith(file)));
  return all ? ran : [];
}
async function runStep(test, overlapped) {
  const { name, bin, args, extra } = test;
  // A plain `cargo test` skips these tests, so the output names each one.
  const named = args.includes("--ignored");
  const label = "[" + (order.get(test) + 1) + "/" + tests.length + "] " + name;
  const log = join(
    logs,
    String(order.get(test) + 1).padStart(3, "0") +
      "-" +
      name.replace(/[^a-z0-9]+/gi, "-").toLowerCase() +
      ".log",
  );
  if (!overlapped) console.log("\n" + label);
  const output = overlapped || named ? openSync(log, "w") : undefined;
  const begin = performance.now();
  let status = await new Promise((done) => {
    // An occluded native window can stop receiving redraws, including
    // the in-window timeout. Bound this one disposable process as well.
    // A script that hangs, for example in a browser, fails after 30 minutes.
    // The builds and the tests of Cargo can take longer on a new machine.
    const limits = { [exe("ph-desktop")]: 90_000, [node]: 30 * 60_000 };
    const timeout = limits[bin];
    const child = spawn(bin, args, {
      env: { ...env, ...extra },
      stdio: output ? ["ignore", output, output] : "inherit",
      timeout,
    });
    running.add(child);
    const finish = (code) => {
      running.delete(child);
      done(code);
    };
    child.on("error", (error) => {
      console.error(error.message);
      finish(1);
    });
    child.on("exit", (code, signal) => finish(signal ? 128 : (code ?? 1)));
  });
  if (output) closeSync(output);
  const ran = named && !status ? executed(readFileSync(log, "utf8"), args) : [];
  if (named && !status && !ran.length) {
    console.error("Cargo ran none of the ignored tests of " + name);
    status = 1;
  }
  const elapsedMs = Math.round(performance.now() - begin);
  report.steps.push({
    name,
    status: status ? "FAIL" : "PASS",
    elapsedMs,
    lane: test.lane,
    ...(named ? { tests: ran } : {}),
  });
  report.complete = report.steps.length === tests.length;
  writeFileSync(destination, JSON.stringify(report, null, 2) + "\n");
  if (overlapped)
    console.log(
      (status ? "FAIL " : "PASS ") +
        label +
        " " +
        Math.round(elapsedMs / 1000) +
        "s",
    );
  for (const test of ran) console.log("     ran " + test);
  if (status) {
    failed = true;
    process.exitCode = 1;
    if (output) console.error(whatFailed(readFileSync(log, "utf8")));
    console.error("FAILED " + name + (output ? " " + log : ""));
  }
}
/** The end of a log, and before it each check that failed further up. */
function whatFailed(log) {
  const lines = log.split("\n");
  const end = Math.max(0, lines.length - 40);
  const parts = [];
  for (let n = 0; n < end; n++)
    if (lines[n].startsWith("FAIL ")) {
      parts.push(...lines.slice(n, Math.min(n + 15, end)), "...");
      n += 14;
    }
  return [...parts, ...lines.slice(end)].join("\n");
}
const stopped = () => failed && !values["keep-going"];
async function runLane(steps, overlapped) {
  for (const test of steps) {
    if (stopped()) return;
    await runStep(test, overlapped);
  }
}
const lanes = new Map();
for (const test of tests)
  lanes.set(test.lane, [...(lanes.get(test.lane) ?? []), test]);
const [builds, beside, windows] = [BUILD, BESIDE, DISPLAY].map((name) => {
  const steps = lanes.get(name) ?? [];
  lanes.delete(name);
  return steps;
});
if (jobs > 1)
  await Promise.all([runLane(builds, false), runLane(beside, true)]);
else for (const steps of [builds, beside]) await runLane(steps, false);
// Start the longest lanes first so the short ones fill the gaps.
const pending = [...lanes.values()].sort((a, b) => b.length - a.length);
await Promise.all(
  Array.from({ length: Math.min(jobs, pending.length) }, async () => {
    while (pending.length) await runLane(pending.shift(), jobs > 1);
  }),
);
await runLane(windows, false);
report.steps.sort(
  (a, b) =>
    tests.findIndex((t) => t.name === a.name) -
    tests.findIndex((t) => t.name === b.name),
);
writeFileSync(destination, JSON.stringify(report, null, 2) + "\n");
console.log(
  "\n" +
    report.steps.filter((s) => s.status === "PASS").length +
    "/" +
    tests.length +
    " steps passed. " +
    destination,
);
