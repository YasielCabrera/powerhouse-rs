import {
  mkdtemp,
  copyFile,
  mkdir,
  rm,
  writeFile,
  readFile,
  appendFile,
} from "node:fs/promises";
import { resolve, join } from "node:path";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import assert from "node:assert/strict";
const root = resolve(".");
const target = resolve("target");
const ph = join(
  target,
  "debug",
  process.platform === "win32" ? "ph-rs.exe" : "ph-rs",
);
const cwd = await mkdtemp(join(target, "ph-bindings-"));
const command = (...args) =>
  promisify(execFile)(ph, args, { cwd, timeout: 60000 });
try {
  await mkdir(join(cwd, "src"));
  await command(
    "package",
    "import",
    join(root, "crates/ph-model-js/tests/fixtures/family.ts"),
    "tracking",
    "--name",
    "@sample/quota",
  );
  await command(
    "package",
    "import",
    join(root, "interop/typed-client/shapes.ts"),
    "drawings",
    "--name",
    "@sample/drawing",
  );
  const guest = join(
    target,
    "wasm32-unknown-unknown/release/examples/board_model.wasm",
  );
  await command(
    "package",
    "export-npm",
    guest,
    "boards",
    "--name",
    "@sample/board",
  );
  const codegen = (dir, model, name, ...extra) =>
    command(
      "--no-examples",
      "--package",
      dir + "/powerhouse.json",
      "bindings",
      model,
      "-o",
      "src/" + name + ".rs",
      ...extra,
    );
  await codegen("tracking", "example/quota", "quota_v1", "--version", "1");
  const latest = (...args) =>
    codegen("tracking", "example/quota", "quota", ...args);
  await latest();
  await latest("--check");
  await appendFile(join(cwd, "src/quota.rs"), "// changed");
  await assert.rejects(latest("--check"), /stale bindings/);
  await latest();
  await latest("--check");
  await writeFile(join(cwd, "src/manual.rs"), "// keep");
  await assert.rejects(
    codegen("tracking", "example/quota", "manual"),
    /hand-written file/,
  );
  assert.equal(await readFile(join(cwd, "src/manual.rs"), "utf8"), "// keep");
  await codegen("boards", "lab/board", "board");
  await codegen("drawings", "example/drawing", "drawing");
  await copyFile("interop/typed-client/main.rs", join(cwd, "src/main.rs"));
  await copyFile("Cargo.lock", join(cwd, "Cargo.lock"));
  await writeFile(
    join(cwd, "Cargo.toml"),
    `[package]
name="ph-typed-demo"
version="0.0.1"
edition="2024"
publish=false

[workspace]
resolver="3"

[dependencies]
anyhow="1"
tokio={version="1",features=["macros","rt-multi-thread"]}
serde={version="1",features=["derive"]}
serde_json="1"
ph-sdk={path=` +
      JSON.stringify(join(root, "crates/ph-sdk")) +
      `}
ph-runtime={path=` +
      JSON.stringify(join(root, "crates/ph-runtime")) +
      `}
[profile.dev]
debug=0
incremental=false
`,
  );
  const result = await promisify(execFile)(
    "cargo",
    ["run", "--offline", "--message-format", "short"],
    {
      cwd,
      env: { ...process.env, CARGO_TARGET_DIR: target },
      timeout: 600000,
      maxBuffer: 4 * 1024 * 1024,
    },
  );
  console.log(result.stdout.trim());
} finally {
  await rm(cwd, { recursive: true, force: true });
}
