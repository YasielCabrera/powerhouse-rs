// Runs the tests of `hosts.rs` as WebAssembly in Node. The test runner is part
// of the wasm-bindgen CLI and lies next to its program.
import { spawnSync } from "node:child_process";
import { program } from "../../ph-connect-worker/js/bindgen.mjs";

const runner = program().replace(/(\.exe)?$/, "-test-runner$1");
const target = "wasm32-unknown-unknown";
// A list, so that the path can have spaces.
const config = `target.${target}.runner=[${JSON.stringify(runner)}]`;
const { error, status } = spawnSync(
  "cargo",
  `test --locked -p ph-rt --test hosts --target ${target} --config`
    .split(" ")
    .concat(config),
  { stdio: "inherit" },
);
if (error) throw error;
process.exitCode = status ?? 1;
