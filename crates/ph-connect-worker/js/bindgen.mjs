import { existsSync, readFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { resolve } from "node:path";

/** The installed program, if it has the version of the lockfile. */
export function program() {
  const bin = resolve("target/verification/tools/bin/wasm-bindgen");
  const cli =
    process.env.WASM_BINDGEN ?? (existsSync(bin) ? bin : "wasm-bindgen");
  const version = readFileSync("Cargo.lock", "utf8").match(
    /name = "wasm-bindgen"\nversion = "([^"]+)"/,
  )[1];
  try {
    const output = execFileSync(cli, ["--version"], { encoding: "utf8" });
    if (output.trim().split(/\s+/).pop() !== version)
      throw new Error("version mismatch");
  } catch {
    throw new Error(
      "Install the matching CLI with cargo install --locked wasm-bindgen-cli --version " +
        version,
    );
  }
  return cli;
}

export function bindings(wasm, target, name) {
  execFileSync(
    program(),
    [
      "--remove-name-section",
      "--target",
      "web",
      "--out-dir",
      target,
      "--out-name",
      name,
      wasm,
    ],
    { stdio: "inherit" },
  );
}
