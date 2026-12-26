#!/usr/bin/env node
// The test files of a crate are modules of one program, tests/all.rs, because
// each program has to be linked and started. Cargo does not notice a file that
// no program names, so its tests would never run.
import { existsSync, globSync, readFileSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
// Their files are programs for WebAssembly, which start on their own.
const ALONE = ["crates/ph-rt/tests", "crates/ph-connect-worker/tests"];
const problems = [];
const folders = Map.groupBy(globSync("crates/*/tests/*.rs").sort(), dirname);
for (const [folder, files] of folders) {
  const all = join(folder, "all.rs");
  if (ALONE.map((path) => join(path)).includes(folder)) continue;
  if (!existsSync(all)) {
    if (files.length > 1)
      problems.push(
        `${folder} has ${files.length} programs. Merge them in ${all}, as the other crates do.`,
      );
    continue;
  }
  const text = readFileSync(all, "utf8");
  const manifest = readFileSync(join(folder, "../Cargo.toml"), "utf8");
  // A file that is a program of its own has an entry in the manifest.
  const own = (file) => manifest.includes(`path = "tests/${basename(file)}"`);
  for (const file of files.filter((file) => !own(file)))
    if (!new RegExp(`^mod ${basename(file, ".rs")};$`, "m").test(text))
      problems.push(`${all} does not name ${file}, so its tests do not run.`);
}
for (const problem of problems) console.error(problem);
if (problems.length) process.exit(1);
