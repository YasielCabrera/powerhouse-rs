#!/usr/bin/env node
// Follows docs/install.md on a computer without a checkout: a new container
// installs the programs from the Git repository, makes a project and tests it.
// The container and the copy of the project are removed at the end.
//   node scripts/install.mjs REVISION [REPOSITORY]
// REVISION is a full commit. REPOSITORY is the public one, or a bare
// repository on this computer, to try a commit that is not pushed.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, realpathSync } from "node:fs";
import { fileURLToPath } from "node:url";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const [
  revision,
  repository = "https://github.com/YasielCabrera/powerhouse-rs",
] = process.argv.slice(2);
assert.match(revision ?? "", /^[0-9a-f]{40}$/, "name a commit of the SDK");
const [, compiler] = /^channel = "(.+)"$/m.exec(
  readFileSync("rust-toolchain.toml", "utf8"),
);
const local = existsSync(repository);
const url = local ? "file:///sdk.git" : repository;
// The commands of the guide, so that the guide cannot differ from this check.
const guide = readFileSync("docs/install.md", "utf8");
const block = (name) => {
  const found = new RegExp("<!-- " + name + " -->\n+```sh\n([^]*?)```").exec(
    guide,
  );
  assert(found, "docs/install.md has no block " + name);
  // The container has no sudo, and its user is root.
  return found[1].replaceAll("sudo ", "");
};
const install = block("install")
  .replace("https://github.com/YasielCabrera/powerhouse-rs", url)
  .replace(/--rev \w+/, "--rev " + revision);
assert(install.includes(url) && install.includes(revision));
const script = `set -eu
. /etc/os-release
echo "== $PRETTY_NAME"
${block("debian")}
${install}
${block("project")}
for manifest in Cargo.toml web/Cargo.toml; do
  if grep -n 'path = "/' "$manifest"; then exit 1; fi
  grep -c 'git = "${url}", rev = "${revision}"' "$manifest"
done
ph-switchboard --version
ph-rs generate document-model task
cargo test --quiet --all-features
# The files of the SDK are there, and this names the packages that are not.
if error="$(ph-rs worker src/lib.rs --output worker 2>&1)"; then exit 1; fi
echo "$error"
case "$error" in *"npm ci --ignore-scripts"*) ;; *) exit 1 ;; esac
`;
// As an argument, because a program could read the rest of a script on stdin.
const mount = local
  ? ["--volume", realpathSync(repository) + ":/sdk.git:ro"]
  : [];
execFileSync(
  "docker",
  [
    ...["run", "--rm", "--init", ...mount],
    ...["--env", "CARGO_BUILD_JOBS", "--env", "CARGO_TERM_COLOR"],
    ...["rust:" + compiler + "-slim-trixie", "bash", "-c", script],
  ],
  { stdio: ["ignore", "inherit", "inherit"] },
);
console.log("PASS a new computer installed the programs and tested a project");
