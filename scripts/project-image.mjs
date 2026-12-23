#!/usr/bin/env node
// Builds the image of a new project and starts it with a volume, the way its
// README.md says. The project, the container, the volume and the image are
// removed at the end. It needs target/debug/ph-rs.
//   node scripts/project-image.mjs REVISION
// REVISION is a commit or a tag of the public repository of this SDK.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const [revision] = process.argv.slice(2);
assert(revision, "name a revision of the SDK");
const root = mkdtempSync(join(tmpdir(), "ph-project-image-"));
const project = join(root, "team-notes");
const name = "ph-check-" + randomBytes(4).toString("hex");
const run = (command, args, options) =>
  execFileSync(command, args, { encoding: "utf8", ...options });
const ph = (...args) => run("target/debug/ph-rs", args);
const docker = (...args) => run("docker", args).trim();
const remove = (...args) => {
  try {
    run("docker", args, { stdio: "ignore" });
  } catch {
    // It does not exist.
  }
};

/// Start the container and wait until it is healthy. Returns its GraphQL API.
async function start() {
  const options = ["--detach", "--init", "--name", name];
  // Docker chooses a free port.
  const network = ["-p", "127.0.0.1::4001", "-e", "PH_ALLOW_PUBLIC_OPEN=true"];
  docker("run", ...options, ...network, "-v", name + ":/data", name);
  const state = () =>
    docker("inspect", "--format", "{{.State.Health.Status}}", name);
  const end = Date.now() + 60_000;
  while (state() !== "healthy") {
    if (Date.now() > end) {
      run("docker", ["logs", name], { stdio: "inherit" });
      throw new Error("the container is " + state());
    }
    await sleep(500);
  }
  const url = "http://" + docker("port", name, "4001/tcp").split("\n")[0];
  const health = await fetch(url + "/health");
  assert.equal(health.status, 200);
  return async (query) => {
    const response = await fetch(url + "/graphql", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query }),
    });
    const { data, errors } = await response.json();
    assert.equal(errors, undefined, JSON.stringify(errors));
    return data;
  };
}

try {
  ph("init", project);
  ph("use", revision, "--project", project);
  run("docker", ["build", "--tag", name, project], { stdio: "inherit" });
  const count = "{ noteStats { count } }";
  const first = await start();
  assert.deepEqual(await first(count), { noteStats: { count: 0 } });
  await first(
    'mutation { createEmptyDocument(documentType: "team-notes/note") { id } }',
  );
  // A server that ends by itself gives its store back at once.
  docker("stop", name);
  docker("rm", name);
  // A new container continues with the documents of the volume.
  const second = await start();
  assert.deepEqual(await second(count), { noteStats: { count: 1 } });
  console.log("PASS the image of a generated project kept its documents");
} finally {
  remove("rm", "--force", name);
  remove("volume", "rm", name);
  remove("image", "rm", name);
  rmSync(root, { recursive: true, force: true });
}
