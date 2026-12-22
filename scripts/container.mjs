#!/usr/bin/env node
// Builds the container image and runs docker/compose.yml the way an operator
// does. Every container, volume and network of the check is removed at the end.
//   node scripts/container.mjs [--image NAME]
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import {
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const { values } = parseArgs({ options: { image: { type: "string" } } });
const text = (path) => readFileSync(path, "utf8");
const [, compiler] = text("rust-toolchain.toml").match(/channel = "(.+)"/);
for (const line of [`FROM rust:${compiler}-`, `RUSTUP_TOOLCHAIN=${compiler}`])
  assert(text("docker/Dockerfile").includes(line), `missing ${line}`);

const docker = (...args) =>
  execFileSync("docker", args, { encoding: "utf8", maxBuffer: 1 << 26 }).trim();
const image = values.image ?? "powerhouse-switchboard";
if (!values.image) {
  const args = ["build", "-f", "docker/Dockerfile", "-t", image, "."];
  const { status } = spawnSync("docker", args, { stdio: "inherit" });
  assert.equal(status, 0, "the image did not build");
}

async function freePort() {
  const server = createServer().listen(0, "127.0.0.1");
  await new Promise((resolve) => server.once("listening", resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return String(port);
}
async function until(what, done) {
  const end = Date.now() + 60_000;
  let last;
  while (Date.now() < end) {
    try {
      if (await done()) return;
    } catch (error) {
      last = error;
    }
    await sleep(250);
  }
  throw new Error(what, { cause: last });
}

const root = mkdtempSync(join(tmpdir(), "ph-container-"));
const project = "ph-check-" + randomBytes(4).toString("hex");
const token = randomBytes(32).toString("hex");
const port = await freePort();
const connectPort = await freePort();
const connect = `http://localhost:${connectPort}`;
const url = `http://localhost:${port}`;
const write = (name, value) =>
  writeFileSync(
    join(root, name),
    typeof value === "string" ? value : JSON.stringify(value),
    // The users in the containers must be able to read the files.
    { mode: 0o644 },
  );

// A TypeScript package gets into the container as a folder with its approved
// manifest and a settings file that names it.
mkdirSync(join(root, "hello"), { mode: 0o755 });
copyFileSync("docker/check/hello.ts", join(root, "hello/hello.ts"));
write("hello/powerhouse.json", {
  formatVersion: 1,
  hostApi: 1,
  name: "@check/hello",
  artifacts: [
    {
      path: "hello.ts",
      sha256: createHash("sha256")
        .update(readFileSync("docker/check/hello.ts"))
        .digest("hex"),
    },
  ],
  requires: [],
  models: [],
  extensions: [
    { kind: "subgraph", path: "hello.ts", export: "Hello", options: {} },
  ],
});
write("switchboard.json", {
  node: { documentDrive: true, packages: ["/packages/hello/powerhouse.json"] },
});
write("token", token);
write("prometheus.yml", {
  global: { scrape_interval: "1s" },
  scrape_configs: [
    {
      job_name: "switchboard",
      authorization: { credentials_file: "/etc/prometheus/token" },
      static_configs: [{ targets: ["switchboard:9464"] }],
    },
  ],
});
// JSON is YAML, too.
write("check.yml", {
  services: {
    switchboard: {
      image,
      pull_policy: "never",
      environment: {
        PH_SWITCHBOARD_CONFIG: "/packages/switchboard.json",
        PH_METRICS_ADDRESS: "0.0.0.0:9464",
        PH_METRICS_TOKEN: token,
        // Nobody listens there. The server must start with both clients.
        SENTRY_DSN: "http://key@127.0.0.1:9/1",
        PH_OTEL_ENDPOINT: "http://127.0.0.1:9",
      },
      volumes: [
        `${root}/hello:/packages/hello:ro`,
        `${root}/switchboard.json:/packages/switchboard.json:ro`,
      ],
    },
    prometheus: {
      image: "prom/prometheus:v3.5.0",
      volumes: [
        `${root}/prometheus.yml:/etc/prometheus/prometheus.yml:ro`,
        `${root}/token:/etc/prometheus/token:ro`,
      ],
    },
  },
});
write("check.env", "");

const compose = (...args) => {
  const files = ["docker/compose.yml", join(root, "check.yml")];
  const options = [
    "--project-name",
    project,
    "--env-file",
    `${root}/check.env`,
  ];
  for (const file of files) options.push("--file", file);
  const run = spawnSync("docker", ["compose", ...options, ...args], {
    encoding: "utf8",
    env: {
      ...process.env,
      POSTGRES_PASSWORD: randomPassword,
      SWITCHBOARD_PORT: port,
      CONNECT_PORT: connectPort,
      PH_SWITCHBOARD_ORIGINS: connect,
      PH_SWITCHBOARD_PUBLIC_URL: url,
    },
  });
  assert.equal(run.status, 0, `compose ${args[0]}: ${run.stderr}`);
  return run.stdout.trim();
};
const randomPassword = randomBytes(24).toString("hex");
async function graphql(query, headers = {}) {
  const response = await fetch(`${url}/graphql`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ query }),
  });
  const { data, errors } = await response.json();
  assert(!errors, JSON.stringify(errors));
  return { data, headers: response.headers };
}
const passed = (text) => console.log("ok " + text);

try {
  compose("up", "--detach", "--wait", "--wait-timeout", "180", "--no-build");
  const server = compose("ps", "--quiet", "switchboard");
  assert.equal(docker("exec", server, "id", "-u"), "1000");
  passed("PostgreSQL, Switchboard and Connect are healthy, without root");

  const page = await fetch(connect);
  assert.match(await page.text(), /<html/);
  const settings = await (
    await fetch(`${connect}/powerhouse.config.json`)
  ).json();
  assert.equal(settings.connect.drives.defaultDrives[0].url, url);
  const { headers } = await graphql("{__typename}", { origin: connect });
  assert.equal(headers.get("access-control-allow-origin"), connect);
  passed("Connect has the address of the server and may use it");

  const { hello } = (await graphql('{hello(name:"operator")}')).data;
  assert.match(hello, /^Hello operator, from Node v24\./);
  passed("a TypeScript package with a subgraph runs");

  const type = "powerhouse/document-drive";
  const created = await graphql(
    `mutation{createEmptyDocument(documentType:"${type}"){id}}`,
  );
  const { id } = created.data.createEmptyDocument;
  const stored = async () => {
    const found = await graphql(`{document(identifier:"${id}"){document{id}}}`);
    return found.data.document.document.id === id;
  };
  assert(await stored());

  await until("Prometheus has no values", async () => {
    const query = 'up{job="switchboard"} == 1 and on() powerhouse_queue_depth';
    const path = "/api/v1/query?query=" + encodeURIComponent(query);
    const args = ["wget", "-qO-", `http://127.0.0.1:9090${path}`];
    const answer = JSON.parse(compose("exec", "-T", "prometheus", ...args));
    return answer.data.result.length > 0;
  });
  const { status } = await fetch(`${url}/metrics`);
  assert.equal(status, 403, "the public address shows the metrics");
  passed("Prometheus scrapes the server with a static token");

  // An open subscription must not hold up the stop.
  const socket = new WebSocket(
    `ws://localhost:${port}/graphql/subscriptions`,
    "graphql-transport-ws",
  );
  await new Promise((resolve, reject) => {
    socket.onopen = resolve;
    socket.onerror = reject;
  });
  const started = Date.now();
  compose("stop", "switchboard");
  const seconds = (Date.now() - started) / 1000;
  const state = JSON.parse(docker("inspect", server))[0].State;
  assert.equal(state.ExitCode, 0);
  assert(seconds < 30, `the stop took ${seconds} seconds`);
  passed(`a stop request ends the server cleanly in ${seconds.toFixed(1)} s`);

  compose("up", "--detach", "--wait", "--no-build", "--force-recreate");
  await until("the document is lost", stored);
  passed("a document is present after the container was replaced");
} catch (error) {
  try {
    console.error(compose("logs", "--no-color", "--tail", "50"));
  } catch {
    // The first error matters more.
  }
  throw error;
} finally {
  try {
    compose("down", "--volumes", "--remove-orphans", "--timeout", "5");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}
