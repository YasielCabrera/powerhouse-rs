#!/usr/bin/env node
// Builds the container images and runs docker/compose.yml the way an operator
// does. crates/ph-worker/tests/container.mjs has the companion together with a
// Worker. Every container, volume and network of the check is removed at the end.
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
import { request } from "node:https";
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
for (const file of ["docker/Dockerfile", "docker/companion.Dockerfile"])
  for (const line of [`FROM rust:${compiler}-`, `RUSTUP_TOOLCHAIN=${compiler}`])
    assert(text(file).includes(line), `${file} lacks ${line}`);

const docker = (...args) =>
  execFileSync("docker", args, { encoding: "utf8", maxBuffer: 1 << 26 }).trim();
const image = values.image ?? "powerhouse-switchboard";
function build(file, image, ...options) {
  const args = ["build", "-f", file, "-t", image, ...options, "."];
  const { status } = spawnSync("docker", args, { stdio: "inherit" });
  assert.equal(status, 0, `${file} did not build`);
}
const companion = "powerhouse-companion";
const slim = "powerhouse-switchboard:slim";
if (!values.image) {
  build("docker/Dockerfile", image);
  build("docker/Dockerfile", slim, "--target", "slim");
  // It takes the crates that the first build has compiled.
  build("docker/companion.Dockerfile", companion);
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
const httpPort = await freePort();
const httpsPort = await freePort();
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
  const files = [
    "docker/compose.yml",
    ...(https ? ["docker/compose.https.yml"] : []),
    join(root, "check.yml"),
  ];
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
      ...(https
        ? {
            SWITCHBOARD_DOMAIN: domain,
            CONNECT_DOMAIN: connectDomain,
            PH_ALLOW_PUBLIC_OPEN: "true",
            HTTP_PORT: httpPort,
            HTTPS_PORT: httpsPort,
            PH_SWITCHBOARD_ORIGINS: `https://${connectDomain}:${httpsPort}`,
            PH_SWITCHBOARD_PUBLIC_URL: `https://${domain}:${httpsPort}`,
          }
        : {
            PH_SWITCHBOARD_ORIGINS: connect,
            PH_SWITCHBOARD_PUBLIC_URL: url,
          }),
    },
  });
  assert.equal(run.status, 0, `compose ${args[0]}: ${run.stderr}`);
  return run.stdout.trim();
};
/** Registries fail now and then, and that says nothing about the image. */
async function pull(...services) {
  for (let tries = 3; ; await sleep(10_000))
    try {
      return compose("pull", "--quiet", "--policy", "missing", ...services);
    } catch (error) {
      if (!--tries) throw error;
      console.log(`again: ${error.message}`);
    }
}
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
// Caddy makes its own certificate for these names. Not every system finds them.
const domain = "switchboard.localhost";
const connectDomain = "connect.localhost";
let https = null;
/** A request to Caddy, which checks its certificate. */
function secure(host, path, headers = {}, body) {
  const { port, ca } = https;
  return new Promise((resolve, reject) => {
    const sent = request({
      ...{ host: "127.0.0.1", port, path, ca, servername: host },
      method: body ? "POST" : "GET",
      headers: { host: `${host}:${port}`, ...headers },
    });
    sent.on("error", reject);
    sent.on("upgrade", (response, socket) => {
      socket.destroy();
      resolve({ status: response.statusCode, headers: response.headers });
    });
    sent.on("response", async (response) => {
      let text = "";
      for await (const part of response) text += part;
      resolve({ status: response.statusCode, headers: response.headers, text });
    });
    sent.end(body);
  });
}
const passed = (text) => console.log("ok " + text);

/** The companion without a Worker. Only its token opens a connection. */
async function runCompanion() {
  const secret = randomBytes(32).toString("hex");
  const args = ["run", "--detach", "--publish", "127.0.0.1::8788"];
  args.push("--env", "PH_EXTENSION_HOST_TOKEN=" + secret, companion);
  const container = docker(...args);
  try {
    const address = docker("port", container, "8788/tcp").split("\n")[0];
    await until("the companion does not answer", async () => {
      const { status } = await fetch(`http://${address}/`);
      return status === 401;
    });
    assert.equal(docker("exec", container, "id", "-u"), "1000");
    assert.match(docker("exec", container, "node", "--version"), /^v24\./);
    docker("stop", "--time", "20", container);
    const [{ State: state }] = JSON.parse(docker("inspect", container));
    assert.equal(state.ExitCode, 0);
    const { stdout, stderr } = spawnSync("docker", ["logs", container], {
      encoding: "utf8",
    });
    assert(!(stdout + stderr).includes(secret), "the log has the token");
    const size = Number(docker("inspect", "-f", "{{.Size}}", companion));
    return `the companion answers without root and stops cleanly, ${Math.round(size / 1e6)} MB`;
  } finally {
    docker("rm", "--force", container);
  }
}

/** The image without Node, on a root file system that nobody can write. */
async function runSlim() {
  const name = `${project}-slim`;
  const start = () => {
    const args = ["run", "--detach", "--name", name, "--read-only"];
    args.push("--tmpfs", "/tmp", "--volume", `${name}:/data`);
    args.push("--env", "PH_ALLOW_PUBLIC_OPEN=true");
    docker(...args, "--publish", "127.0.0.1::4001", slim);
    const url = `http://${docker("port", name, "4001/tcp").split("\n")[0]}`;
    return async (query) => {
      const response = await fetch(`${url}/graphql`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ query }),
      });
      const { data, errors } = await response.json();
      assert(!errors, JSON.stringify(errors));
      return data;
    };
  };
  try {
    let ask = start();
    await until("the image without Node does not answer", () =>
      ask("{__typename}"),
    );
    const type = "powerhouse/document-drive";
    const { id } = (
      await ask(`mutation{createEmptyDocument(documentType:"${type}"){id}}`)
    ).createEmptyDocument;
    docker("stop", "--time", "20", name);
    const [{ State: state }] = JSON.parse(docker("inspect", name));
    assert.equal(state.ExitCode, 0);
    // Docker counts an image in several ways. This one is its files.
    const files = spawnSync(
      "sh",
      ["-c", `docker export "$1" | wc -c`, "sh", name],
      { encoding: "utf8" },
    );
    const size = Number(files.stdout) / 1e6;
    assert(size > 10 && size < 120, `the image has ${size} MB`);
    docker("rm", name);
    ask = start();
    await until("the document is lost", async () => {
      const found = await ask(`{document(identifier:"${id}"){document{id}}}`);
      return found.document.document.id === id;
    });
    return `the image without Node keeps its documents, ${Math.round(size)} MB`;
  } finally {
    spawnSync("docker", ["rm", "--force", name]);
    spawnSync("docker", ["volume", "rm", "--force", name]);
  }
}

try {
  if (!values.image) {
    passed(await runCompanion());
    passed(await runSlim());
  }
  await pull("postgres", "connect", "prometheus");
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

  https = { port: httpsPort };
  await pull("caddy");
  compose("up", "--detach", "--wait", "--no-build");
  const authority = "/data/caddy/pki/authorities/local/root.crt";
  await until("Caddy has no certificate", () => {
    https.ca = compose("exec", "-T", "caddy", "cat", authority);
    return https.ca.includes("BEGIN CERTIFICATE");
  });
  const origin = `https://${connectDomain}:${httpsPort}`;
  const publicUrl = `https://${domain}:${httpsPort}`;
  await until("no answer over HTTPS", async () => {
    return (await secure(domain, "/ready")).status === 200;
  });
  const answer = await secure(
    domain,
    "/graphql",
    { "content-type": "application/json", origin },
    JSON.stringify({ query: '{hello(name:"proxy")}' }),
  );
  assert.match(JSON.parse(answer.text).data.hello, /^Hello proxy/);
  assert.equal(answer.headers["access-control-allow-origin"], origin);
  const upgraded = await secure(domain, "/graphql/subscriptions", {
    connection: "Upgrade",
    upgrade: "websocket",
    origin,
    "sec-websocket-version": "13",
    "sec-websocket-key": randomBytes(16).toString("base64"),
    "sec-websocket-protocol": "graphql-transport-ws",
  });
  assert.equal(upgraded.status, 101);
  // A drive link has the address that the browser used.
  const drive = JSON.parse((await secure(domain, "/d/" + id)).text);
  assert(drive.graphqlEndpoint.startsWith(publicUrl), JSON.stringify(drive));
  const site = await secure(connectDomain, "/powerhouse.config.json");
  const drives = JSON.parse(site.text).connect.drives;
  assert.equal(drives.defaultDrives[0].url, publicUrl);
  passed("Caddy serves the server, its WebSocket and Connect over HTTPS");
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
