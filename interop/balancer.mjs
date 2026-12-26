// Two Rust servers behind the load balancer of TypeScript. The balancer is
// built from the reference source, which needs no build of its own. Only its
// list of servers and its number of processes are changed, and one check adds a
// line to its routes.
//   PH_TS_SOURCE=... node interop/balancer.mjs [--image NAME]
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { headNewDocument } from "@powerhousedao/shared/document-model";
import WebSocket from "ws";

const { values } = parseArgs({ options: { image: { type: "string" } } });
const image = values.image ?? "powerhouse-switchboard";
assert(process.env.PH_TS_SOURCE, "set PH_TS_SOURCE");
const source = join(process.env.PH_TS_SOURCE, "apps/switchboard-lb");
const nginx = "/usr/local/openresty/nginx";
const name = "ph-balancer-" + randomBytes(4).toString("hex");
const root = mkdtempSync(join(tmpdir(), "ph-balancer-"));
const servers = ["sb-1", "sb-2"];
const docker = (...args) =>
  execFileSync("docker", args, { encoding: "utf8", maxBuffer: 1 << 26 }).trim();
const run = (container, ...args) =>
  docker("run", "--detach", "--name", `${name}-${container}`, ...args);
const published = (container, port) =>
  "http://" + docker("port", `${name}-${container}`, String(port));

async function until(what, done) {
  const end = Date.now() + 60_000;
  let last;
  while (Date.now() < end) {
    try {
      const value = await done();
      if (value) return value;
    } catch (error) {
      last = error;
    }
    await sleep(100);
  }
  throw new Error(what, { cause: last });
}
const ready = (url, path) =>
  until(`${url} is not ready`, async () => (await fetch(url + path)).ok);
async function graphql(url, query, drive, variables) {
  const headers = { "content-type": "application/json" };
  if (drive) headers["drive-id"] = drive;
  const body = JSON.stringify({ query, variables });
  const response = await fetch(url + "/graphql", {
    method: "POST",
    headers,
    body,
  });
  return {
    status: response.status,
    upstream: response.headers.get("x-lb-upstream"),
    body: await response.json(),
  };
}
const create =
  "mutation($document:JSONObject!){createDocument(document:$document){id}}";
/** A new drive. Its ID comes from its header, so the client knows it first. */
function newDrive() {
  const versions = { "base-reducer": 3 };
  const module = reactorDriveDocumentModelModule;
  const drive = headNewDocument(module, {}, "v2-required", versions);
  // The module has no version, so TypeScript writes 0 here and 1 in the state.
  // A Rust server accepts only a draft with one version.
  const upgrade = drive.operations.document[1];
  upgrade.input.toVersion = upgrade.action.input.toVersion = 1;
  return drive;
}
const rename = (id, name) =>
  `mutation{renameDocument(documentIdentifier:"${id}",name:"${name}"){name}}`;
/** The names of the changed documents, over a connection that names a drive. */
async function changes(url, drive) {
  const socket = new WebSocket(
    url.replace("http", "ws") + "/graphql/subscriptions",
    "graphql-transport-ws",
    { headers: { "drive-id": drive } },
  );
  const names = [];
  const answers = new Set();
  socket.on("message", (data) => {
    const message = JSON.parse(data);
    answers.add(message.type);
    assert.notEqual(message.type, "error", String(data));
    if (message.type === "next")
      for (const document of message.payload.data.documentChanges.documents)
        names.push(document.name);
  });
  await new Promise((resolve, reject) => {
    socket.on("open", resolve);
    socket.on("error", reject);
  });
  socket.send('{"type":"connection_init"}');
  await until("no answer on the socket", () => answers.has("connection_ack"));
  const query = "subscription{documentChanges{type documents{name}}}";
  socket.send(
    JSON.stringify({ id: "1", type: "subscribe", payload: { query } }),
  );
  // The answer to a ping comes after the start of the subscription.
  socket.send('{"type":"ping"}');
  await until("no pong", () => answers.has("pong"));
  return { names, close: () => socket.close() };
}
const passed = (text) => console.log("PASS  " + text);

try {
  docker("network", "create", name);
  for (const server of servers) {
    // This container keeps the address when the server stops, so a connection
    // is refused at once, as on a host that still runs.
    run(
      server + "-host",
      ...["--network", name, "--network-alias", server],
      ...["--publish", "127.0.0.1::8080"],
      ...["--init", "--entrypoint", "sleep", image, "infinity"],
    );
    run(
      server,
      ...["--network", `container:${name}-${server}-host`],
      ...["--env", "PH_SWITCHBOARD_PORT=8080"],
      ...["--env", "PH_ALLOW_PUBLIC_OPEN=true"],
      ...[image, "--memory"],
    );
  }
  const direct = servers.map((server) => published(server + "-host", 8080));
  await Promise.all(direct.map((url) => ready(url, "/ready")));

  // Its Dockerfile downloads files from GitHub, which sometimes refuses them.
  for (let attempt = 1; ; attempt++)
    try {
      docker("build", "--quiet", "--target", "runtime", "--tag", name, source);
      break;
    } catch (error) {
      if (attempt === 4) throw error;
      await sleep(attempt * 20_000);
    }
  const upstreams = readFileSync(join(source, "conf/upstreams.conf"), "utf8");
  const third = "    server sb-3:8080 max_fails=0;\n";
  assert(upstreams.includes(third));
  writeFileSync(join(root, "upstreams.conf"), upstreams.replace(third, ""));
  // Each process takes turns on its own. With one of them the order is known.
  const main = readFileSync(join(source, "conf/nginx.conf"), "utf8");
  const processes = "worker_processes auto;\n";
  assert(main.includes(processes));
  writeFileSync(
    join(root, "nginx.conf"),
    main.replace(processes, "worker_processes 1;\n"),
  );
  const routes = readFileSync(join(source, "conf/routes.conf"), "utf8");
  const line = '        set $route_class "subscription";\n';
  assert(routes.includes(line));
  const pin =
    '        rewrite_by_lua_block { require("route").from_header() }\n';
  writeFileSync(join(root, "routes.conf"), routes.replace(line, line + pin));
  const balancer = async (container, files) => {
    const mounts = files.map(
      (file) => `--volume=${root}/${file}:${nginx}/conf/${file}:ro`,
    );
    const port = ["--publish", "127.0.0.1::8080"];
    run(container, "--network", name, ...port, ...mounts, name);
    const url = published(container, 8080);
    await ready(url, "/health");
    return url;
  };
  const shared = ["nginx.conf", "upstreams.conf"];
  const url = await balancer("lb", shared);
  const addresses = servers.map((server) => {
    const format = "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}";
    return docker("inspect", "-f", format, `${name}-${server}-host`) + ":8080";
  });

  // The ID of a drive selects its server. Create drives through the balancer
  // until each server has one.
  const drives = [];
  while (!drives[0] || !drives[1]) {
    const document = newDrive();
    const { id } = document.header;
    const answer = await graphql(url, create, id, { document });
    assert.equal(answer.status, 200, JSON.stringify(answer.body));
    assert.equal(
      answer.body.data?.createDocument.id,
      id,
      JSON.stringify(answer.body),
    );
    drives[addresses.indexOf(answer.upstream)] ??= id;
  }
  for (const [index, id] of drives.entries()) {
    for (let i = 0; i < 5; i++) {
      const query = `{document(identifier:"${id}"){document{id}}}`;
      const answer = await graphql(url, query, id);
      assert.equal(answer.status, 200);
      assert.equal(answer.upstream, addresses[index]);
      assert.equal(answer.body.data.document.document.id, id);
    }
  }
  passed("each server creates and serves its own drives");

  // The balancer sends a drive that no server has to one of them.
  for (const [index, id] of drives.entries()) {
    const other = await graphql(direct[1 - index], "{__typename}", id);
    assert.equal(other.status, 421);
  }
  const wrong = await graphql(url, "{__typename}", "no-such-drive");
  assert.equal(wrong.status, 421);
  assert.deepEqual(wrong.body, {
    error: "wrong-shard",
    driveId: "no-such-drive",
  });
  assert(addresses.includes(wrong.upstream));
  passed("a request with a wrong Drive-Id gets 421 through the balancer");

  for (const [index, id] of drives.entries()) {
    const response = await fetch(url + "/graphql/stream", {
      method: "POST",
      headers: {
        accept: "text/event-stream",
        "content-type": "application/json",
        "drive-id": id,
      },
      body: '{"query":"subscription{documentChanges{type documents{name}}}"}',
    });
    assert.equal(response.status, 200);
    assert.equal(response.headers.get("x-lb-upstream"), addresses[index]);
    const reader = response.body.pipeThrough(new TextDecoderStream());
    let text = "";
    const read = (async () => {
      for await (const part of reader) {
        text += part;
        if (text.includes(`"streamed${index}"`)) return;
      }
    })();
    // The stream can open before its subscription starts.
    await until("no change on the stream of " + id, async () => {
      await graphql(url, rename(id, "streamed" + index), id);
      await graphql(url, rename(id, "again" + index), id);
      return Promise.race([read.then(() => true), sleep(500)]);
    });
  }
  passed("a stream of changes reaches the server of its Drive-Id");

  // Without a Drive-Id the servers take turns.
  for (const id of drives) {
    const link = async () => (await fetch(`${url}/d/${id}`)).status;
    assert.deepEqual([await link(), await link()].sort(), [200, 404]);
  }
  const missing = [
    "/attachments/x",
    "/mcp",
    "/explorer",
    "/workflows/x/webhook",
  ];
  for (const path of missing) {
    const response = await fetch(url + path);
    assert.equal(response.status, 404);
    // This header is only in answers of a server.
    assert.equal(response.headers.get("x-lb-upstream"), null);
  }
  passed("a link to a drive works only when its server has the turn");

  // Opens a WebSocket for each of `watched`, then changes every drive.
  const watch = async (url, label, watched) => {
    const sockets = [];
    for (const id of watched) sockets.push(await changes(url, id));
    for (const [index, id] of drives.entries()) {
      const { status, body } = await graphql(
        url,
        rename(id, label + index),
        id,
      );
      assert.equal(status, 200);
      assert(!body.errors, JSON.stringify(body.errors));
    }
    await until("no change arrived", () =>
      sockets.every((s) => s.names.length),
    );
    // A change of the other server had the same time to arrive.
    await sleep(500);
    for (const socket of sockets) socket.close();
    return sockets.map((socket) => [...new Set(socket.names)]);
  };
  // As shipped, the balancer ignores the header of a WebSocket. Two of them
  // for one drive reach two servers, and each gets the changes of its server.
  const shipped = await watch(url, "shipped", [drives[0], drives[0]]);
  assert.deepEqual(shipped.sort(), [["shipped0"], ["shipped1"]]);
  passed("as shipped, a WebSocket reaches any server");

  const pinned = await balancer("pinned", [...shared, "routes.conf"]);
  for (const [index, id] of drives.entries()) {
    const names = await watch(pinned, "pinned", [id, id]);
    assert.deepEqual(names, [["pinned" + index], ["pinned" + index]]);
  }
  passed("with one more line, a WebSocket reaches the server of its Drive-Id");

  // The balancer probes /health. Its own /health says nothing about them.
  docker("stop", `${name}-${servers[0]}`);
  const lost = await graphql(url, "{__typename}", drives[0]);
  assert.equal(lost.status, 503);
  assert.equal((await graphql(url, "{__typename}", drives[1])).status, 200);
  assert.equal((await fetch(url + "/health")).status, 200);
  passed("a stopped server fails its own drives only");
} finally {
  const containers = [
    ...servers,
    ...servers.map((server) => server + "-host"),
    "lb",
    "pinned",
  ].map((container) => `${name}-${container}`);
  for (const remove of [
    ["rm", "--force", "--volumes", ...containers],
    ["network", "rm", name],
    ["image", "rm", name],
  ])
    try {
      docker(...remove);
    } catch (error) {
      console.error(String(error.stderr ?? error));
    }
  rmSync(root, { recursive: true, force: true });
}
