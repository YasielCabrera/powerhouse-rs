// Bundles published pieces, installs each one into a server in a Worker, and
// calls one action that reads. A server on this computer plays the service of
// each piece. The packages come from npm, so CI does not run this.
//   cargo build -p ph-cli
//   node crates/ph-worker/js/build.mjs --examples
//   node interop/pieces.mjs [slack | @activepieces/piece-stripe@1.2.3 ...]
// It prints the table of docs/packages.md. A piece without a known action is
// only bundled and loaded.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { gzipSync } from "node:zlib";
import {
  check,
  finish,
  flow,
  OPEN,
  renown,
} from "../crates/ph-worker/tests/harness.mjs";

const run = promisify(execFile);
const root = fileURLToPath(new URL("..", import.meta.url));
const command = process.env.PH_RS_BIN ?? join(root, "target/debug/ph-rs");
const TOKEN = "token-of-the-test";
const bearer = { type: "OAUTH2", access_token: TOKEN, token_type: "Bearer" };
const oauth = (data = {}, props = {}) => ({ ...bearer, data, props });

/** The ten most used pieces: the action, its input, its credential, and what
 * the service answers at which address. */
const KNOWN = {
  slack: {
    version: "0.24.8",
    action: "slack-find-user-by-email",
    input: { email: "ada@example.com" },
    auth: oauth({ authed_user: { access_token: TOKEN } }),
    "slack.com/api/users.lookupByEmail": { ok: true, user: { id: "U1" } },
    expected: ({ user }) => user.id === "U1",
  },
  http: {
    version: "0.13.8",
    action: "send_request",
    input: {
      method: "GET",
      url: "https://api.example.com/items",
      headers: {},
      queryParams: {},
      authType: "NONE",
      authFields: {},
    },
    "api.example.com/items": [{ id: "item-1" }],
    expected: ({ body }) => body[0].id === "item-1",
  },
  gmail: {
    version: "0.19.13",
    action: "gmail_get_profile",
    auth: oauth(),
    "gmail.googleapis.com/gmail/v1/users/me/profile": {
      emailAddress: "ada@example.com",
    },
    expected: (profile) => profile.emailAddress === "ada@example.com",
  },
  "google-sheets": {
    version: "0.21.11",
    action: "sheets_get_spreadsheet",
    input: { spreadsheet_id: "sheet-1" },
    auth: oauth(),
    "sheets.googleapis.com/v4/spreadsheets/sheet-1": {
      spreadsheetId: "sheet-1",
      properties: { title: "Budget" },
      sheets: [{ properties: { sheetId: 0, title: "May" } }],
    },
    expected: ({ title, worksheets }) =>
      title + worksheets[0].title === "BudgetMay",
  },
  linear: {
    version: "0.9.7",
    action: "linear_viewer_get",
    auth: { type: "SECRET_TEXT", secret_text: TOKEN },
    "api.linear.app/graphql": {
      data: { viewer: { id: "viewer-1", name: "Ada" } },
    },
    expected: ({ id }) => id === "viewer-1",
  },
  "microsoft-outlook": {
    version: "0.9.2",
    action: "outlook_get_my_profile",
    auth: oauth({}, { cloud: "login.microsoftonline.com" }),
    "graph.microsoft.com/v1.0/me": { id: "me-1", displayName: "Ada" },
    expected: ({ id }) => id === "me-1",
  },
  notion: {
    version: "0.10.2",
    action: "notion_list_users",
    auth: oauth(),
    "api.notion.com/v1/users": {
      object: "list",
      results: [{ object: "user", id: "user-1", type: "person", name: "Ada" }],
      has_more: false,
      next_cursor: null,
    },
    expected: ({ users }) => users[0].id === "user-1",
  },
  "google-drive": {
    version: "0.14.10",
    action: "drive_get_file",
    input: { file_id: "file-1" },
    auth: oauth(),
    "www.googleapis.com/drive/v3/files/file-1": {
      id: "file-1",
      name: "Plan",
    },
    expected: ({ name }) => name === "Plan",
  },
  salesforce: {
    version: "0.11.2",
    action: "get_current_user",
    auth: oauth({ instance_url: "https://team.my.salesforce.com" }),
    "team.my.salesforce.com/services/oauth2/userinfo": { user_id: "user-1" },
    expected: ({ user_id }) => user_id === "user-1",
  },
  "google-calendar": {
    version: "0.15.5",
    action: "google_calendar_list_calendars",
    auth: oauth(),
    "www.googleapis.com/calendar/v3/users/me/calendarList": {
      items: [{ id: "calendar-1", summary: "Team" }],
    },
    expected: ({ calendars }) => calendars[0].id === "calendar-1",
  },
};

const names = process.argv.slice(2);
const pieces = (names.length ? names : Object.keys(KNOWN)).map((spec) => {
  const at = spec.indexOf("@", 1);
  const wanted = at < 0 ? spec : spec.slice(0, at);
  const name = wanted.includes("/") ? wanted : `@activepieces/piece-${wanted}`;
  const known = KNOWN[name.replace("@activepieces/piece-", "")] ?? {};
  const version = at < 0 ? (known.version ?? "latest") : spec.slice(at + 1);
  return { name, version, known };
});

/** The bundled piece, its archive and what the command says of it. */
async function bundled(folder, { name }) {
  const require = createRequire(join(folder, "package.json"));
  const { version } = JSON.parse(
    readFileSync(join(folder, "node_modules", name, "package.json")),
  );
  const found = Object.entries(require(name)).find(
    ([, value]) => typeof value?.actions === "function",
  );
  assert(found, `${name} exports no piece`);
  const file = join(folder, name.replaceAll("/", "-"));
  const options = { name, version };
  const extensions = [
    { kind: "piece", entry: "./src/index.js", export: found[0], options },
  ];
  writeFileSync(`${file}.json`, JSON.stringify({ models: [], extensions }));
  const { stdout } = await run(
    command,
    [
      ...["package", "bundle", name, "--sdk", root],
      ...["--recipe", `${file}.json`, "--output", `${file}.tar`],
    ],
    { cwd: folder, maxBuffer: 1 << 26 },
  );
  const { digest, needsNode } = JSON.parse(stdout);
  return { version, digest, needsNode, archive: readFileSync(`${file}.tar`) };
}

/** What the server in a Worker makes of this piece. */
async function tried({ name, known }, { version, digest, archive }, service) {
  const { action, input = {}, auth, expected } = known;
  let result = "did not start";
  const step = {
    ...{ id: "read", key: "read", pieceName: name, pieceVersion: version },
    ...{ actionName: action, config: input },
  };
  const workflow = (connection) =>
    flow("read", "manual", {}, { ...step, ...connection });
  const settings = {
    ...OPEN,
    node: { renown: { source: "rest", url: service.url } },
    authorization: { policy: "ADMIN_ONLY", admins: [service.address] },
    workflows: action ? [workflow()] : [flow("read", "manual", {})],
  };
  const body = async (host) => {
    host.headers = { authorization: service.token };
    host.internet = `external = (address = "127.0.0.1:${service.port}", http = ())`;
    await host.restart();
    const path = `/operator/packages/${digest}`;
    const answer = await host.fetch(path, { method: "PUT", body: archive });
    assert.equal(answer.status, 200, await answer.text());
    await host.query(
      `mutation ($name: String!) { Packages { installPackage(name: $name) {
        package { version } } } }`,
      { name },
    );
    if (auth) {
      const { workflowRuntime } = await host.query(
        `mutation ($value: String!) { workflowRuntime {
          createSecret(value: $value, documentId: "read", label: "Test") { ref } } }`,
        { value: JSON.stringify(auth) },
      );
      const connectionId = workflowRuntime.createSecret.ref;
      host.settings.workflows = [workflow({ connectionId })];
      await host.restart();
    }
    if (!action) return void (result = "loads");
    const { workflowRuntime } = await host.query(`mutation { workflowRuntime {
      fire(workflowId: "read") { status error steps { error output } } } }`);
    const { status, error, steps } = workflowRuntime.fire;
    result = error ?? status;
    assert.equal(status, "SUCCEEDED", error);
    const [{ output }] = steps;
    result = "gave a wrong output";
    assert(expected(output), JSON.stringify(output));
    result = "works";
  };
  await check(name, settings, body, {
    PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64),
  });
  return result;
}

/** All names of the internet lead to this server. It compresses its answers,
 * as the real services do. */
function service(url) {
  const answers = Object.assign({}, ...Object.values(KNOWN));
  return createServer(async (request, answer) => {
    const { host } = request.headers;
    const { pathname, search } = new URL(request.url, "http://x");
    answer.setHeader("content-type", "application/json");
    if (host.startsWith("127.0.0.1")) {
      // The service that knows the accounts.
      const found = await fetch(url + pathname + search);
      return answer.writeHead(found.status).end(await found.text());
    }
    const found = answers[host.replace(/:\d+$/, "") + pathname];
    if (!found)
      console.log(`No answer for ${request.method} ${host}${pathname}`);
    const sent = request.headers.authorization ?? "";
    // Each one but the piece of HTTP has to send its credential.
    const known = host === "api.example.com" || sent.includes(TOKEN);
    answer.setHeader("content-encoding", "gzip");
    answer.writeHead(!found ? 404 : known ? 200 : 401);
    answer.end(gzipSync(JSON.stringify(found ?? {})));
  });
}

async function downloads(name) {
  const from = `https://api.npmjs.org/downloads/point/last-month/${name}`;
  const answer = await fetch(from);
  return answer.ok ? (await answer.json()).downloads : 0;
}

const folder = mkdtempSync(join(tmpdir(), "ph-pieces-"));
try {
  const { devDependencies } = JSON.parse(
    readFileSync(join(root, "package.json")),
  );
  const dependencies = Object.fromEntries([
    ...pieces.map(({ name, version }) => [name, version]),
    ["esbuild", devDependencies.esbuild],
  ]);
  const manifest = { private: true, type: "module", dependencies };
  writeFileSync(join(folder, "package.json"), JSON.stringify(manifest));
  const quiet = ["--ignore-scripts", "--no-audit", "--no-fund", "--silent"];
  await run("npm", ["install", ...quiet], { cwd: folder });
  const rows = [];
  await renown(async (url, address, token) => {
    const server = service(url).listen(0, "127.0.0.1");
    await once(server, "listening");
    const account = { url, address, token, port: server.address().port };
    try {
      for (const piece of pieces) {
        const made = await bundled(folder, piece);
        const result = made.needsNode.length
          ? made.needsNode.join(", ")
          : await tried(piece, made, account);
        const size = (made.archive.length / 1e6).toFixed(1);
        const count = (await downloads(piece.name)).toLocaleString("en-US");
        rows.push(
          `| \`${piece.name}\` ${made.version} | ${count} | ${size} MB | ${
            piece.known.action ? `\`${piece.known.action}\`` : ""
          } | ${made.needsNode.length ? "Node" : "Isolate"} | ${result} |`,
        );
      }
    } finally {
      server.closeAllConnections();
      server.close();
    }
  });
  console.log(
    [
      "",
      "| Piece | Downloads in a month | Archive | Action | Runs in | Result |",
      "| --- | --- | --- | --- | --- | --- |",
      ...rows,
    ].join("\n"),
  );
} finally {
  rmSync(folder, { recursive: true, force: true });
}
finish();
