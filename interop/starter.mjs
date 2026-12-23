import assert from "node:assert/strict";
import { spawn, spawnSync, execFileSync } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { resolve, join } from "node:path";
import { tmpdir } from "node:os";
import { loadRustModels } from "../crates/ph-model-wasm/js/model.mjs";
import { reduceOne, stateReducerOf } from "document-model";

const target = resolve(process.env.CARGO_TARGET_DIR ?? "target");
const dir = mkdtempSync(join(tmpdir(), "ph-generated-"));
const project = join(dir, "team-notes");
const cargo = (...args) =>
  execFileSync("cargo", args, {
    cwd: project,
    env: { ...process.env, CARGO_TARGET_DIR: target },
    stdio: "inherit",
  });
const exe = (name) =>
  join(target, "debug", name + (process.platform === "win32" ? ".exe" : ""));
const env = { ...process.env, CARGO_TARGET_DIR: target };
const app = ["switchboard", "--project", project];
let server, closed;
try {
  if (!process.env.PH_STARTER_BUILT) {
    execFileSync(exe("ph-rs"), ["new", project], { stdio: "inherit" });
    const generate = (...args) =>
      execFileSync(exe("ph-rs"), ["generate", ...args, "--project", project], {
        stdio: ["ignore", "ignore", "inherit"],
      });
    generate("model", "sprint-report");
    for (const [kind, name] of [
      ["editor", "sprint-report"],
      ["web-editor", "sprint-report"],
      ["subgraph", "reports"],
      ["processor", "report-index"],
    ])
      generate(kind, name, "--model", "sprint-report");
    cargo("fmt", "--all", "--check");
    cargo("test", "--all-features");
    cargo(
      "build",
      "-p",
      "team-notes-web",
      "--target",
      "wasm32-unknown-unknown",
    );
    cargo("run", "--", "Notes from Rust");
    cargo("build", "--features", "desktop", "--bin", "desktop");
    execFileSync(exe("ph-rs"), ["run", ...app, "build"], {
      env,
      stdio: ["ignore", "ignore", "inherit"],
    });
    cargo(
      "build",
      "--release",
      "--lib",
      "--no-default-features",
      "--target",
      "wasm32-unknown-unknown",
    );
  }
  const { documentModels } = loadRustModels(
    readFileSync(
      join(target, "wasm32-unknown-unknown/release/team_notes.wasm"),
    ),
  );
  // The Wasm package carries the generated model beside the original one.
  const [model, report] = documentModels;
  assert.equal(model.definition.model.documentType, "team-notes/note");
  if (!process.env.PH_STARTER_BUILT)
    assert.equal(
      report.definition.model.documentType,
      "team-notes/sprint-report",
    );
  if (!process.env.PH_STARTER_BUILT) {
    const artifact = join(
      target,
      "wasm32-unknown-unknown/release/team_notes.wasm",
    );
    const suite = join(project, "cases/note.json");
    execFileSync(
      process.execPath,
      [
        "contracts/models.mjs",
        "--suite",
        suite,
        "--driver",
        "wasm=" +
          JSON.stringify([
            process.execPath,
            "interop/model-driver.mjs",
            artifact,
          ]),
      ],
      { stdio: "inherit" },
    );
  }
  const action = model.actions.setText({ text: "A cross-language note" });
  const doc = reduceOne(
    model.utils.createDocument(),
    {
      action,
      id: action.id,
      timestampUtcMs: action.timestampUtcMs,
      index: 0,
      hash: "",
      skip: 0,
    },
    () => stateReducerOf(model.reducer),
  );
  assert.equal(doc.state.global.text, "A cross-language note");
  server = spawn(exe("ph-rs"), ["run", ...app, "--port", "0"], {
    stdio: ["ignore", "pipe", "inherit"],
    env,
  });
  closed = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  const [ready] = await Promise.race([
    once(lines, "line", { signal: AbortSignal.timeout(12000) }),
    closed.then(() => {
      throw new Error("Generated server did not start");
    }),
  ]);
  const url = ready.split(" ")[1];
  async function query(text, route = "") {
    const result = await fetch(url + route, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: text }),
      signal: AbortSignal.timeout(6000),
    });
    const { data, errors } = await result.json();
    if (errors) throw new Error(JSON.stringify(errors));
    return data;
  }
  const note = (
    await query('mutation { Note { createDocument(name: "Shared") {id} } }')
  ).Note.createDocument;
  const update = await query(
    `mutation { Note { setText(docId:"${note.id}",input:{text:"A cross-language note"}) {state{global{text pinned}}} setPinned(docId:"${note.id}",input:{pinned:true}) {id} } }`,
  );
  assert.equal(update.Note.setText.state.global.text, doc.state.global.text);
  for (const endpoint of ["", "/notes"])
    assert.deepEqual(
      (await query("{noteStats{count pinned}}", endpoint)).noteStats,
      { count: 1, pinned: 1 },
    );
  if (!process.env.PH_STARTER_BUILT) {
    const created = await query(
      'mutation { SprintReport { createDocument(name: "Week 1") {id} } }',
    );
    const { id } = created.SprintReport.createDocument;
    const { SprintReport } = await query(
      `mutation { SprintReport { setTitle(docId:"${id}",input:{title:"Shipped"}) {state{global{title}}} } }`,
    );
    assert.equal(SprintReport.setTitle.state.global.title, "Shipped");
    for (const endpoint of ["", "/reports"])
      assert.deepEqual((await query("{reports{count}}", endpoint)).reports, {
        count: 1,
      });
    console.log(
      "PASS ph-rs generate model, native and web editor, subgraph and processor in an existing project",
    );
  }
  execFileSync(exe("ph-rs"), ["stop", ...app], { stdio: "ignore" });
  assert.deepEqual(await closed, [0, null]);
  // The project's own server follows its .env, here an unfinished policy.
  writeFileSync(join(project, ".env"), "AUTH_ENABLED=true\n");
  const refused = spawnSync(exe("ph-rs"), ["run", ...app], {
    encoding: "utf8",
    env: { ...env, PORT: "0" },
    timeout: 12000,
  });
  assert(refused.status > 0, "the generated server ignored its .env");
  assert.match(refused.stderr, /ADMINS/);
  console.log(
    "PASS generated app · native Switchboard · custom and generated GraphQL · TypeScript consumer of Rust Wasm",
  );
} finally {
  if (server?.pid && server.exitCode === null) {
    spawnSync(exe("ph-rs"), ["stop", ...app], { stdio: "inherit" });
    server.kill();
    await closed;
  }
  rmSync(dir, { recursive: true, force: true });
}
