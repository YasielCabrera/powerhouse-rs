import assert from "node:assert/strict";
import { spawn, spawnSync, execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createInterface } from "node:readline";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { basename, resolve, join } from "node:path";
import { tmpdir } from "node:os";
import { loadRustModels } from "../crates/ph-model-wasm/js/model.mjs";
import { reduceOne, stateReducerOf } from "document-model";
import {
  forgetRepository,
  runWorkflow,
  sdkRepository,
  takeStore,
} from "./generated-project.mjs";

const target = resolve(process.env.CARGO_TARGET_DIR ?? "target");
const dir = mkdtempSync(join(tmpdir(), "ph-generated-"));
const project = join(dir, "team-notes");
const sdk = join(dir, basename(dir) + "-sdk");
const guest = process.env.PH_STARTER_BUILT
  ? join(target, "wasm32-unknown-unknown/release/team_notes.wasm")
  : join(project, "dist/package/model.wasm");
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
/// Start the app of the project. Returns the first line that it prints.
async function start(...args) {
  server = spawn(exe("ph-rs"), ["run", ...app, ...args, "--port", "0"], {
    stdio: ["ignore", "pipe", "inherit"],
    env,
    detached: process.platform !== "win32",
  });
  closed = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  const [ready] = await Promise.race([
    once(lines, "line", { signal: AbortSignal.timeout(300000) }),
    closed.then(() => {
      throw new Error("Generated server did not start");
    }),
  ]);
  return ready.split(" ")[1];
}
/// A step and a trigger of a generated piece work in the server of the project.
async function workflow() {
  // The commands of the guide give a piece with one action and one trigger.
  // The other piece has only a trigger.
  const guide = readFileSync("docs/applications.md", "utf8");
  const shown = [...guide.matchAll(/^ph-rs generate (piece.*)$/gm)];
  const commands = shown.map(([, command]) => command.trim().split(" "));
  assert.deepEqual(
    commands.map(([kind]) => kind),
    ["piece", "piece-action", "piece-trigger"],
  );
  for (const args of [
    ...commands,
    ["piece", "front-office", "--description", "Requests of customers"],
    [
      ...["piece-trigger", "called", "--piece", "front-office"],
      ...["--strategy", "webhook"],
    ],
  ])
    execFileSync(exe("ph-rs"), ["generate", ...args, "--project", project], {
      stdio: ["ignore", "ignore", "inherit"],
    });
  cargo("fmt", "--all", "--check");
  cargo("test", "--all-features", "pieces");
  const ph = (...args) =>
    execFileSync(exe("ph-rs"), ["--data-dir", ".server", ...args], {
      cwd: project,
      encoding: "utf8",
      input: randomBytes(24).toString("hex") + "\n",
      stdio: ["pipe", "pipe", "inherit"],
    });
  const { account } = JSON.parse(ph("identity", "create", "--password-stdin"));
  ph("identity", "grant");
  const token = ph("access-token", "--expiry", "3600s").trimEnd();
  const block = {
    pieceName: "@team-notes/piece-help-desk",
    pieceVersion: "0.1.0",
  };
  const step = {
    ...block,
    id: "send",
    key: "send",
    actionName: "send",
    config: { text: "  {{trigger.payload.until}} is late  " },
  };
  const trigger = {
    ...block,
    id: "start",
    triggerName: "answered",
    config: { pollEverySeconds: 1 },
  };
  const edges = [{ id: "1", from: "start", to: "send", port: "next" }];
  writeFileSync(
    join(project, "server.json"),
    JSON.stringify({
      node: { dataDir: ".server", examples: false },
      authorization: { policy: "ADMIN_ONLY", admins: [account.address] },
      workflows: [
        { id: "requests", definition: { trigger, steps: [step], edges } },
      ],
    }),
  );
  const origin = new URL(await start("--config", "server.json")).origin;
  const ask = async (query) => {
    const answer = await fetch(origin + "/graphql/workflow-runtime", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer " + token,
      },
      body: JSON.stringify({ query }),
      signal: AbortSignal.timeout(6000),
    });
    const { data, errors } = await answer.json();
    assert.equal(errors, undefined, JSON.stringify(errors));
    return data.workflowRuntime;
  };
  const deadline = Date.now() + 60000;
  for (;;) {
    const { runs } = await ask(
      `{workflowRuntime{runs(workflowId:"requests",limit:1){status triggerKind error steps{status output}}}}`,
    );
    if (runs[0]?.status === "SUCCEEDED") {
      assert.equal(runs[0].triggerKind, "piece");
      assert.match(runs[0].steps[0].output.text, /^\d+ is late$/);
      break;
    }
    assert(Date.now() < deadline, "no run: " + JSON.stringify(runs));
    await new Promise((done) => setTimeout(done, 200));
  }
  // The editor of workflows shows the piece with its texts.
  const catalog = JSON.stringify(await ask("{workflowRuntime{pieceCatalog}}"));
  assert.match(catalog, /Requests of customers/);
  execFileSync(exe("ph-rs"), ["stop", ...app], { stdio: "ignore" });
  await closed;
  console.log("PASS a workflow used the blocks of a generated Rust piece");
  // After this exit code, a supervisor starts the server again.
  const file = join(project, "server.json");
  const settings = JSON.parse(readFileSync(file, "utf8"));
  settings.node.leaseMs = 3000;
  writeFileSync(file, JSON.stringify(settings));
  await start("--config", "server.json");
  takeStore(join(project, ".server"));
  assert.deepEqual(await closed, [1, null]);
  console.log(
    "PASS a generated server that lost its store ended with an error",
  );
}
try {
  if (!process.env.PH_STARTER_BUILT) {
    execFileSync(exe("ph-rs"), ["init", project], { stdio: "inherit" });
    const generate = (...args) =>
      execFileSync(exe("ph-rs"), ["generate", ...args, "--project", project], {
        stdio: ["ignore", "ignore", "inherit"],
      });
    generate("document-model", "sprint-report");
    for (const [kind, name] of [
      ["editor", "sprint-report"],
      ["web-editor", "sprint-report"],
      ["subgraph", "reports"],
      ["processor", "report-index"],
    ])
      generate(kind, name, "--model", "sprint-report");
    // Another computer has no checkout of the SDK. The rest of this test uses
    // the project as it is there.
    const repository = sdkRepository(sdk, "v-test");
    const selected = JSON.parse(
      execFileSync(
        exe("ph-rs"),
        ["use", "v-test", "--repository", repository, "--project", project],
        { env, encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] },
      ),
    );
    assert.deepEqual(selected.sdk, { git: repository, tag: "v-test" });
    for (const file of ["Cargo.toml", "web/Cargo.toml"]) {
      const text = readFileSync(join(project, file), "utf8");
      const lines = text.split("\n").filter((line) => /^ph-/.test(line));
      assert(lines.length > 0);
      for (const line of lines) assert(line.includes('tag = "v-test"'), line);
      assert.equal(
        selected.dependencies.filter((one) => one.file === file).length,
        lines.length,
      );
    }
    runWorkflow(project, target);
    console.log("PASS ph-rs use moved every crate of the SDK to a revision");
    cargo("run", "--", "Notes from Rust");
    cargo("build", "--features", "desktop", "--bin", "team-notes-desktop");
    execFileSync(exe("ph-rs"), ["run", ...app, "build"], {
      env,
      stdio: ["ignore", "ignore", "inherit"],
    });
    const print = (...args) =>
      JSON.parse(
        execFileSync(exe("ph-rs"), args, {
          cwd: join(project, "src"),
          env,
          stdio: ["ignore", "pipe", "inherit"],
        }),
      );
    const names = [
      ["team-notes/note", 1],
      ["team-notes/sprint-report", 1],
    ];
    const ids = (models) => models.map(({ type, version }) => [type, version]);
    const checked = print("model", "check");
    assert.deepEqual(ids(checked.models), names);
    assert.equal(checked.status, "ok");
    assert.deepEqual(
      checked.models.map(({ status, cases }) => [
        status,
        cases.map((one) => [one.file, one.status]),
      ]),
      [
        ["ok", [["cases/note.json", "ok"]]],
        ["ok", [["cases/sprint-report.json", "ok"]]],
      ],
    );
    assert.equal(existsSync(join(project, "dist/package")), false);
    assert.deepEqual(ids(print("model", "inspect")), names);
    const { model } = print("model", "inspect", "team-notes/note@1");
    assert.equal(model.documentType, "team-notes/note");
    // The second build replaces the package of the first one.
    const digest = print("build").digest;
    assert.equal(checked.package.digest, digest);
    const readme = join(project, "dist/package/README.md");
    writeFileSync(readme, "Notes of the author");
    const built = print("build");
    assert.equal(built.digest, digest);
    assert.deepEqual(ids(built.models), names);
    assert.equal(readFileSync(readme, "utf8"), "Notes of the author");
    const packed = join(project, "dist/package");
    assert.equal(built.directory, realpathSync(packed));
    // A folder with other files stays as it is.
    const other = spawnSync(exe("ph-rs"), ["build", "--out-dir", "src"], {
      cwd: project,
      encoding: "utf8",
      env,
    });
    assert.equal(other.status, 1);
    assert.match(other.stderr, /has other files/);
    // A wrong expectation in a case fails the check.
    const suite = join(project, "cases/note.json");
    const text = readFileSync(suite, "utf8");
    writeFileSync(suite, text.replace('"pinned": true', '"pinned": false'));
    assert.notEqual(readFileSync(suite, "utf8"), text);
    const wrong = spawnSync(exe("ph-rs"), ["model", "check"], {
      cwd: project,
      encoding: "utf8",
      env,
    });
    writeFileSync(suite, text);
    assert.equal(wrong.status, 1);
    assert.match(wrong.stderr, /found 1 problem:\s+cases\/note\.json: /);
    const report = JSON.parse(wrong.stdout);
    assert.equal(report.status, "failed");
    assert.deepEqual(
      report.models.map((model) => model.status),
      ["failed", "ok"],
    );
    // So does a model that the index does not name, and a build error.
    const refused = (file, text, pattern) => {
      const path = join(project, file);
      const before = existsSync(path) && readFileSync(path, "utf8");
      writeFileSync(path, text);
      const result = spawnSync(exe("ph-rs"), ["model", "check"], {
        cwd: project,
        encoding: "utf8",
        env,
      });
      if (before) writeFileSync(path, before);
      else rmSync(path);
      assert.equal(result.status, 1);
      const { status, models, problems } = JSON.parse(result.stdout);
      assert.equal(status, "failed");
      assert.match(problems.join("\n"), pattern);
      return models.length;
    };
    const source = readFileSync(join(project, "src/models/note.rs"), "utf8");
    const draft = source.replace("team-notes/note", "team-notes/draft");
    const left = /src\/models\/draft\.rs: .* team-notes\/draft\./;
    assert.equal(refused("src/models/draft.rs", draft, left), 2);
    assert.equal(refused("src/models/note.rs", "mistake", /build|compil/), 0);
    console.log("PASS ph-rs model check, model inspect and build in a project");
  }
  const { documentModels } = loadRustModels(readFileSync(guest));
  // The Wasm package carries the generated model beside the original one.
  const [model, report] = documentModels;
  assert.equal(model.definition.model.documentType, "team-notes/note");
  if (!process.env.PH_STARTER_BUILT)
    assert.equal(
      report.definition.model.documentType,
      "team-notes/sprint-report",
    );
  if (!process.env.PH_STARTER_BUILT) {
    const suite = join(project, "cases/note.json");
    execFileSync(
      process.execPath,
      [
        "contracts/models.mjs",
        "--suite",
        suite,
        "--driver",
        "wasm=" +
          JSON.stringify([process.execPath, "interop/model-driver.mjs", guest]),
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
  const url = await start("--watch");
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
      "PASS ph-rs generate document-model, native and web editor, subgraph and processor in an existing project",
    );
    // Somebody edits the reducer of the running server.
    const source = join(project, "src/models/note.rs");
    const old = readFileSync(source, "utf8");
    const edited = old.replace(
      "state.text = input.text;",
      "state.text = input.text.to_uppercase();",
    );
    assert.notEqual(edited, old);
    writeFileSync(source, edited);
    const deadline = Date.now() + 240000;
    for (;;) {
      assert(Date.now() < deadline, "the server has the old reducer");
      // It does not answer while it starts again.
      const answer = await query(
        `mutation { Note { setText(docId:"${note.id}",input:{text:"loud"}) {state{global{text pinned}}} } }`,
      ).catch(() => {});
      const state = answer?.Note.setText.state.global;
      if (state?.text === "LOUD") {
        assert.equal(state.pinned, true);
        break;
      }
      await new Promise((done) => setTimeout(done, 500));
    }
    assert.deepEqual((await query("{reports{count}}")).reports, { count: 1 });
    console.log("PASS ph-rs run switchboard --watch served the edited reducer");
  }
  if (process.platform === "win32")
    execFileSync(exe("ph-rs"), ["stop", ...app], { stdio: "ignore" });
  // Like Ctrl+C in a terminal, which reaches the server too.
  else process.kill(-server.pid, "SIGINT");
  const stopping = Date.now();
  assert.deepEqual(await closed, [0, null]);
  assert(Date.now() - stopping < 20000, "the server stopped late");
  // The project's own server follows its .env, here an unfinished policy.
  writeFileSync(join(project, ".env"), "AUTH_ENABLED=true\n");
  const refused = spawnSync(exe("ph-rs"), ["run", ...app], {
    encoding: "utf8",
    env: { ...env, PORT: "0" },
    // Cargo first waits for other builds.
    timeout: 300000,
  });
  assert(refused.status > 0, "the generated server ignored its .env");
  assert.match(refused.stderr, /ADMINS/);
  if (!process.env.PH_STARTER_BUILT) {
    rmSync(join(project, ".env"));
    await workflow();
  }
  console.log(
    "PASS generated app · native Switchboard · custom and generated GraphQL · TypeScript consumer of Rust Wasm",
  );
} catch (error) {
  // An error of the cleanup would hide this one.
  console.error(error);
  throw error;
} finally {
  if (server?.pid && server.exitCode === null) {
    spawnSync(exe("ph-rs"), ["stop", ...app], { stdio: "inherit" });
    server.kill();
    await closed;
  }
  forgetRepository(sdk);
  rmSync(dir, { recursive: true, force: true });
}
