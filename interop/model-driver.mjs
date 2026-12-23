// JSON Lines driver using document-model's code-first action validators,
// reducers and upgrade manifests. It has no access to fixture answers.
import { createInterface } from "node:readline";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import * as runtime from "document-model";
import { codeFirstRuntime, wireError } from "../crates/ph-model-js/runtime.mjs";

console.log = console.info = console.debug = console.error;
const host = codeFirstRuntime(runtime, () => ({}));
const entries = process.argv.slice(2);
const source = entries.length
  ? await Promise.all(
      entries.map(async (e) =>
        e.endsWith(".wasm")
          ? (
              await import("../crates/ph-model-wasm/js/model.mjs")
            ).loadRustModels(readFileSync(resolve(e)))
          : import(pathToFileURL(resolve(e)).href),
      ),
    )
  : [
      await import("./sprint.ts"),
      await import("./reference-ledger.ts"),
      await import("./form.ts"),
      await import("../crates/ph-model-js/tests/fixtures/family.ts"),
    ];
const models = await host.open({
  documentModels: source.flatMap((s) => s.documentModels ?? Object.values(s)),
  upgradeManifests: source.flatMap((s) => s.upgradeManifests ?? []),
});
function find(id, version) {
  const index = models.findIndex(
    (m) => m.definition.model.documentType === id && m.version === version,
  );
  if (index < 0) throw Error("Model unavailable " + id + " v" + version);
  return {
    index,
    spec: models[index].definition.specifications.find(
      (v) => v.version === version,
    ),
  };
}

let id, version, initialState, state, ordinal;
function observe(msg) {
  let dispatches = [],
    error = null;
  if (msg.op === "open") {
    id = msg.documentType;
    version = msg.version;
    const { spec } = find(id, version);
    state = {
      global: spec.state.global.initialValue,
      local: spec.state.local.initialValue,
      document: { version },
    };
    initialState = structuredClone(state);
    ordinal = 0;
  } else if (msg.op === "apply") {
    const { index, spec } = find(id, version);
    const op = spec.modules
      .flatMap((m) => m.operations)
      .find((o) => o.actionType === msg.action);
    if (!op) throw Error("Unknown action " + msg.action);
    const scope = op.scope;
    const n = ordinal++;
    const action = {
      type: op.actionType,
      scope,
      input: msg.input,
      id: "case-" + n,
      timestampUtcMs: String(1700000000000 + n),
    };
    const context = {
      header: { id: "case", documentType: id, branch: "main" },
      state,
      initialState,
      operation: { index: n },
    };
    try {
      host.call({
        method: "validateInput",
        index,
        creator: op.creatorKey,
        input: msg.input,
      });
      const result = host.call({
        method: "reduce",
        index,
        action,
        state: state[scope],
        context,
      });
      state = { ...state, [scope]: result.state };
      dispatches = result.dispatches;
    } catch (cause) {
      const { kind, code } = wireError(cause);
      if (!["invalid", "domain"].includes(kind)) throw cause;
      error = kind === "invalid" ? { kind } : { kind, code };
    }
  } else if (msg.op === "upgrade") {
    if (!Number.isSafeInteger(msg.version) || msg.version <= version)
      throw Error("Invalid upgrade");
    const action = {
      type: "UPGRADE_DOCUMENT",
      scope: "document",
      input: { model: id, fromVersion: version, toVersion: msg.version },
    };
    for (let v = version + 1; v <= msg.version; v++) {
      const { index } = find(id, v);
      const document = structuredClone({
        header: { documentType: id },
        state,
        initialState,
      });
      const next =
        host.call({ method: "upgrade", index, action, document }) ?? document;
      state = next.state;
      initialState = next.initialState;
      state.document.version = v;
    }
    version = msg.version;
  } else throw Error("Unknown command");
  return {
    version,
    global: state.global,
    local: state.local,
    dispatches,
    error,
  };
}
for await (const line of createInterface({ input: process.stdin })) {
  const msg = JSON.parse(line);
  try {
    process.stdout.write(
      JSON.stringify({ step: msg.step, value: observe(msg) }) + "\n",
    );
  } catch (e) {
    process.stdout.write(
      JSON.stringify({ step: msg.step, driverError: e.message }) + "\n",
    );
  }
}
