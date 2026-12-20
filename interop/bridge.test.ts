import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { promisify } from "node:util";
import { cli } from "./peer.ts";
import { Sprint } from "./sprint.ts";

const run = promisify(execFile);

test("a code-first checkpoint can switch hosts and catches a changed reducer hash", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ph-bridge-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, "sprint.json");
  const node = cli(file, {
    filePath: "./interop/sprint.ts",
    exportName: "Sprint",
  });
  const embedded = cli(file, { bundle: "target/model.js" });
  const created = await node("create", "local");
  assert.equal(created.model, Sprint.definition.model.documentType);
  assert.deepEqual(
    created.global,
    Sprint.definition.specifications[0].state.global.initialValue,
  );
  const task = JSON.stringify({ id: "1", title: "Read the definition" });
  const added = await embedded("edit", "ADD_TASK", task);
  assert.deepEqual(await node("show"), added);
  const saved = await readFile(file);
  await assert.rejects(node("edit", "ADD_TASK", task), /DuplicateTask/);
  await assert.rejects(cli(file)("show"), /no registered model/);
  const broken = join(dir, "broken.js");
  const real = await readFile("target/model.js", "utf8");
  await writeFile(
    broken,
    real +
      `
    const execute = PowerhouseModel.step;
    PowerhouseModel = {
      definition: PowerhouseModel.definition,
      step(line) {
        return JSON.stringify({ ...JSON.parse(execute(line)), hash: "changed" });
      }
    };
  `,
  );
  await assert.rejects(
    run(resolve("target/debug/powerhouse-rs"), [
      "--bundle",
      broken,
      file,
      "show",
    ]),
    /state hash differs from TypeScript/,
  );
  assert.deepEqual(await readFile(file), saved);
});
