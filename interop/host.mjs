// Real host-core as the control, only in the authoring checkout test profile.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import {
  mkdtempSync,
  readFileSync,
  writeFileSync,
  mkdirSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import {
  featureFlagFingerprint,
  resolveFeatureFlags,
} from "@powerhousedao/reactor";
import { connectRuntimeConfigSchema } from "@powerhousedao/shared/connect";
const ts = process.env.PH_TS_SOURCE;
assert(ts);
const core = await import(
  pathToFileURL(join(ts, "packages/host-core/dist/index.mjs"))
);
const fixture = (name) =>
  join(
    ts,
    "apps/reactor-monitor/src/lib/__fixtures__/host-export",
    name + ".json",
  );
const root = mkdtempSync(join(tmpdir(), "ph-host-"));
const get = (p) => JSON.parse(readFileSync(p, "utf8"));
const put = (file, value) => {
  const path = join(root, file);
  writeFileSync(path, JSON.stringify(value));
  return path;
};
const env = Object.fromEntries(
  Object.entries(process.env).filter(
    ([k]) =>
      !/^(PH_|REACTOR_|CREATE_SIGNATURE|PORT$|ACCESS$)/.test(k) ||
      k === "PH_TS_SOURCE",
  ),
);
const bin = resolve("target/debug/ph-rs");
const ph = (...args) =>
  JSON.parse(
    execFileSync(bin, args, { encoding: "utf8", env, timeout: 30000 }),
  );
const fail = (...args) => {
  const r = spawnSync(bin, args, { encoding: "utf8", env, timeout: 30000 });
  assert(r.status > 0, r.stdout);
  return r.stderr;
};
try {
  let good = 0,
    bad = 0;
  for (let i = 0; i < 16; i++) {
    const raw = Object.fromEntries(
      [
        "documentDecisions",
        "authEnforcement",
        "authGroups",
        "authConditions",
      ].map((key, n) => [key, Boolean(i & (1 << n))]),
    );
    const path = put("flags.json", { featureFlags: raw });
    let flags;
    try {
      flags = resolveFeatureFlags(raw);
    } catch {
      assert.match(fail("host", "protocol", path), /requires/);
      bad++;
      continue;
    }
    assert.deepEqual(ph("host", "protocol", path), {
      featureFlags: flags,
      fingerprint: featureFlagFingerprint(flags),
    });
    good++;
  }
  assert.equal(good, 5);
  assert.equal(bad, 11);
  console.log("PASS all 16 feature-flag combinations against TypeScript");
  const drives = {
    z: { url: "https://example.org/d/z", steps: [3, 4] },
    a: { url: "https://example.org/d/a", steps: [5] },
  };
  const template = {
    env: { $env: "LABEL" },
    optional: { $env: { name: "ABSENT", optional: true } },
    escaped: { $$: { $env: "LABEL" } },
    bySlug: {
      $map: {
        over: { $output: { host: "remote", path: ["drives"] } },
        into: "record",
        as: "drive",
        to: {
          id: { $key: true },
          url: { $item: ["url"] },
          rows: {
            $map: {
              over: { $item: ["steps"] },
              to: {
                $concat: [
                  { $key: "drive" },
                  "/",
                  { $key: true },
                  "-",
                  { $item: [] },
                ],
              },
            },
          },
        },
      },
    },
  };
  const outputs = { drives };
  const variables = { LABEL: "release" };
  const ref = core.resolveHostOutputs(template, {
    env: variables,
    outputs: { lookup: () => ({ status: "available", outputs }) },
  });
  const args = [
    "--variables",
    put("settings.json", variables),
    "--outputs",
    put("output.json", { remote: outputs }),
  ];
  assert.deepEqual(
    ph("host", "resolve", put("template.json", template), ...args),
    ref,
  );
  assert.match(
    fail("host", "resolve", put("unset.json", { $env: "PATH" })),
    /missing declared/,
  );
  console.log(
    "PASS native nested token evaluation, ordered records, optional variables and explicit inputs",
  );
  for (const name of ["switchboard", "connect", "desktop", "cli", "vetra"]) {
    const fixtureFile = fixture(name);
    const doc = core.hostExportSchema.parse(get(fixtureFile));
    const projection = ph(
      "host",
      "inspect",
      fixtureFile,
      "--project-root",
      root,
    );
    assert.equal(projection.name, doc.name);
    if (projection.connect) {
      const browser = connectRuntimeConfigSchema.parse(
        projection.connect.connect,
      );
      assert(browser.instance.namespace);
      assert.equal(
        browser.instance.reactorClient,
        name === "cli" ? "remote" : "worker",
      );
      if (name === "desktop" || name === "cli") {
        const refs = browser.drives.defaultDrives;
        assert.deepEqual(
          refs.map((d) => d.url),
          ["${origin}/d/powerhouse", "${origin}/d/workflows"],
        );
        if (name === "cli")
          assert(refs.every((d) => d.backend === "sb" && d.sync === false));
      }
    }
    if (name === "vetra") {
      const id = core.projectDriveId(root, "vetra");
      const native = projection.switchboard.node.drives.find(
        (d) => d.slug === id,
      );
      assert.equal(native.id, id);
      assert.equal(native.preferredEditor, "vetra-drive-app");
    }
  }
  console.log(
    "PASS five original host exports, native projections and the TypeScript Connect runtime schema",
  );
  // A drive id exists only after the start, and an escape is a plain value.
  const desktop = get(fixture("desktop"));
  const [client, other] = ["connect", "switchboard"].map((kind) =>
    Object.keys(desktop.host.children).find((key) =>
      desktop.members[desktop.host.children[key].host].runner.module.endsWith(
        "/runners/" + kind,
      ),
    ),
  );
  const { host: producer } = desktop.host.children[other];
  desktop.host.children[client].config = {
    branding: { appName: { $$: "${projectRoot}" }, icon: { $$: "${origin}" } },
    drives: {
      defaultDrives: ["powerhouse", "workflows"].map((slug) => ({
        url: {
          $concat: [
            "${origin}/d/",
            { $output: { host: producer, path: ["drives", slug, "id"] } },
          ],
        },
      })),
    },
  };
  const file = put("escapes.json", desktop);
  const inspected = ph("host", "inspect", file, "--project-root", root).connect;
  connectRuntimeConfigSchema.parse(inspected.connect);
  assert.deepEqual(inspected.connect.branding, {
    appName: "${projectRoot}",
    icon: "${origin}",
  });
  const site = join(root, "site");
  mkdirSync(site);
  writeFileSync(join(site, "index.html"), "<!doctype html><title>Team</title>");
  put("site/powerhouse.config.json", inspected);
  const zip = join(root, "site.zip");
  ph("connect", "pack", site, "-o", zip);
  const checked = ph(
    ...["--memory", "run", file, "--check", "--connect", zip],
    ...["--project", root, "--project-name", desktop.project.name],
  );
  assert.equal(checked.host, desktop.host.name);
  assert(checked.connect.sha256);
  console.log(
    "PASS a desktop host with drive ids from its server and the plain values of escapes",
  );
  const project = join(root, "hosts", "switchboard");
  mkdirSync(project, { recursive: true });
  put("package.json", { name: "control", type: "module" });
  writeFileSync(
    join(project, "host.js"),
    "export default " +
      JSON.stringify(get(fixture("switchboard")).host) +
      ";\n",
  );
  const path = join(root, "export.json");
  ph("host", "export", "switchboard", "--project", root, "-o", path);
  assert.deepEqual(
    get(path),
    JSON.parse(JSON.stringify(await core.exportHost(root, "switchboard"))),
  );
  const out = join(root, "generated");
  const report = ph("host", "import", path, "-o", out);
  assert.deepEqual(report.files, ["switchboard.json", "desktop.json"]);
  assert.match(fail("host", "import", path, "-o", out), /already exists/);
  const sb = ["--switchboard-config", join(out, "switchboard.json")];
  // `doctor` creates no store, so the server starts once before it.
  assert.match(fail(...sb, "doctor"), /does not exist/);
  const first = JSON.parse(
    execFileSync(
      resolve("target/debug/ph-switchboard"),
      ["--config", sb[1], "--check"],
      { encoding: "utf8", env, timeout: 30000 },
    ),
  );
  assert.deepEqual(first.drives.created, ["powerhouse", "workflows"]);
  const a = ph(...sb, "doctor");
  assert.equal(a.replayFingerprint, "");
  assert.deepEqual(a.pendingMigrations, []);
  const b = ph(...sb, "doctor");
  assert.deepEqual(b.drives.ids, first.drives.ids);
  assert.deepEqual(b.drives.existing, first.drives.created);
  assert.equal(a.head, b.head);
  // The profile of a desktop app has no server to start.
  const app = ["--config", join(out, "desktop.json")];
  ph(...app, "document", "list");
  const c = ph(...app, "doctor");
  assert.notEqual(c.key, b.key);
  assert.deepEqual(c.drives.existing, first.drives.created);
  assert.notEqual(c.drives.ids.powerhouse, b.drives.ids.powerhouse);
  console.log(
    "PASS host.js → original exporter → native server and desktop profiles with independent keys and idempotent startup",
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
