// Packages that an administrator uploads to the Worker.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/uploads.mjs [--no-build]
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { check, finish, OPEN, renown, until } from "./harness.mjs";
import { archive } from "../../../interop/archive.mjs";
import { script } from "./packed.mjs";

const CODE = `
export const Notes = () => ({
  name: "notes",
  sdl: "type Query { note(id: String!): String }",
  resolvers: { Query: { note: async (_, { id }, { clients }) =>
    (await clients.read.get(id)).state.global.name } },
});`;
const { manifest, files } = await script(
  "sprint",
  "./interop/sprint.ts",
  "Sprint",
);
const { models } = JSON.parse(Buffer.from(manifest, "base64"));
const model = Object.entries(files).map(([path, text]) => [
  path,
  Buffer.from(text, "base64"),
]);
const version = (number) =>
  archive(
    "@team/notes",
    {
      ...Object.fromEntries(model),
      "code.mjs": `${CODE}\n// ${number}`,
      "package.json": JSON.stringify({ version: `1.0.${number}` }),
    },
    {
      models,
      extensions: [
        { kind: "subgraph", path: "code.mjs", export: "Notes", options: {} },
      ],
    },
  );
const first = version(1);

const upload = async (host, { digest, bytes }, body = bytes, init) => {
  const answer = await host.fetch(`/operator/packages/${digest}`, {
    method: "PUT",
    body,
    duplex: "half",
    ...init,
  });
  return [answer.status, await answer.text()];
};
const stored = (host) =>
  host.server.bucket.names().filter((name) => name.startsWith("packages/"));
const installed = async (host) => {
  const query = "{ Packages { installedPackages { name version } } }";
  return (await host.query(query)).Packages.installedPackages;
};
const change = (host, call) => host.query(`mutation { Packages { ${call} } }`);
const install = (host) =>
  change(
    host,
    `installPackage(name: "@team/notes") { documentModelsLoaded package { version } }`,
  );
const note = async (host, id) =>
  (await host.query("query ($id: String!) { note(id: $id) }", { id })).note;

await renown(async (url, address, token, { second }) => {
  const settings = {
    server: OPEN.server,
    node: { renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
  };
  const test = (name, run) =>
    check(name, settings, (host) => {
      host.headers = { authorization: token };
      return run(host);
    });

  await test("A package from the upload to its end", async (host) => {
    const { headers } = host;
    for (const other of [{}, { authorization: await second.token() }]) {
      host.headers = other;
      const [status, text] = await upload(host, first);
      assert.deepEqual([status, /FORBIDDEN/.test(text)], [403, true], text);
    }
    host.headers = headers;
    const changed = Buffer.from(first.bytes);
    changed[changed.indexOf("1.0.1")] ^= 1;
    const [status, text] = await upload(host, first, changed);
    assert.equal(status, 400);
    assert.match(text, /digest mismatch for package.json/);
    assert.deepEqual(stored(host), []);

    // The server ends in the middle of an upload.
    async function* half() {
      yield first.bytes.subarray(0, first.bytes.length - 2048);
      await delay(60_000, undefined, { ref: false });
    }
    const cut = upload(host, first, ReadableStream.from(half()));
    cut.catch(() => {});
    await until("some files", () => stored(host).length > 1);
    await host.restart();
    await assert.rejects(cut);
    await assert.rejects(install(host), /nobody uploaded @team\/notes/);

    const [done, answer] = await upload(host, first);
    assert.equal(done, 200, answer);
    // It ends before the activation.
    await host.restart();
    assert.deepEqual(await installed(host), []);
    await assert.rejects(host.create(), /Sprint/);
    const { package: found, documentModelsLoaded } = (await install(host))
      .Packages.installPackage;
    assert.deepEqual([found.version, documentModelsLoaded], ["1.0.1", 1]);

    const id = await host.create();
    await host.edit(id, "One");
    assert.equal(await note(host, id), "One");
    await host.restart();
    await host.edit(id, "Two");
    await until("the code of the package", async () => {
      const ready = await (await host.fetch("/ready")).text();
      return ready === "OK";
    });
    assert.equal(await note(host, id), "Two");
    const now = [{ name: "@team/notes", version: "1.0.1" }];
    assert.deepEqual(await installed(host), now);

    await change(host, `uninstallPackage(name: "@team/notes")`);
    assert.equal((await host.read(id)).name, "Two");
    await assert.rejects(host.edit(id, "Three"), /ModelUnavailable/);
    await assert.rejects(note(host, id), /note/);
    await host.restart();
    assert.equal((await host.read(id)).name, "Two");
    await assert.rejects(host.edit(id, "Three"), /ModelUnavailable/);
    await install(host);
    await host.edit(id, "Three");
    assert.equal(await note(host, id), "Three");
  });

  await test("A large package is never whole in the memory", async (host) => {
    const large = Object.fromEntries(
      Array.from({ length: 16 }, (_, i) => [`${i}.json`, randomBytes(2 ** 20)]),
    );
    const extensions = [
      { kind: "job", path: "0.json", export: "Large", options: {} },
    ];
    const before = await host.usage();
    const started = performance.now();
    const [status, text] = await upload(
      host,
      archive("@team/large", large, { extensions }),
    );
    const time = Math.round(performance.now() - started);
    assert.equal(status, 200, text);
    assert.equal(stored(host).length, 17);
    const after = await host.usage();
    const grown = (after.memory - before.memory) / 2 ** 20;
    assert(grown < 12, `${grown} MB`);
    return `${time} ms, and ${grown.toFixed(1)} MB more memory`;
  });
});
finish();
