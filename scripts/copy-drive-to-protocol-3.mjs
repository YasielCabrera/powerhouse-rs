// Copies a drive of a TypeScript server, with its documents, or one document
// outside every drive, to the document protocol that the Rust server supports: base-reducer 3 and signature 2.
// It uses the original packages. Run it in your TypeScript project, or in this
// repository. Stop the server first and make a backup of its store.
//
//   node copy-drive-to-protocol-3.mjs (--drive <ID or slug> | --document <ID>) \
//     (--store .ph/reactor-storage | --store-env <variable>) \
//     [--package <module with your document models>]... \
//     [--feature-flags <JSON>] [--key .ph/.keypair.json] \
//     [--account <address>]
//
// A protected drive or document needs --account, an address that its grants
// allow to change it.
// The original drive and its documents do not change.
import { existsSync, readFileSync, realpathSync } from "node:fs";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { isDeepStrictEqual, parseArgs } from "node:util";
import {
  createCopyHeader,
  protocolVersionsFor,
} from "@powerhousedao/shared/document-model";

const driveType = "powerhouse/document-drive";
const versions = protocolVersionsFor("v2-required", { "base-reducer": 3 });

// Replaces the ids of copied documents and folders in a value. A generated id
// can be a part of a text, such as a link. A chosen id, such as "office", could
// also be a normal word, so it counts only as the whole text.
function relink(ids) {
  const generated = [...ids.keys()].filter((id) => id.length >= 36);
  const text = (value) => {
    if (ids.has(value)) return ids.get(value);
    for (const id of generated)
      if (value.includes(id)) value = value.replaceAll(id, ids.get(id));
    return value;
  };
  const walk = (value) => {
    if (typeof value === "string") return text(value);
    if (Array.isArray(value)) return value.map(walk);
    if (value === null || typeof value !== "object") return value;
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [text(key), walk(item)]),
    );
  };
  return walk;
}

const seeded = (source, header, state) => ({
  ...source,
  ...{ header, state, initialState: state, operations: {} },
});

function headerFor(source, name) {
  const { documentType, meta } = source.header;
  const header = createCopyHeader(
    { documentType, protocolVersions: versions },
    undefined,
    "v2-required",
  );
  return Object.assign(header, { name, meta: { ...meta } });
}

async function verify(read, header, state) {
  const stored = await read.get(header.id);
  for (const scope of ["global", "local", "auth"])
    if (!isDeepStrictEqual(stored.state[scope], state[scope]))
      throw Error(`The copy of ${header.name} differs from the original`);
}

async function edgesOf(read, id) {
  const edges = [];
  let page = await read.getOutgoingRelationshipEdges(id);
  for (;;) {
    edges.push(...page.results);
    if (!page.next) return edges;
    page = await page.next();
  }
}

// Folders before the nodes that are in them.
function foldersFirst(nodes) {
  const folders = nodes.filter((node) => node.kind === "folder");
  const done = new Set();
  const ordered = [];
  while (ordered.length < folders.length) {
    const next = folders.filter(
      ({ id, parentFolder }) =>
        !done.has(id) &&
        (!parentFolder ||
          done.has(parentFolder) ||
          !folders.some((folder) => folder.id === parentFolder)),
    );
    if (!next.length) throw Error("The folders contain each other");
    for (const folder of next) done.add(folder.id);
    ordered.push(...next);
  }
  return ordered;
}

/**
 * `client` is the module of a ReactorClientBuilder, or an object with its
 * `read` and `write`. Returns the ids of the drive and of each document.
 */
export async function copyDrive({ read, write }, identifier) {
  const drive = await read.get(identifier);
  if (drive.header.documentType !== driveType)
    throw Error(
      `${identifier} is a ${drive.header.documentType}. This script copies a ${driveType}`,
    );
  const { nodes } = drive.state.global;
  const sources = [];
  const skipped = [];
  for (const node of nodes.filter(({ kind }) => kind === "file"))
    try {
      sources.push({
        node,
        document: await read.get(node.id),
        edges: await edgesOf(read, node.id),
      });
    } catch (error) {
      skipped.push({ id: node.id, name: node.name, reason: error.message });
    }

  // The new ids do not depend on the contents, so all of them exist before the
  // first copy. Then each copy can already name the others.
  const ids = new Map();
  const headed = (source, name) => {
    const header = headerFor(source, name);
    ids.set(source.header.id, header.id);
    return header;
  };
  const driveHeader = headed(
    drive,
    drive.state.global.name || drive.header.name,
  );
  const headers = sources.map(({ node, document }) =>
    headed(document, node.name),
  );

  const empty = {
    ...drive.state,
    global: { ...drive.state.global, nodes: [] },
  };
  const target = driveHeader.id;
  await (await write.create(seeded(drive, driveHeader, empty))).document();
  for (const { id, name, parentFolder } of foldersFirst(nodes)) {
    const parent = ids.get(parentFolder);
    const { nodeId } = await write.drives.addFolder(target, name, parent);
    ids.set(id, nodeId);
  }

  const translate = relink(ids);
  const documents = [];
  for (const [i, { node, document }] of sources.entries()) {
    const state = translate(document.state);
    const parent = ids.get(node.parentFolder);
    const copy = seeded(document, headers[i], state);
    await (await write.drives.addFile(target, copy, parent)).document();
    await verify(read, headers[i], state);
    documents.push({ name: node.name, from: node.id, to: headers[i].id });
  }
  for (const [i, { edges }] of sources.entries())
    for (const { targetId, relationshipType, metadata } of edges)
      await (
        await write.addRelationship(
          ...[headers[i].id, ids.get(targetId) ?? targetId],
          ...[relationshipType, translate(metadata ?? undefined)],
        )
      ).readable;
  return {
    drive: { name: driveHeader.name, from: drive.header.id, to: target },
    documents,
    skipped,
  };
}

/** Copies one document that is in no drive. Its links keep their targets. */
export async function copyDocument({ read, write }, identifier) {
  const source = await read.get(identifier);
  const { documentType, id, name } = source.header;
  if (
    ["powerhouse/document-drive", "powerhouse/reactor-drive"].includes(
      documentType,
    )
  )
    throw Error(`${identifier} is a drive (${documentType})`);
  const edges = await edgesOf(read, id);
  const header = headerFor(source, name);
  await (await write.create(seeded(source, header, source.state))).document();
  await verify(read, header, source.state);
  for (const { targetId, relationshipType, metadata } of edges)
    await (
      await write.addRelationship(
        ...[header.id, targetId, relationshipType, metadata ?? undefined],
      )
    ).readable;
  return { documents: [{ name, from: id, to: header.id }], skipped: [] };
}

async function modelsOf(specifier) {
  const path = existsSync(specifier)
    ? resolve(specifier)
    : createRequire(join(process.cwd(), "package.json")).resolve(specifier);
  const library = await import(pathToFileURL(path).href);
  const models = library.documentModels ?? library;
  return {
    models: Object.values(models).filter((item) => item?.documentModel),
    manifests: Object.values(library.upgradeManifests ?? []),
  };
}

// The server writes this file next to its open store.
function isOpen(store) {
  try {
    process.kill(JSON.parse(readFileSync(store + ".lock", "utf8")).pid, 0);
    return true;
  } catch (error) {
    return error.code === "EPERM";
  }
}

async function main() {
  // The packages write their logs to the output, which holds the report.
  console.log = console.info = console.debug = console.error;
  const { values } = parseArgs({
    options: {
      drive: { type: "string" },
      document: { type: "string" },
      store: { type: "string" },
      "store-env": { type: "string" },
      package: { type: "string", multiple: true, default: [] },
      "feature-flags": { type: "string", default: "{}" },
      key: { type: "string", default: ".ph/.keypair.json" },
      account: { type: "string" },
    },
  });
  if (
    !values.drive === !values.document ||
    !values.store === !values["store-env"]
  )
    throw Error(
      "Pass either --drive or --document, and either --store or --store-env",
    );
  const { Kysely, PostgresDialect } = await import("kysely");
  let dialect;
  if (values.store) {
    if (!existsSync(join(values.store, "PG_VERSION")))
      throw Error(`${values.store} is not the store of a TypeScript server`);
    if (isOpen(values.store))
      throw Error("The server still runs. Stop it first");
    const { PGlite } = await import("@electric-sql/pglite");
    const { PGliteDialect } = await import("kysely-pglite-dialect");
    dialect = new PGliteDialect(new PGlite(values.store));
  } else {
    const { default: pg } = await import("pg");
    const connectionString = process.env[values["store-env"]];
    if (!connectionString)
      throw Error(`The variable ${values["store-env"]} is empty`);
    dialect = new PostgresDialect({ pool: new pg.Pool({ connectionString }) });
  }
  const { ReactorBuilder, ReactorClientBuilder } =
    await import("@powerhousedao/reactor");
  const { driveDocumentModelModule } =
    await import("@powerhousedao/shared/document-drive");
  const { NodeKeyStorage, RenownCryptoBuilder, RenownCryptoSigner } =
    await import("@renown/sdk/node");
  const packages = await Promise.all(values.package.map(modelsOf));
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new NodeKeyStorage(resolve(values.key)))
    .build();
  const user = values.account && {
    ...{ address: values.account, networkId: "eip155", chainId: 1 },
  };
  const module = await new ReactorClientBuilder()
    .withReactorBuilder(
      new ReactorBuilder()
        .withDocumentModelSources([
          driveDocumentModelModule,
          ...packages.flatMap(({ models }) => models),
        ])
        .withUpgradeManifests(packages.flatMap(({ manifests }) => manifests))
        .withDriveContainerTypes([driveType])
        .withExecutorConfig({
          featureFlags: JSON.parse(values["feature-flags"]),
        })
        .withKysely(new Kysely({ dialect })),
    )
    .withSigner(new RenownCryptoSigner(keys, "Copy to protocol 3", user))
    .buildModule();
  try {
    const result = values.drive
      ? await copyDrive(module, values.drive)
      : await copyDocument(module, values.document);
    process.stdout.write(JSON.stringify(result, null, 2) + "\n");
  } finally {
    await module.reactorModule.shutdown();
  }
}

if (
  process.argv[1] &&
  realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)
)
  // The packages keep timers, so the process would not end by itself.
  main().then(
    () => process.exit(0),
    (error) => {
      console.error(error.message);
      process.exit(1);
    },
  );
