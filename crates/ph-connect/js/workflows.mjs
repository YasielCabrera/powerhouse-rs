// The published workflow package in a site with its screens. Its own document
// models are in the older format, so everything that applies an action uses the
// Rust models. Its editors keep the parts that only make actions.
import { readFileSync } from "node:fs";
import { join } from "node:path";

const inPackage = (path) =>
  /[/\\]@powerhousedao[/\\]workflow[/\\]dist[/\\]/.test(path);
const reducer = (type) => [
  "const reducer = createReducer(stateReducer);",
  `const {reducer} = baseDocumentModelsMap["powerhouse/${type}"];`,
];
const nodes = (names) =>
  `import {${names}} from "@powerhousedao/reactor-browser";\n`;
// Each part has the source file that marks its chunk, the import that it needs
// and the texts to replace. A Reactor Drive has no list of nodes in its state,
// and without these changes the connection form does not open in one.
const parts = (models) => [
  ...["workflow", "connection"].map((type) => ({
    source: `document-models/${type}/v1/gen/reducer.ts`,
    head: `import {baseDocumentModelsMap} from ${JSON.stringify(models)};\n`,
    changes: [reducer(type)],
  })),
  {
    source: "editors/workflow-editor/ui/document-options.ts",
    head: nodes("useDriveNodesCache"),
    changes: [
      [
        "function documentOptions(drives) {",
        "function documentOptions(drives, cache) {",
      ],
      [
        "of drive.state.global.nodes) {",
        "of drive.state.global.nodes ?? cache?.get(drive.header.id)?.nodes ?? []) {",
      ],
      [
        "documentOptions(useDrives() ?? [])",
        "documentOptions(useDrives() ?? [], useDriveNodesCache())",
      ],
    ],
  },
  {
    source: "editors/workflow-studio/components/WorkflowMenu.tsx",
    head: nodes("loadDriveNodes"),
    changes: [
      [
        "store?.drives?.find((drive) => drive.header.id === driveId)?.state.global.nodes ?? [];",
        "await loadDriveNodes(driveId, { refresh: true });",
      ],
    ],
  },
];

/** The esbuild plugin, for a site whose module `entry` has the package. */
export function workflowPackage({ entry, models, app, shell }) {
  return {
    name: "workflow-package",
    setup(b) {
      const pending = new Set(parts(models));
      b.onResolve({ filter: /^@powerhousedao\/workflow$/ }, ({ importer }) =>
        importer === entry ? undefined : { path: entry },
      );
      // The editors use some parts of Connect's design system. A shell keeps
      // them in one file.
      b.onResolve(
        { filter: /^@powerhousedao\/design-system\/connect$/ },
        ({ path, importer, kind }) => {
          if (!inPackage(importer)) return;
          if (shell) return { path: join(shell, "design.js") };
          return b.resolve(path, { kind, resolveDir: app });
        },
      );
      b.onLoad({ filter: /\.js$/, namespace: "file" }, ({ path }) => {
        if (!inPackage(path)) return;
        let contents = readFileSync(path, "utf8");
        for (const part of pending) {
          if (!contents.includes(`\n// ${part.source}\n`)) continue;
          for (const [from, to] of part.changes) {
            if (contents.split(from).length !== 2)
              throw Error(`Unknown ${part.source} in ${path}`);
            contents = contents.replace(from, () => to);
          }
          contents = part.head + contents;
          pending.delete(part);
        }
        return { contents };
      });
      b.onEnd(({ errors }) => {
        if (!errors.length && pending.size)
          throw Error(
            "Unknown workflow package, without " +
              [...pending].map((part) => part.source).join(", "),
          );
      });
    },
  };
}
