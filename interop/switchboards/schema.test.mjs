// The schemas, which are the same text as those of a native server.
import assert from "node:assert/strict";
import { SETTINGS } from "./settings.mjs";

/** Also the graphs that an operator turns on. */
const ALL = {
  ...SETTINGS,
  server: { ...SETTINGS.server, inspectionAdmin: true },
};

export const tests = [
  [
    "Each graph has the schema of a native server",
    { own: true },
    async ({ start }) => {
      // Two new servers, because a package changes the graphs of the shared one.
      const [server, native] = await Promise.all([
        start(ALL),
        start(ALL, { kind: "native" }),
      ]);
      const schema = (from, route) =>
        from.fetch(`/graphql/${route}/schema.graphql`).then(async (answer) => {
          assert.equal(answer.status, 200, route);
          return answer.text();
        });
      for (const route of ["r", "sprint", "workflow-runtime"])
        assert(
          native.graphs.includes(route),
          `no ${route} in ${native.graphs}`,
        );
      for (const route of native.graphs) {
        const [own, expected] = await Promise.all([
          schema(server, route),
          schema(native, route),
        ]);
        assert(expected.includes("type "), route);
        assert.equal(own, expected, route);
      }
    },
  ],
];
