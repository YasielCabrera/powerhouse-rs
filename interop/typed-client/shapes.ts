import {
  defineDocumentModelFamily,
  defineDocumentModel,
  materialize,
  ph,
} from "document-model";

const Shape = ph.interface("Shape", {
  fields: { id: ph.ID({ required: true }) },
});
const Circle = ph.object("Circle", {
  implements: [Shape],
  fields: {
    id: ph.ID({ required: true }),
    radius: ph.Float({ required: true }),
  },
});
const Group = ph.object("Group", {
  implements: [Shape],
  fields: {
    id: ph.ID({ required: true }),
    first: ph.ref(Shape, { required: true }),
  },
});
const Point = ph.object("Point", {
  implements: [Shape],
  fields: { id: ph.ID({ required: true }) },
});
const drawing = defineDocumentModel({
  id: "example/drawing",
  name: "Drawing",
  version: 1,
  description: "Shapes that share an interface.",
  extension: "draw",
  author: { name: "Powerhouse" },
  scopes: {
    auxiliaryTypes: [Circle, Group, Point],
    global: {
      schema: ph.object("DrawingState", {
        fields: {
          shapes: ph.list(ph.ref(Shape, { required: true }), {
            required: true,
          }),
        },
      }),
      initialValue: { shapes: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});
const shapes = drawing.module("shapes", {
  operations: ({ global }) => ({
    addCircle: global({
      input: ph.input({
        fields: {
          id: ph.ID({ required: true }),
          radius: ph.Float({ required: true }),
        },
      }),
      reduce(state, { id, radius }) {
        const circle = { __typename: "Circle", id, radius };
        state.shapes.push(circle, {
          __typename: "Group",
          id: id + "-group",
          first: circle,
        } as { id: string });
      },
    }),
    // A reducer that does not write the types.
    addPlain: global({
      input: ph.input({
        fields: { id: ph.ID({ required: true }), radius: ph.Float() },
      }),
      reduce(state, { id, radius }) {
        const circle = { id: id + "-circle", radius: radius ?? 1 };
        state.shapes.push({ id, first: circle } as { id: string });
      },
    }),
    addUnclear: global({
      input: ph.input({ fields: { id: ph.ID({ required: true }) } }),
      reduce(state, { id }) {
        state.shapes.push({ id });
      },
    }),
  }),
});
export const token = defineDocumentModelFamily({
  versions: [drawing.version({ modules: [shapes] })],
  upgradeManifest: {
    documentType: "example/drawing",
    latestVersion: 1,
    supportedVersions: [1],
    upgrades: {},
  },
});
export const { modules: documentModels } = materialize(token);
