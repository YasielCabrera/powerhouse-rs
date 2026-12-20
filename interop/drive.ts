// Minimal code-first parent for the lab. Membership is a reactor relationship.
// The demo never edits a listing or a folder through the drive client.
import { defineDocumentModel, materialize, ph } from "document-model";

const parent = defineDocumentModel({
  id: "lab/drive",
  // GraphQLManager checks this display name when it initializes.
  name: "DocumentDrive",
  description: "Disposable parent for the interop collection",
  version: 1,
  extension: "labdrive",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("DocumentDriveState", {
        fields: {
          name: ph.String({ required: true }),
        },
      }),
      initialValue: { name: "Rust lab" },
    },
    local: { schema: null, initialValue: {} },
  },
});

const settings = parent.module("settings", {
  operations: ({ global }) => ({
    renameDrive: global({
      input: ph.input({ fields: { name: ph.String({ required: true }) } }),
      reduce(state, input) {
        state.name = input.name;
      },
    }),
  }),
});

export const labDrive = materialize(parent.version({ modules: [settings] }));
