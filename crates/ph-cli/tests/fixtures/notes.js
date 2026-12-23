import { defineDocumentModel, materialize, ph } from "document-model";
import { words } from "@team/words";

const notes = defineDocumentModel({
  id: "team/notes",
  name: "Notes",
  version: 1,
  description: "TITLE",
  extension: "notes",
  author: { name: "Team" },
  scopes: {
    global: {
      schema: ph.object("NotesState", {
        fields: { text: ph.String({ required: true }) },
      }),
      initialValue: { text: words[0] },
    },
    local: { schema: null, initialValue: {} },
  },
});

const editing = notes.module("editing", {
  operations: ({ global }) => ({
    setText: global({
      input: ph.input({ fields: { text: ph.String({ required: true }) } }),
      reduce(state, input) {
        state.text = input.text;
      },
    }),
  }),
});

export const Notes = materialize(notes.version({ modules: [editing] }));
