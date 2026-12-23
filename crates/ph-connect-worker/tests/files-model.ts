// A document that refers to attached files.
import { defineDocumentModel, materialize, ph } from "document-model";

const album = defineDocumentModel({
  id: "lab/album",
  name: "Album",
  version: 1,
  description: "References to attached files",
  extension: "album",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("AlbumState", {
        fields: {
          files: ph.list(ph.AttachmentRef({ required: true }), {
            required: true,
          }),
        },
      }),
      initialValue: { files: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});
const files = album.module("files", {
  operations: ({ global }) => ({
    addFile: global({
      input: ph.input({
        fields: { file: ph.AttachmentRef({ required: true }) },
      }),
      reduce(state, input) {
        state.files.push(input.file);
      },
    }),
  }),
});
export const Album = materialize(album.version({ modules: [files] }));
