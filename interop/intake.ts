// A model for what the other lab models lack: input defaults, also in nested
// inputs and lists, and an operation with an empty input.
import { defineDocumentModel, materialize, ph } from "document-model";

const Priority = ph.enum("IntakePriority", { values: ["LOW", "HIGH"] });
const Task = ph.object("IntakeTask", {
  fields: {
    id: ph.String({ required: true }),
    priority: ph.ref(Priority),
    limit: ph.Int(),
    notes: ph.list(ph.String({ required: true }), { required: true }),
  },
});
const Detail = ph.input("IntakeDetailInput", {
  fields: {
    priority: ph.ref(Priority, { defaultValue: "LOW" }),
    limit: ph.Int({ defaultValue: 10 }),
  },
});
const Note = ph.input("IntakeNoteInput", {
  fields: {
    text: ph.String({ required: true, defaultValue: "empty" }),
    detail: ph.ref(Detail, { defaultValue: { limit: 2 } }),
  },
});

const intake = defineDocumentModel({
  id: "lab/intake",
  name: "Intake",
  version: 1,
  description: "Defaults and empty inputs",
  extension: "intake",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("IntakeState", {
        fields: {
          label: ph.String(),
          count: ph.Int(),
          tasks: ph.list(ph.ref(Task, { required: true }), { required: true }),
        },
      }),
      initialValue: { label: null, count: null, tasks: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});
const DuplicateIntake = ph.error("DuplicateIntake", {
  code: "DUPLICATE_INTAKE",
});

const requests = intake.module("requests", {
  operations: ({ global }) => ({
    mark: global({
      input: ph.input({
        fields: {
          n: ph.Int({ defaultValue: 5 }),
          label: ph.String({ defaultValue: "dflt" }),
        },
      }),
      reduce(state, input) {
        state.label = input.label ?? null;
        state.count = input.n ?? null;
      },
    }),
    addTask: global({
      input: ph.input({
        fields: {
          id: ph.String({ required: true }),
          detail: ph.ref(Detail),
          notes: ph.list(ph.ref(Note, { required: true })),
        },
      }),
      errors: [DuplicateIntake],
      reduce(state, input, ctx) {
        // The text of an author can contain a code of the server.
        if (state.tasks.some((task) => task.id === input.id))
          throw new ctx.errors.DuplicateIntake(
            "FORBIDDEN: a second " + input.id,
          );
        state.tasks.push({
          id: input.id,
          priority: input.detail?.priority ?? null,
          limit: input.detail?.limit ?? null,
          notes: (input.notes ?? []).map((note) => note.text ?? "empty"),
        });
      },
    }),
    clear: global({
      input: ph.input({ fields: {} }),
      reduce(state) {
        state.tasks = [];
      },
    }),
  }),
});

export const Intake = materialize(intake.version({ modules: [requests] }));
