// The Sprint model after two edits that keep its version: another description
// and an optional input field.
import { defineDocumentModel, materialize, ph } from "document-model";

const Task = ph.object("SprintTask", {
  fields: {
    id: ph.String({ required: true }),
    title: ph.String({ required: true }),
    done: ph.Boolean({ required: true }),
  },
});
const sprint = defineDocumentModel({
  id: "lab/sprint",
  name: "Sprint",
  version: 1,
  description: "The goal and the tasks of a sprint",
  extension: "sprint",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("SprintState", {
        fields: {
          name: ph.String({ required: true }),
          goal: ph.String({ required: true }),
          tasks: ph.list(ph.ref(Task, { required: true }), { required: true }),
        },
      }),
      initialValue: { name: "", goal: "", tasks: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});
const DuplicateTask = ph.error("DuplicateTask", { code: "DUPLICATE_TASK" });
const MissingTask = ph.error("MissingTask", { code: "MISSING_TASK" });
const planning = sprint.module("planning", {
  operations: ({ global }) => ({
    renameSprint: global({
      input: ph.input({ fields: { name: ph.String({ required: true }) } }),
      reduce(state, input) {
        state.name = input.name;
      },
    }),
    setGoal: global({
      input: ph.input({
        fields: { goal: ph.String({ required: true }), reason: ph.String() },
      }),
      reduce(state, input) {
        state.goal = input.goal;
      },
    }),
    addTask: global({
      input: ph.input({
        fields: {
          id: ph.String({ required: true }),
          title: ph.String({ required: true }),
        },
      }),
      errors: [DuplicateTask],
      reduce(state, input, ctx) {
        if (state.tasks.some((task) => task.id === input.id))
          throw new ctx.errors.DuplicateTask();
        state.tasks.push({ id: input.id, title: input.title, done: false });
      },
    }),
    completeTask: global({
      input: ph.input({ fields: { id: ph.String({ required: true }) } }),
      errors: [MissingTask],
      reduce(state, input, ctx) {
        const task = state.tasks.find((task) => task.id === input.id);
        if (!task) throw new ctx.errors.MissingTask();
        task.done = true;
      },
    }),
  }),
});

export const Sprint = materialize(sprint.version({ modules: [planning] }));
