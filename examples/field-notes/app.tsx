import { useSelectedDocumentOfType } from "@powerhousedao/reactor-browser";
import { useState } from "react";
import type { DocumentOf, ActionOf } from "document-model";
import { Sprint } from "./models.mjs";
import { NotebookFiles } from "./files.js";
import "./editor.css";

export const manifest = {
  name: "@lab/field-notes",
  description: "Sprint goals and team checklists",
  category: "app",
};

type SprintAction = ActionOf<typeof Sprint>;

export function Checklist() {
  const [doc, dispatch] = useSelectedDocumentOfType<
    DocumentOf<typeof Sprint>,
    SprintAction
  >("lab/sprint");
  const { goal, tasks } = doc.state.global;
  const [filter, show] = useState<"All" | "Open" | "Done">("All");
  const [editing, edit] = useState(false);
  const [problem, setProblem] = useState("");
  const total = tasks.length;
  const completed = tasks.filter((t) => t.done).length;
  function send(action: SprintAction) {
    setProblem("");
    dispatch(action, (errors) =>
      setProblem(errors.map((error) => error.message).join(" ")),
    );
  }
  return (
    <section className="field-paper" data-testid="project">
      <div className="field-page">
        <header>
          <div className="field-kicker">
            <svg
              aria-hidden="true"
              width="19"
              height="19"
              viewBox="0 0 24 24"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.8"
            >
              <rect x="5" y="3" width="15" height="18" rx="2" />
              <path d="M3 8h4M3 12h4M3 16h4m3-4 2 2 4-5" />
            </svg>{" "}
            Sprint checklist
          </div>
          <h2>{doc.header.name}</h2>
          {editing ? (
            <form
              className="field-goal"
              onSubmit={(e) => {
                e.preventDefault();
                const value = String(
                  new FormData(e.currentTarget).get("goal") ?? "",
                ).trim();
                if (value !== goal)
                  send(Sprint.actions.setGoal({ goal: value }));
                edit(false);
              }}
            >
              <input
                autoFocus
                aria-label="Sprint goal"
                name="goal"
                defaultValue={goal}
                placeholder="What should the team accomplish?"
                onKeyDown={(e) => {
                  if (e.key === "Escape") edit(false);
                }}
              />
              <button type="submit">Save</button>
              <button type="button" onClick={() => edit(false)}>
                Cancel
              </button>
            </form>
          ) : (
            <div className="field-summary">
              <p role="status">{goal}</p>
              <button type="button" onClick={() => edit(true)}>
                {goal ? "Edit goal" : "+ Add a goal"}
              </button>
            </div>
          )}
        </header>
        <div className="field-count">
          <span>
            {completed} of {total} complete
          </span>
          <span>{total ? Math.round((100 * completed) / total) : 0}%</span>
        </div>
        <progress
          max={total || 1}
          value={completed}
          aria-label="Sprint progress"
        />
        <nav aria-label="Filter tasks">
          {(["All", "Open", "Done"] as const).map((item) => (
            <button
              type="button"
              key={item}
              aria-pressed={filter === item}
              onClick={() => show(item)}
            >
              {item}
            </button>
          ))}
        </nav>
        <form
          className="field-compose"
          onSubmit={(e) => {
            e.preventDefault();
            const form = e.currentTarget;
            const title = String(new FormData(form).get("task") ?? "").trim();
            if (!title) return;
            send(Sprint.actions.addTask({ id: crypto.randomUUID(), title }));
            form.reset();
            if (filter === "Done") show("All");
          }}
        >
          <input
            required
            aria-label="New task"
            name="task"
            placeholder="Add a task…"
            autoComplete="off"
          />
          <button type="submit">Add task</button>
        </form>
        {problem && (
          <p className="field-error" role="alert">
            {problem}
          </p>
        )}
        <ul>
          {tasks
            .filter((t) => filter === "All" || t.done === (filter === "Done"))
            .map((task) => (
              <li key={task.id}>
                <button
                  type="button"
                  disabled={task.done}
                  aria-label={
                    task.done
                      ? "Completed " + task.title
                      : "Complete " + task.title
                  }
                  onClick={() =>
                    send(Sprint.actions.completeTask({ id: task.id }))
                  }
                >
                  <svg
                    aria-hidden="true"
                    width="15"
                    height="15"
                    viewBox="0 0 16 16"
                  >
                    <path
                      d="M3 8l3 3 7-7"
                      fill="none"
                      stroke="currentColor"
                      strokeWidth="2"
                      strokeLinecap="round"
                    />
                  </svg>
                </button>
                <span>{task.title}</span>
              </li>
            ))}
        </ul>
        <p className="field-empty">
          {filter === "All"
            ? "Add your first task to get started."
            : filter === "Open"
              ? "No open tasks."
              : "Completed tasks will appear here."}
        </p>
      </div>
    </section>
  );
}
export const editors = [
  {
    config: { name: "Files", id: "files-ui" },
    documentTypes: ["lab/files"],
    Component: NotebookFiles,
  },
  {
    config: { name: "Sprint", id: "sprint-ui" },
    documentTypes: ["lab/sprint"],
    Component: Checklist,
  },
];
