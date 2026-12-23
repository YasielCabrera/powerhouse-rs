// The features around an editor, in the official Connect with the worker of
// TypeScript and with the one of Rust.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { basename, join } from "node:path";
import { rust, until } from "../../../../interop/mesh-peer.mjs";

const plugins = "@powerhousedao/connect/plugins/";
export const composition = [
  { module: plugins + "generic" },
  { module: plugins + "assistant" },
  { module: "@lab/sample-plugin", config: { color: "green" } },
];
const model = "/sample-model";

// A model behind the interface of OpenAI. It asks for one tool, and then
// answers with the title that the tool found.
export function assistant(req, res) {
  if (!req.url.startsWith(model + "/chat/completions")) return false;
  let body = "";
  req.on("data", (part) => (body += part));
  req.on("end", () => {
    const { messages, tools } = JSON.parse(body);
    const last = messages.at(-1);
    const id = /document ([\w-]+)/.exec(
      JSON.stringify(messages.findLast((m) => m.role === "user").content),
    )[1];
    const answer =
      last.role === "tool"
        ? {
            content: String(last.content).includes("Meet the team")
              ? "The sprint includes the team meeting."
              : "The tool answered " + last.content,
          }
        : {
            tool_calls: [
              {
                index: 0,
                id: "call-1",
                type: "function",
                function: {
                  name: tools.find((t) => t.function.name === "getDocument")
                    .function.name,
                  arguments: JSON.stringify({ id }),
                },
              },
            ],
          };
    const send = (delta, finish_reason = null) =>
      res.write(
        "data: " +
          JSON.stringify({
            id: "answer",
            object: "chat.completion.chunk",
            created: 1,
            model: "sample",
            choices: [{ index: 0, delta, finish_reason }],
          }) +
          "\n\n",
      );
    res.writeHead(200, { "content-type": "text/event-stream" });
    send({ role: "assistant", ...answer });
    send({}, answer.tool_calls ? "tool_calls" : "stop");
    res.end("data: [DONE]\n\n");
  });
  return true;
}

export async function features({ page, origin, id, warnings, temp, online }) {
  const route = page.url();
  page.setDefaultTimeout(20000);
  const find = (text) => page.getByText(text, { exact: true }).first();
  const button = (name) => page.getByRole("button", { name, exact: true });
  const read = () =>
    page.evaluate(
      async (id) =>
        (await window.ph.reactorClient.read.get(id)).state.global.goal,
      id,
    );

  // Undo and redo of the standard toolbar.
  const goal = await read();
  await button("Edit goal").click();
  await page.getByLabel("Sprint goal").fill("Plan the next release");
  await button("Save").click();
  await find("Plan the next release").waitFor();
  await page.getByTestId("toolbar-undo-button").click();
  await find(goal).waitFor();
  await page.getByTestId("toolbar-redo-button").click();
  await find("Plan the next release").waitFor();
  assert.equal(await read(), "Plan the next release");
  console.log("PASS toolbar undo and redo");

  // The revision history lists the edits with their action.
  await page.getByTestId("toolbar-history-button").click();
  const timeline = page.getByTestId("revision-timeline");
  await timeline.getByText("SET_GOAL").first().waitFor();
  await timeline.getByText("ADD_TASK").first().waitFor();
  console.log("PASS revision history");
  await page.goto(route);

  // The composition has a plugin that Connect does not know. TypeScript
  // reports and skips it too. The routes of a package work.
  assert(
    warnings.some(
      (text) => text.includes("@lab/sample-plugin") && text.includes("SKIPPED"),
    ),
    "missing report of the unknown plugin",
  );
  await page.goto(origin + "/settings");
  await page.getByText("Sample plugin", { exact: true }).first().click();
  await page.getByText("Settings of the sample plugin").waitFor();
  console.log("PASS plugins and the page of a package");

  // The composition turns the assistant on. Its tool reads through the worker.
  await page.evaluate(
    (baseUrl) =>
      localStorage.setItem(
        "ph-ai-chat-settings",
        JSON.stringify({
          enabled: true,
          baseUrl,
          apiKey: "sample",
          model: "sample",
          autoApproveWrites: false,
        }),
      ),
    model,
  );
  await page.goto(route);
  await page.getByRole("button", { name: "Open AI chat" }).click();
  await page
    .getByPlaceholder("Ask the assistant")
    .fill("What is in document " + id + "?");
  await page.getByRole("button", { name: "Send message" }).click();
  await page.getByText("The sprint includes the team meeting.").waitFor();
  await page.getByRole("button", { name: "Close AI chat" }).last().click();
  console.log("PASS assistant");

  await button("Show reviews").click();
  const reviews = page.getByRole("status", { name: "Reviews" });
  await until(
    async () => assert.equal(await reviews.innerText(), "0"),
    "analytics query",
  );
  await button("Add a review").click();
  await until(
    async () => assert.equal(await reviews.innerText(), "2"),
    "analytics update",
  );
  console.log("PASS analytics hooks");

  // This is the last step, because the list of uploads stays on the page.
  // Export with the toolbar and open the file in another Rust peer. That peer
  // exports a document of its own, and Connect imports it.
  await page.evaluate(() => {
    delete window.showSaveFilePicker;
  });
  const [download] = await Promise.all([
    page.waitForEvent("download"),
    page.getByTestId("toolbar-download-button").click(),
  ]);
  assert.match(download.suggestedFilename(), /\.phd$/);
  const exported = join(temp, "exported.phd");
  await download.saveAs(exported);
  const file = join(temp, "Harbor notes.phdm");
  const peer = await rust("--document-drive");
  let other;
  try {
    assert.equal(await peer.call("import", { path: exported }), id);
    const copy = await peer.get(id);
    assert.equal(copy.state.goal, "Plan the next release");
    assert(copy.state.tasks.some((task) => task.title === "Meet the team"));
    other = await peer.create("lab/sprint", "Harbor notes");
    await peer.apply(other, "ADD_TASK", { id: "tide", title: "Read the tide" });
    await peer.call("export", { id: other, path: file });
  } finally {
    await peer.close();
  }
  // The online client of TypeScript cannot add a document to a Reactor Drive.
  if (online) return;
  await page
    .getByRole("link", { name: "Trip planning", exact: true })
    .first()
    .click();
  await find("Field notes").waitFor();
  const transfer = await page.evaluateHandle(
    ([name, data]) => {
      const all = new DataTransfer();
      const bytes = Uint8Array.from(atob(data), (c) => c.charCodeAt(0));
      all.items.add(new File([bytes], name));
      return all;
    },
    [basename(file), readFileSync(file, "base64")],
  );
  for (const type of ["dragenter", "dragover", "drop"])
    await find("Field notes").dispatchEvent(type, { dataTransfer: transfer });
  await find("Harbor notes").click();
  await find("Read the tide").waitFor();
  assert(page.url().endsWith(other));
  console.log("PASS export and import of a document file");
}
