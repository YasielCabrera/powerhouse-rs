// The screen that offers to copy the documents of the TypeScript version.
import { button, surface } from "./problem.mjs";

const count = (n) => (n === 1 ? "1 document" : n + " documents");
const list = (items) => ({ items });

function skippedText(skipped) {
  return skipped.length
    ? [
        "These documents stay only in the earlier version:",
        list(
          skipped.map(
            ({ name, type, reason }) => `${name} (${type}). ${reason}`,
          ),
        ),
      ]
    : [];
}
function drivesText(drives, text) {
  return drives.length ? [text, list(drives)] : [];
}
function filesText(files) {
  return files.length
    ? [
        "Attached files are not copied. This version can load them only from a Switchboard that has them. Documents with attached files:",
        list(files),
      ]
    : [];
}

// Resolves when the user made a choice, in this tab or in another one.
export function showCopy({ call, status, wanted, link, router, onReport }) {
  const dialog = document.createElement("dialog");
  dialog.id = "ph-copy-documents";
  dialog.style.cssText = `${surface};margin:auto;padding:24px;width:min(92vw,560px);max-height:86vh;overflow:auto`;
  dialog.setAttribute("aria-labelledby", "ph-copy-title");
  dialog.oncancel = (event) => event.preventDefault();
  document.body.append(dialog);

  return new Promise((resolve) => {
    let busy = false;
    let done = false;
    let answered = false;
    const close = () => {
      dialog.remove();
      resolve();
    };
    const show = (paragraphs, actions = {}) => {
      const title = document.createElement("h2");
      title.id = "ph-copy-title";
      title.textContent = "Documents of the earlier version";
      title.style.cssText = "font-size:20px;font-weight:600;margin:0 0 12px";
      dialog.replaceChildren(title);
      for (const part of paragraphs) {
        const element = document.createElement(part.items ? "ul" : "p");
        element.style.cssText = part.items
          ? "margin:4px 0 12px;padding-left:22px;list-style:disc;max-height:22vh;overflow:auto"
          : "margin:0 0 10px";
        if (part.items)
          for (const text of part.items) {
            const item = document.createElement("li");
            item.textContent = text;
            element.append(item);
          }
        else element.textContent = part;
        dialog.append(element);
      }
      for (const [name, run] of Object.entries(actions)) {
        const element = document.createElement("button");
        element.textContent = name;
        element.style.cssText = button;
        element.onclick = run;
        dialog.append(element);
      }
      if (!dialog.open) dialog.showModal();
    };
    const attempt = async (work) => {
      busy = true;
      try {
        await work();
      } catch (error) {
        show(
          [
            "The documents were not copied completely. The earlier version still has all of them.",
            String(error?.message ?? error),
          ],
          {
            "Try again": () => attempt(open),
            "Not now": close,
            // Nothing else helps when nobody can read the earlier store.
            ...(status.offered ? { "Start empty": decline } : {}),
          },
        );
      } finally {
        busy = false;
      }
    };
    const inUse = () =>
      show(
        [
          "The earlier version is still open in another tab. Close its tabs, then try again.",
        ],
        { "Try again": () => attempt(open), "Not now": close },
      );
    const decline = () =>
      attempt(async () => {
        if (!status.offered) return close();
        await call("decline");
        close();
      });
    const start = () =>
      attempt(async () => {
        show(["Copying the documents. Keep this tab open."]);
        const report = await call("start");
        if (report.busy) return inUse();
        done = true;
        onReport();
        show(
          [
            `This version now has ${count(report.documents.length)} of the earlier version.`,
            ...drivesText(
              report.drives,
              "These drives have an earlier format. This version made a new drive for each one and put the copied documents in it:",
            ),
            ...drivesText(
              report.changed,
              "These documents are copied, but their content differs from the earlier version. Compare them before you use them:",
            ),
            ...skippedText(report.skipped),
            ...filesText(report.files),
            ...(report.disconnected.length
              ? [
                  "This site does not permit these connections. Their drives are copied, but they do not synchronize:",
                  list(
                    report.disconnected.map(
                      ({ url, reason }) => `${url} (${reason})`,
                    ),
                  ),
                ]
              : []),
          ],
          { Continue: close },
        );
      });
    const open = async () => {
      show(["Looking for documents…"]);
      const found = await call("list");
      if (answered) return close();
      if (found.busy) return inUse();
      const { documents, drives, skipped, files } = found;
      if (!documents.length && !skipped.length) {
        if (!wanted) return close();
        return show(["The earlier version has no documents in this browser."], {
          Continue: close,
        });
      }
      show(
        [
          `This browser has ${count(documents.length + skipped.length)} of an earlier version of this site. You can copy them to this version. The copy does not change the earlier version.`,
          ...(documents.length ? [list(documents)] : []),
          ...drivesText(
            drives,
            "These drives have an earlier format. The copy makes a new drive for each one, with the same name and folders:",
          ),
          ...skippedText(skipped),
          ...filesText(files),
          ...(status.accounts
            ? [
                status.user
                  ? `The documents go to the workspace of the account ${status.user}.`
                  : "You are not signed in, so the documents go to the guest workspace. To copy them to an account, start empty and sign in first.",
              ]
            : []),
          ...(status.state?.status === "complete"
            ? ["You copied them before. Only new changes are added."]
            : []),
          `You can also copy them later at ${link}`,
        ],
        {
          ...(documents.length ? { "Copy documents": start } : {}),
          [status.offered ? "Start empty" : "Cancel"]: decline,
        },
      );
    };
    router.on("ph-copy", ({ closed, failed, done: copied, total }) => {
      if (done) return;
      if (failed) {
        if (!busy) attempt(open);
        return;
      }
      if (closed) {
        // This tab shows the result of its own copy.
        answered = true;
        if (!busy) close();
      } else
        show([
          `Copying document ${copied + 1} of ${total}. Keep this tab open.`,
        ]);
    });
    if (status.exists) attempt(open);
    else
      show(["This browser has no documents of an earlier version."], {
        Continue: close,
      });
  });
}
