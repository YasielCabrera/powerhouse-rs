// The part of the app in the page of a package editor. The page runs it before
// the package. It is a classic script without imports.
{
  const post = (value) => window.ipc.postMessage(JSON.stringify(value));
  window.addEventListener("error", (event) =>
    post({ type: "error", message: event.message }),
  );
  window.addEventListener("unhandledrejection", (event) =>
    post({ type: "error", message: String(event.reason) }),
  );

  // The keys of the window for undo and redo. As in Connect, a field keeps them.
  const mac = window.navigator.userAgent.includes("Mac");
  const press = (event) => {
    if (event.defaultPrevented) return;
    const [target] = event.composedPath();
    const field =
      target.isContentEditable || target.matches?.("input, textarea, select");
    const command = mac
      ? event.metaKey && !event.ctrlKey
      : event.ctrlKey && !event.metaKey;
    if (field || !command || event.altKey || !event.key) return;
    // A keyboard with other letters has these ones only in the code.
    const letter = /^[ -~]$/.test(event.key)
      ? event.key.toLowerCase()
      : { KeyY: "y", KeyZ: "z" }[event.code];
    const again = letter === "y" && !mac && !event.shiftKey;
    if (letter !== "z" && !again) return;
    event.preventDefault();
    const redo = again || event.shiftKey;
    post({ type: "host", request: { keys: { redo } } });
  };
  // The editor can listen on the window too, so each key puts this listener
  // behind all others.
  window.addEventListener(
    "keydown",
    () => {
      window.removeEventListener("keydown", press);
      window.addEventListener("keydown", press);
    },
    true,
  );

  // The app sends only what the page does not have, and `null` for what is
  // gone. The package gets everything, with the same objects as before for
  // the parts that did not change.
  const parts = new Map();
  const documents = new Map();
  const take = (target, changes) => {
    for (const [name, value] of Object.entries(changes))
      if (value === null) target.delete(name);
      else target.set(name, value);
  };
  let siblings;
  window.powerhouseParts = ({ driveDocuments, ...changes }) => {
    take(parts, changes);
    take(documents, driveDocuments ?? {});
    if (driveDocuments || changes.nodes) {
      const files = (parts.get("nodes") ?? []).map(({ id }) => id);
      siblings = files.flatMap((id) => documents.get(id) ?? []);
    }
    const packet = Object.fromEntries(parts);
    if (parts.has("drive")) packet.driveDocuments = siblings;
    window.powerhouse.render(packet);
  };
  post({ type: "boot" });
}
