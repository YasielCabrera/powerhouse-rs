import {
  useAttachments,
  useDocumentModelModuleById,
  useSelectedDocumentOfType,
} from "@powerhousedao/reactor-browser";
import { useState, useEffect, useRef } from "react";
import type { AttachmentRef } from "@powerhousedao/reactor";
import type { Action, PHBaseState, PHDocument } from "document-model";

interface Entry {
  name: string;
  attachment: AttachmentRef;
}
type FileDocument = PHDocument<
  PHBaseState & { global: { description: string; entries: Entry[] } }
>;

export function NotebookFiles() {
  const [doc, send] = useSelectedDocumentOfType<FileDocument, Action>(
    "lab/files",
  );
  const client = useAttachments();
  const model = useDocumentModelModuleById(
    "lab/files",
    doc.state.document.version,
  );
  const [busy, setBusy] = useState("");
  const [error, setError] = useState("");
  const running = useRef<AbortController | null>(null);
  const documentId = doc.header.id;
  useEffect(() => {
    setError("");
    setBusy("");
    return () => {
      running.current?.abort();
      running.current = null;
    };
  }, [documentId]);

  async function transfer(
    label: string,
    action: (signal: AbortSignal) => Promise<void>,
  ) {
    if (running.current) return;
    const controller = new AbortController();
    running.current = controller;
    setBusy(label);
    setError("");
    try {
      await action(controller.signal);
    } catch (e) {
      if (!controller.signal.aborted)
        setError(e instanceof Error ? e.message : String(e));
    } finally {
      if (running.current === controller) {
        running.current = null;
        setBusy("");
      }
    }
  }
  function upload(file: File) {
    if (!client || !model) return;
    void transfer("Uploading " + file.name, async (signal) => {
      const result = await client.upload({
        file,
        fileName: file.name,
        mimeType: file.type || "application/octet-stream",
        documentId,
        signal,
      });
      signal.throwIfAborted();
      const entry: Entry = { name: file.name, attachment: result.ref };
      const action = model.actions.addFile(entry);
      await new Promise<void>((resolve, reject) =>
        send(
          action,
          (errors) => reject(new Error(errors.map((x) => x.message).join(" "))),
          (_, outcome) => {
            if (!outcome.rejected.length) resolve();
            else reject(new Error("The file reference was rejected."));
          },
        ),
      );
    });
  }
  function save(entry: Entry) {
    if (!client) return;
    void transfer("Downloading " + entry.name, (signal) =>
      client.saveAttachment(
        { documentId, ref: entry.attachment, signal },
        { fileName: entry.name },
      ),
    );
  }
  const { description, entries } = doc.state.global;
  return (
    <section className="field-paper">
      <div className="field-page field-files">
        <header>
          <span className="field-kicker">
            <svg
              width="16"
              height="16"
              viewBox="0 0 24 24"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.9"
              strokeLinecap="round"
              strokeLinejoin="round"
              aria-hidden
            >
              <path d="m20 11-8 8a6 6 0 0 1-9-8l9-9a4 4 0 1 1 6 6l-8.5 8.5a2 2 0 0 1-3-3l8-8" />
            </svg>
            Attachments
          </span>
          <h2>{doc.header.name}</h2>
          {description && <p>{description}</p>}
        </header>
        <div className="files-toolbar">
          <strong>
            {entries.length === 1 ? "1 file" : entries.length + " files"}
          </strong>
          {client && model && (
            <label className="file-upload">
              Add a file
              <input
                type="file"
                disabled={!!busy}
                aria-label="Add a file"
                onChange={(e) => {
                  const file = e.currentTarget.files?.[0];
                  e.currentTarget.value = "";
                  if (file) upload(file);
                }}
              />
            </label>
          )}
        </div>
        {!client && (
          <p role="status">
            Connect a Switchboard to upload and download files.
          </p>
        )}
        {busy && (
          <p role="status">
            {busy}{" "}
            <button onClick={() => running.current?.abort()}>Cancel</button>
          </p>
        )}
        {error && <p role="alert">{error}</p>}
        <ul>
          {entries.map((entry, i) => (
            <li key={entry.attachment + i}>
              <span>{entry.name}</span>
              <button
                disabled={!client || !!busy}
                onClick={() => save(entry)}
                aria-label={"Download " + entry.name}
              >
                Download
              </button>
            </li>
          ))}
        </ul>
        {!entries.length && client && (
          <p className="field-empty">
            Add a file to share it with readers of this document.
          </p>
        )}
      </div>
    </section>
  );
}
