import { useEffect, useRef } from "react";
import {
  OperationRejectedError,
  useEditorDocumentContext,
  useDocumentModelModuleById,
  useSelectedDocumentOfType,
  useDocumentsOfType,
  useDocumentOperations,
  useCanExecute,
  useSelectedNode,
  useSelectedDrive,
  useReactorClient,
  useSelectedDocument,
  useAttachments,
  useDocumentsInSelectedDrive,
  useDocumentById,
} from "@powerhousedao/reactor-browser";

function assert(condition: unknown, message: string) {
  if (!condition) throw new Error(message);
}

export const SprintEditor = {
  config: { id: "test-editor", name: "Sprint" },
  documentTypes: ["lab/sprint"],
  Component({ document, dispatch, documentId }: any) {
    const [doc, send] = useSelectedDocument();
    const [fromId, sendById] = useDocumentById(documentId);
    const siblings = useDocumentsInSelectedDrive();
    const [drive] = useSelectedDrive();
    const node = useSelectedNode();
    const selected = useEditorDocumentContext();
    const [typed] = useSelectedDocumentOfType("lab/sprint");
    const module = useDocumentModelModuleById("lab/sprint")!;
    const matches = useDocumentsOfType(module);
    const history = useDocumentOperations(documentId, "global", { limit: 2 });
    const allowed = useCanExecute(documentId, [
      { scope: "global", type: "SET_GOAL" },
      { scope: "header", type: "SET_NAME" },
    ]);
    const client = useReactorClient();
    const started = useRef(false);
    useEffect(() => {
      if (started.current) return;
      if (history.error) throw history.error;
      if (
        history.isLoading ||
        allowed.status === "loading" ||
        allowed.status === "idle"
      )
        return;
      assert(
        allowed.status === "ready" &&
          allowed.anyAllowed &&
          !allowed.allAllowed &&
          allowed.evaluations?.[0].decision === "allow",
        "authorization check",
      );
      if (history.operations.length === 2 && history.hasNextPage) {
        history.fetchNextPage();
        return;
      }
      assert(
        history.operations.length === 4 && history.hasNextPage,
        "two history pages",
      );
      assert(
        selected?.[0] === doc && typed === doc && matches.documents[0] === doc,
        "model context",
      );
      assert(
        node?.id === documentId && drive.header.name === "Product studio",
        "drive context",
      );
      started.current = true;
      assert(
        send === dispatch && doc === document && fromId === doc,
        "selected document context",
      );
      assert(siblings?.length === 3, "opt-in drive context");
      assert(
        doc.header.revision.global > 0 && doc.operations.global.length === 0,
        "revision snapshot",
      );
      assert(
        doc.header.id === documentId,
        "editor received the wrong document",
      );
      let errorSeen = false;
      const other = siblings!.find((d) => d !== doc)!;
      const actions = module.actions as any;
      void client!.write
        .execute(other.header.id, "main", [
          actions.setGoal({ goal: "forbidden" }),
        ])
        .then(
          () => {
            throw new Error("sibling write unexpectedly allowed");
          },
          () =>
            sendById(
              actions.completeTask({ id: "missing-task" }),
              (errors: any[]) => {
                assert(
                  errors.length === 1 &&
                    errors[0] instanceof OperationRejectedError &&
                    errors[0].kind === "reducer-error" &&
                    errors[0].documentId === documentId,
                  "expected a typed rejection",
                );
                errorSeen = true;
              },
              (result: any, outcome: any) => {
                assert(
                  errorSeen &&
                    outcome.rejected.length === 1 &&
                    result.state.global.tasks.length === 4,
                  "callbacks in order",
                );
                dispatch([
                  actions.setGoal({ goal: "Web editor callbacks verified" }),
                  actions.addTask({
                    id: "web-1",
                    title: "Verify the release build",
                  }),
                ]);
              },
            ),
        );
    }, [allowed, history]);
    const { global } = doc.state as typeof doc.state & {
      global: { goal: string; tasks: { id: string; title: string }[] };
    };
    return (
      <section>
        <h3>{global.goal}</h3>
        <ul>
          {global.tasks.map((task) => (
            <li key={task.id}>{task.title}</li>
          ))}
        </ul>
      </section>
    );
  },
};

// Runs inside the installed webview using the official browser hooks and
// attachment client. Larger than one IPC message, with non-UTF-8 bytes.
export const FilesEditor = {
  config: { id: "test-files", name: "Release files" },
  documentTypes: ["lab/files"],
  Component({ documentId }: { documentId: string }) {
    const [doc] = useSelectedDocument();
    const service = useAttachments();
    const model = useDocumentModelModuleById("lab/files")!;
    const reactor = useReactorClient();
    const started = useRef(false);
    useEffect(() => {
      if (started.current) return;
      started.current = true;
      if (!service) throw Error("Missing attachment service");
      const client = service;
      const send = async (action: any) => {
        const result = await reactor!.write.execute(documentId, "main", [
          action,
        ]);
        await result.readable;
      };
      void (async () => {
        const bytes = Uint8Array.from(
          { length: 1024 * 1024 + 7 },
          (_, i) => i % 251,
        );
        const file = new File([bytes], "release.bin", {
          type: "application/octet-stream",
        });
        const result = await client.upload({ file, documentId });
        const ref = result.ref;
        const read = async () => client.downloadBlob({ documentId, ref });
        assert(
          await read().then(
            () => false,
            () => true,
          ),
          "unlinked upload must stay private",
        );
        const api = model.actions as any;
        await send(api.addFile({ attachment: ref, name: file.name }));
        const download = await read();
        const saved = new Uint8Array(await download.blob.arrayBuffer());
        assert(
          saved.length === bytes.length &&
            saved.every((v, i) => v === bytes[i]),
          "attachment mismatch",
        );
        assert(
          (await client.upload({ file, documentId })).ref === ref,
          "deduplication changed reference",
        );
        await send(
          api.setDescription({ description: "Attachment round trip verified" }),
        );
      })();
    }, [service, documentId, model, reactor]);
    return (
      <section style={{ padding: 32 }}>
        <h2>{doc.header.name}</h2>
        <p>
          {
            (
              doc.state as typeof doc.state & {
                global: { description: string };
              }
            ).global.description
          }
        </p>
        <p>release.bin · 1,048,583 bytes</p>
      </section>
    );
  },
};
