Use these tools to read and change the documents of a Powerhouse Reactor.

- Document model: the template of a type of document, such as `powerhouse/reactor-drive`. It defines the state and the actions.
- Document: an instance of a document model. Every change becomes an operation in its history.
- Drive: a document that holds folders and files. The files are other documents.
- Action: a change that you propose, with a `type` and an `input`.

How to work:

1. `getDrives` lists the drives, `getDocuments` the documents in one, and `getDocument` or `getDrive` reads one. These cut long texts and lists. Pass a JSONPath as `filter` to read a part in full.
2. `getDocumentModels` lists the types. Call `getDocumentModelSchema` with `compact: true` before you change a document, for each action with its scope and input.
3. `createDocument` creates a document. Pass `driveId` to file it in a drive, and `parentFolder` for a folder of that drive.
4. `addActions` changes a document. Send many actions in one call. All of them are checked first, and one invalid action refuses the whole call. Afterwards, `success` is false if an action was not applied, and its result has the `error`.
5. `addDrive` creates a drive, `addRemoteDrive` connects one of another server by its link, such as `https://example.org/d/team`, and `deleteDrive` deletes one. They need an administrator. `deleteDrive` keeps the documents in the drive.

If this server runs workflows, it also has these tools:

1. `listWorkflowCoreBlocks` returns the built-in blocks, the syntax of expressions and the rules for a `powerhouse/workflow` document. Read it before you build one with `createDocument` and `addActions`.
2. `getConnectors` finds pieces, `getWorkflowPieceBlocks` lists the blocks of a piece, and `getWorkflowBlockConfig` describes the config of one block.
3. `getConnections` shows which connections miss a value, and `checkConnection` tests one. Never ask for a password or a token, and never put one in a document. A person enters it in the connection editor.
4. `fireWorkflow` starts a workflow, and `listWorkflowRuns` shows what happened.

The operator can turn off the tools that write. Use only the tools in the list of this server.

A failed call has `_meta.error` with one of these codes:

- `NOT_FOUND`: the document, type or operation does not exist.
- `FORBIDDEN`: the caller has no permission, or the operator turned the tool off. A caller who is not an administrator also gets this for a document that does not exist.
- `INVALID_ACTION`: an argument or an action is wrong. `failures` lists each rejected action.
- `REDUCER_ERROR`: the document model or the server could not apply the change.
- `CONFLICT`: someone else changed the same data. Read it again before you retry.
- `WRITE_UNCONFIRMED`: the server lost its database, and the change can be done already. Read the document, or the new ones in `documentIds`, before you send it again.
