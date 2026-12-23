# Powerhouse in five minutes

Read this page if you do not know Powerhouse. The words here have the same meaning in the TypeScript version.

## Documents and actions

A **document** is a piece of structured data, such as a board with cards. Nobody changes it directly. A program sends an **action**, such as "add the card `Release`", and a function, the **reducer**, computes the new state from the old state and the action.

An applied action is an **operation**. A document keeps all its operations in order. Therefore you can see each earlier state, undo a change, and compute the state again on another computer.

A **document model** describes one type of document: its state, its actions and its reducer. You write it as code. Its name looks like `powerhouse/reactor-drive`, and it has versions, because old operations must still give the same result.

## Reactor, drives and peers

A **Reactor** stores the operations and runs the reducers. Each program with documents has one, for example a desktop app, a browser tab or a server. It works without a network. This is what **local-first** means.

A **drive** is a document that lists other documents in folders. Reactors that share a drive are **peers**. They send each other the operations that the other one does not have. If two people changed the same document offline, both sides put the operations in the same order and get the same state.

## Who did it

Each Reactor has a key and **signs** its operations. A user signs in with a wallet through **Renown**, which confirms that the key acts for the account. A peer checks the signature and the permissions before it accepts an operation.

A document can have its own permissions. A server also has a **policy** that says who can use it at all.

## The programs

| Name | What it is | Here |
| --- | --- | --- |
| **Switchboard** | A server with a Reactor and a GraphQL API | `ph-switchboard` |
| **Connect** | The application where people edit documents, in a browser or a window | The pages come from upstream. The Reactor in the browser is Rust |
| **Command line** | It makes projects, runs servers and maintains stores | `ph-rs` |

## Add your own parts

| Part | What it does |
| --- | --- |
| **Editor** | Shows a document and sends actions |
| **Processor** | Follows the operations and fills a table for searches |
| **Subgraph** | Adds queries and mutations to the GraphQL API |
| **Workflow** | Runs steps after an event, such as a webhook |
| **Package** | Holds these parts, so that a server or an app can load them |

## Next

- [Install the tools](install.md) and run `ph-rs init`.
- [Write an application](applications.md) with a model, an editor and a subgraph.
- [Run a server](operations.md#serve-the-local-example), or [deploy one](deployment.md).
- [Move from TypeScript](moving.md) if you use Powerhouse already.
- [Find the cause of a problem](troubleshooting.md).
