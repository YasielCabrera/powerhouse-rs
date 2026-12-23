# Move from the TypeScript CLI and servers

You can move one part at a time, because Rust and TypeScript peers synchronize the same documents. **Make a backup first, and try each step with a copy of your data.**

This port follows Powerhouse `6.3.0-dev.30`. It only opens structured, code-first documents. [Differences from TypeScript](differences.md) lists what differs, with its effect and what to do. Read the areas that you use before you start.

## What stays the same

- Documents keep their IDs, operations, timestamps, hashes and signatures.
- Clients use the same GraphQL API and sync protocol.
- Most variables and `powerhouse.config.json` keep their names. A server logs a warning for each variable [without an effect](settings.md#typescript-variables-without-an-effect).
- A TypeScript package can run in a Rust server. Its code does not change.

## What does not move by itself

- **The store.** Both servers read the same variables for the database but use different formats. The Rust server refuses a TypeScript store, and changes nothing in it.
- **The key of the server.** A Rust server makes its own key. Policies that name the earlier key do not apply to it.
- **Models of the earlier format.** A package with only such models does not load. [Convert it](packages.md#convert-models-of-the-earlier-format) with the TypeScript CLI first.
- **Packages.** A Rust server never downloads code. Approve each package [with one command](packages.md#add-a-published-package-to-a-server).

## The command line

`ph-rs` uses the command names of `ph`. [Commands of `ph-rs`](commands.md) has a row for each one, with the closest command where one is missing. `ph-rs login` keeps its own sign-in, so sign in once again.

A TypeScript package project stays a TypeScript project. Build it with `ph`. Use `ph-rs dev --watch` to run it in a Rust server.

## A server

1. **Read the warnings of the settings.** Start the Rust server with the environment of the old one, but with an empty data folder and no database URL. `ph-switchboard --data-dir trial --check` prints one warning for each variable without an effect. It stops at a setting that would be unsafe.
2. **Set `DEFAULT_PROTECTION`.** The default is `false` in TypeScript and `true` in Rust. It decides who can use documents [without permissions of their own](operations.md#execution-and-service-settings).
3. **Check who confirms the sign-in.** `RENOWN_SOURCE=remote` works without a change. [The other values](operations.md#move-the-credential-checks-of-a-typescript-server) need a step before the first start.
4. **Approve the packages** that the old server loaded.
5. **Move the documents.** Choose one way:
   - [Import the store](operations.md#import-the-store). The old server must stop. This is the complete way.
   - [Synchronize](operations.md#synchronize-with-a-server-that-keeps-running). The old server keeps running while the drives are copied. You copy the rest yourself.
6. **Check the result** before clients use it. `ph-rs doctor` replays every document. Keep the old store until you are sure.

The Rust server fails if its port is in use, and it does not try the next one. [The deployment guide](deployment.md) describes containers.

## Connect and desktop apps

- [Replace a TypeScript site](connect.md#replace-a-typescript-site). The page offers to copy the documents of the browser.
- [Replace a TypeScript desktop app](desktop.md#replace-a-typescript-desktop-app). One command imports its documents.

## Go back

The import only reads the TypeScript store, and a Rust server never writes to it. You can start the old server again with it. It does not have the changes that were made in Rust since the import. To keep both servers current, let them synchronize until you decide.
