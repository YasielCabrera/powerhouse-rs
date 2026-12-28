# Workflow runtime schema

`workflow-runtime.graphql` is a standalone export of the interface in `apps/switchboard/src/workflow/schema.ts` at Powerhouse revision `9d50bea2271f1350df2ad9ae87afeef76e9be629`. The Switchboard package declares the ISC license. The source file has SHA-256 `b38a6de58e1a02b5061f8875f8a40e1607ea994747dc374a59cb25daf61d632a`.

The export adds the shared `Unknown` scalar declaration, removes descriptions and prints the GraphQL syntax tree. The exported schema has SHA-256 `83346f4c176da345c12160f7690d00e5feb6daae51fc0cbef2cc2230f0199744`. The Rust server uses it for the dedicated route and for composition. The integration tests in `ph-switchboard/tests/workflow_runtime.rs` exercise both paths.

`core-blocks.json` holds the descriptor of the core piece at the same revision, as `describeBuiltinPiece` in `packages/reactor-workflow/src/pieces/builtin.ts` returns it. The editor reads the form of each core block from it. To write the file again, set `PH_TS_SOURCE` to the TypeScript checkout and run `node interop/block-forms.mjs --record`. Without `--record`, the script fails when TypeScript exports other descriptors. It also compares the answers of a Rust server with TypeScript.

`core-outputs.json` holds what each core block gives to later steps, as `blockOutputTree` in `packages/reactor-workflow/src/reactor/service.ts` answers at the same revision. TypeScript does not export most of it, so it is a copy by hand. The script compares only `schedule` and `webhook`.

`reactor-outputs.json` holds the same for the actions and triggers of the Reactor piece, without the fields that depend on a document type. The server adds these from the model. `--record` writes the file from `packages/reactor-workflow/src/reactor/output-tree.ts`.
