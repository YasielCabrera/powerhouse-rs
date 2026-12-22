# Workflow runtime schema

`workflow-runtime.graphql` is a standalone export of the interface in `apps/switchboard/src/workflow/schema.ts` at Powerhouse revision `9d50bea2271f1350df2ad9ae87afeef76e9be629`. The Switchboard package declares the ISC license. The source file has SHA-256 `b38a6de58e1a02b5061f8875f8a40e1607ea994747dc374a59cb25daf61d632a`.

The export adds the shared `Unknown` scalar declaration, removes descriptions and prints the GraphQL syntax tree. The exported schema has SHA-256 `83346f4c176da345c12160f7690d00e5feb6daae51fc0cbef2cc2230f0199744`. The Rust server uses it for the dedicated route and for composition. The integration tests in `ph-switchboard/tests/workflow_runtime.rs` exercise both paths.
