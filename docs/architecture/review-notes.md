# Architecture review notes

[Return to the plan](README.md) · [Compare the six decisions](README.md#s19) · [Inspect the pilot](contract-pilot.md)

## What shaped this draft

All three proposals arrived at the same core design. Release the behavior contract independently, build one Rust Reactor for servers and applications, keep the current Connect client as an interoperability test, and decide separately whether to add a Rust worker.

| Proposal | What carried into the plan | Why |
| --- | --- | --- |
| 3 · Deployment and behavior | Base design. Follow one change through the host, write handle, durable history, authorized read, sync and recovery. | It tied the proposed packages to observable product behavior and gave a complete path to a protected drive test. |
| 1 · Independent conformance | Compare a fixed delivery schedule separately from eventual convergence. Require the verifier to catch deliberately incorrect results. | This catches identical bugs in two hosts and avoids requiring two peers to have identical physical logs. |
| 2 · Persistence and recovery | Separate storage interfaces from backend crates. Illustrate a lost reply with local position 4 and unrelated server position 37. | The example makes a data-loss risk visible. One number cannot safely resume both directions of a channel. |

All three proposals were available for comparison. The independent Claude review could not run because the provider reported a spending limit. The synthesis used direct inspection of both repositories and the existing proof.

## Alternatives left out

- **A shared database schema.** This couples clients to a storage engine and still leaves independent writers, browser persistence and recovery untested. Specify observable commit behavior and a portable export instead.
- **A TypeScript build as the permanent contract.** A moving implementation can change accidentally. Use it to record behavior, agree on rules and release the expected results independently.
- **Mandatory Wasm for all models.** It would exclude native implementations and some existing code-first packages. Qualify the model’s behavior separately from the host running it.
- **Another language port as a prerequisite.** Test portability with a documented process interface, independent drivers and plain-data fixtures. Rust is the only new implementation in scope.
- **Assuming platform models are ready.** The pinned host registers four families. Require structured code-first packages for the selected product before making a drive or group compatibility claim.

## Verification boundary

All 43 TypeScript source references resolved at the pinned commit. The proposed 27-package graph has 65 direct dependencies, no cycles and no dependency introduced after its consumer. The worked example matched the captured input digest, coordinates, expected global state and checksum. All eight diagrams and the 20-page PDF were checked for rendering and navigation.

The proposal adds no runtime code. Its product scenarios, fault tests and qualification reports are acceptance criteria for later work.

The proposed crate names are working names. Cargo name availability, tenancy and operating limits, supported release windows, and the exact browser storage backend remain release decisions.
