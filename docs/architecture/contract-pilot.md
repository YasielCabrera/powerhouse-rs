# The first compatibility test

**Review example for M0** · [Architecture](README.md#s04) · [Decisions](README.md#s19) · [Working proof](../interop.md)

This is a proposed test design. The input exists today. The two standardized drivers, shared report and qualification rules would be built after approval.

Imagine a new implementation whose ledger displays the right balance but whose sync client resumes at the wrong position. A final-state check would pass. This case must fail before that client can lose an edit.

## 1. Start with one signed history

Use the exact bytes of [the captured TypeScript poll](../../tests/fixtures/typescript.json) from `powerhouse-rs@57446f7`. Its SHA-256 digest is `8326141d367f3d2296132b66b6b45a3f76f0dda5c76ddfd4f52cabfa273ff75c`. The publishing step must include those bytes and the matching definition in the portable bundle. The repository path is provenance only.

| Parameter | Fixture value |
| --- | --- |
| Model | `lab/points-ledger` version 1, code-first, on `main` |
| Document | `jEZeZMLAnrOMHvfgPgOZInX6mTp-knfpfmydjwRxsz4` |
| Protocols | Base-reducer 3 and signature 2 |
| Initial conditions | Empty store, no local writes, no held work, fixed model and test identity set |
| Inbound channel | Recorded channel `p1` in an isolated fixture transport, with the recorded manifest revisions |
| Comparison | Logical history, validation outcomes, canonical global state and the two independent positions |

| Server position | Scope and index | Signed action | Observable effect |
| --- | --- | --- | --- |
| 3 | `document` / 0 | `CREATE_DOCUMENT` | Establish the document identity and declared protocol versions. |
| 4 | `document` / 1 | `UPGRADE_DOCUMENT` | Seed version 1 from version 0. The ledger starts empty with total zero. |
| 6 | `global` / 0 | `ADD_ENTRY` | Add entry `a` with label `x` and two points. |

Those numbers describe three different things. There are **three** logical operations in the complete history, the highest inbound position is **six**, and the peer has acknowledged **zero** of this client's own writes. A filtered stream can have gaps. A scope index only identifies a position in that document, branch and scope.

## 2. Review a candidate rule

**SYNC-ACK-01 · Processed work survives restart.** The receiver may advertise a processed position only after it can recover the corresponding processing outcome following a crash. Confirming an inbound position cannot discard a pending outbound edit. An acknowledged local position must refer to work actually confirmed by the remote. An exact duplicate has one logical effect.

The profile needs to define what counts as processed for a rejection, a recoverable hold and a terminal dead letter. An unprocessed row must remain recoverable. A peer can separate what it has seen from what it has processed. The lab saves an entire successful page at one time. A different implementation can stage part of a page durably and report only the progress that the selected profile permits.

Use a second rule for identity. **SIG-02 · Validate signed input.** Change the two points to three while retaining the original signature. The changed edit must produce no new domain effect. Verify the error class, routing of the rejection and recoverable progress independently. If the two drivers expose different refusal behavior, preserve both observations and decide the rule before publishing it.

## 3. Specify the interaction without coupling the languages

Give each port the same immutable bundle and a scratch store. Drive a process through UTF-8 JSON Lines. No language bindings, shared database, internal class names or installed reference runtime are required to read the cases.

| Step | Proposed driver request | Observation or assertion |
| --- | --- | --- |
| 1 | `reset` with case `ledger-01` and seed 7 | Empty replica. Record implementation, revision, selected model runtime, backend, store identity and resolved flags. |
| 2 | `deliver` the unchanged fixture | Record validation, action outcomes, effective IDs and any emitted work. Hold the next delivery until the driver confirms completion. |
| 3 | `observe` the global view plus history and positions | Compare the state below, three logical operations across scopes, inbound 6 and local acknowledgement 0. |
| 4 | Terminate the driver, start a new process and `resume` the same store | The same result must be recoverable. Do not infer durability from the first process's in-memory response. |
| 5 | Redeliver the page and observe again | No duplicate entry, no duplicate logical action and no new outbound edit. |
| 6 | Repeat from a clean store with only the signed input changed | Report the validation outcome. The receiver may retain a valid prefix. It cannot claim successful application of the invalid edit. |

Expected global state in canonical key order, without a trailing newline in the checksum input.

```json
{"entries":[{"id":"a","label":"x","points":2}],"title":"","total":2}
```

The protocol's base64 state checksum is `0PmBwcnnumzfx6NTM2y1Qvnd3Us=`. Check the state itself and each identity in addition to the checksum. Verify signatures separately. The last operation ID is `b395e4abbc11d08e3cf645d0c4225c71`.

A compact record in the [review draft](README.md#s04) shows just the fields that distinguish a balance from a cursor. A complete report must include the input digest, rule revision, test configuration, comparison paths, expected and actual values, first difference, pending and refused work, and a reproducible schedule. Never include private key material or live user data.

## 4. Protect the test from false confidence

- **Separate the two comparisons.** First compare each driver with the reviewed expected result. Then connect real request and serving peers over the public protocol. The fixture transport must never substitute for the second check.
- **Use an independent model expectation.** The captured TypeScript reactor ran the Rust reducer compiled to Wasm. That proves host integration. A defect shared by native and Wasm code could pass a direct comparison. Hand-check the three transitions above and add a separately authored code-first TypeScript model with its own expected traces in M1.
- **Keep the observations honest.** Read reported state and action outcomes from the implementation. Confirm processed positions from the next outgoing poll, returned acknowledgements and recovery behavior. Never synthesize the answer by counting fixture rows. An unavailable observation is an explicit gap.
- **Test the verifier.** Replace one expected field at a time in a disposable copy. An inbound position of 3, a local acknowledgement of 6 or a successful signature verdict on the changed input must fail at its named comparison. Distinguish an expected rejection from a broken driver or a timeout.
- **Make disagreements actionable.** A differing implementation and a disputed specification are separate outcomes. Minimize the failing trace, preserve the release unchanged and record the decision with the rule. No implicit regeneration of golden files.

## 5. Expand one invariant at a time

| Next case | Fault or variation | Required observation |
| --- | --- | --- |
| Delivery | Split between creation and upgrade. Drop the push reply, then restart. | A partial bootstrap cannot masquerade as a ready document. A retry preserves the signed action and one effect. |
| Replay | Deliver an earlier edit late, retract it, then retract the retraction. | Compare the exact local rewind under a fixed schedule. Across schedules compare effective actions and final state. |
| Jobs | Delay a required projection, then fail an optional processor. | Written and readable resolve at different times. Processor recovery leaves the original write intact. |
| Negotiation | Change capabilities with work in flight. Return `PEER_PROTOCOL_UNSUPPORTED` and re-touch. | Reproduce the bounded model's risk on real peers or document why the schedule cannot occur. Every legitimate row remains recoverable. |
| Access | Grant and revoke during offline editing, including equal-time auth and content. | Inspect historical decisions and present read permissions separately. No unauthorized state, event or attachment follows revocation. |
| Portability | Run identical documents on a native client, a browser and the other server implementation. | Match permitted visible state and history through both serving directions. Preserve each backend’s independent cursor space. |

## M0 exit review

The review should contain the frozen candidate bundle, two independently produced reports, a failing control with an exact comparison path, and a list of unresolved or unavailable observations. Establish a reviewed, reproducible answer for this case before expanding the suite. Passing this case grants no general Reactor or Switchboard compatibility claim.
