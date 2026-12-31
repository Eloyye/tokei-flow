# RFC 0001 · Incremental computation for interactive video analysis

> [!NOTE]
> **Historical specification.** This RFC preserves the pre-implementation proposal (revision 0.2) that guided TokeiFlow M0–M8. All eight milestones are now implemented in `v0.1.0` under the MIT License; see the [Documentation index](../../README.md) and [Core engine architecture](../../architecture/core-engine.md) for current guides.

| Field | Value |
|---|---|
| Project | TokeiFlow |
| Revision | 0.2 · 29 December 2026 · revised after the product interview |
| Status | Implemented through M8 (`v0.1.0`); archived as historical specification |
| Audience | Application maintainers, algorithm developers, implementers and reviewers |
| Reference consumer | [pb-tokei at 9bffe4e](https://github.com/Eloyye/pb-tokei/tree/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00) |
| First investigation | [M0 · establish the baseline and compare architectures](../milestones/M0-validation.md) |
| First usable release | M3 · embedded Rust manager with a first-class Python interface and a two-stage integration trial |
| Distribution | Independent open-source project under the MIT License (`v0.1.0`). |

**Guide** · [Scope](#1-decision-and-scope) · [Worked edit](#2-a-worked-edit) · [Architecture](#3-architecture-and-ownership) · [Validity](#4-computation-and-validity-contract) · [Publication](#5-identity-and-result-publication) · [Interfaces](#6-public-interfaces) · [Safeguards](#7-deferred-capabilities-and-safeguards) · [Open decisions](#8-adoption-and-open-decisions)

## 1. Decision and scope

Build an embeddable computation manager for interactive video analysis. A developer declares the inputs and behavior of a calculation once. TokeiFlow determines which results remain usable after an edit, coordinates the required work and explains its decisions. The application owns its data, algorithms, workers, user interface and spending authority.

**The first product test is whether ball flights and automatic ball events can share lifecycle management without changing final results or blocking editing.** Both computations already exist in pb-tokei. The trial keeps their algorithms intact and allows the host to switch back to its existing path.

### Changes from revision 0.1

| Earlier direction | Revision 0.2 |
|---|---|
| First release demonstrates partial frame coverage through a CLI | M0 measures the host. M1–M3 deliver a usable embedded manager. Temporal planning moves to M5. |
| Native Python integration depends on a later decision | Python is the first supported binding. Rust remains usable independently. |
| A specific store and remote workflow shape the implementation | The application can supply adapters. A default store comes later. The host retains control over remote operations. |
| Early verification centers on frame arithmetic | Clean-run equivalence, result freshness and safe publication take priority. Frame proofs follow the temporal module. |
| A standalone implementation prompt defines the first backlog | The [roadmap](../../roadmap.md) and [M0 brief](../milestones/M0-validation.md) replace the earlier handoff. |

The [decision register](../decisions.md) records the interview. Within this RFC **Required** means a confirmed obligation when its milestone ships. **Proposed** identifies a replaceable design choice. **Experimental** requires evidence before adoption. **Deferred** identifies accepted work outside the MVP. **Excluded** defines a product boundary. Later milestones are conditional.

### Success and limits

A final result must agree with independent clean evaluation under its declared equivalence contract. A previous answer can be useful during an edit only when its status and actual inputs remain visible. A conservative miss costs time. A false hit can silently corrupt analysis. Missing evidence therefore blocks reuse.

The main adoption measures are developer effort, correctness and time to useful feedback. The project remains worthwhile if it improves these without reducing GPU bills. The [verification strategy](../../verification/strategy.md) separates correctness gates from provisional performance budgets.

**Excluded** are ownership of annotations and undo history, sports rules, video decoding, model implementation, cloud credentials, pricing, cluster scheduling and full experiment management. No always-on service, private data or pb-tokei dependency is required to use the core.

## 2. A worked edit

A flight uses an observed ball path, court mapping, recorded shots and, when requested, player tracking. Automatic events use the observed path, repeated-frame evidence and optional tracking. The operator moves a recorded bounce while a player update is already in progress.

| Step | Operator or worker action | Expected decision |
|---|---|---|
| 1 | Player result P7 is current | A strict flight read can use P7. Record its actual identity. |
| 2 | An anchor edit requests P8 | Tracking is pending. Reuse compatible raw detections. Defer downstream decisions that need P8. |
| 3 | A bounce is corrected | Reconsider the flight using the new shot. The bounce alone leaves automatic events unchanged. |
| 4 | The UI requests a preview twice | If allowed, share one provisional fit using P7 **and the corrected shot**. Identify P8 as desired. A strict export remains pending. |
| 5 | Another anchor edit requests P9, then P8 finishes | P8 cannot publish as current for P9. A retained P8 may answer a future compatible request. |
| 6 | P9 finishes | Resolve the flight against P9. Reuse only validated final evidence. A provisional label can never simply be removed. |
| 7 | The operator undoes an edit | Create a fresh generation. A matching historical result can be selected if every relevant input matches. |

**Proposed explanation for step 4**

```text
Target       Flight for segment 145
Read mode    Preview
Result       Provisional
Using        Player solve P7, recorded shots S12, ball path B4, mapping C3
Waiting for  Player solve P8
Reused       Existing preview for the same actual inputs
Strict read  Pending
```

The stage names and identifiers illustrate the contract. The host controls presentation. A graph inspector and a Python subscriber should be able to derive the same explanation from structured data.

## 3. Architecture and ownership

```text
 Python application                 Native application       Developer CLI
 registration / decorators                  |                     |
         |                                  |                     |
    Python binding                          |                     |
         +----------------------------------+---------------------+
                                            |
                                   Rust computation manager
                           +----------------+----------------+
                           |                |                |
                     Graph planner     Coordinator       Inspection
                     and validity      and events        and reasons
                           |                |
                    Catalog snapshot   +----+-----------------+
                                       |                      |
                                 Storage adapter        Execution adapter
                                       |                      |
                                 Validated results      Host-owned workers
```

**Required.** Keep the Rust API independently usable. Exchange small typed descriptors, inline values or validated handles across language boundaries. Large arrays, video frames and tensors can stay with their owner. The host supplies stable input snapshots and tracks the lifetime of borrowed resources. No Python object address or file path serves as a persistent semantic identity.

| Component | Responsibility |
|---|---|
| Host | Own authoritative inputs, edits, workspace, model choice, user consent, UI and rollback |
| Computation definition | Declare typed inputs, scope, semantic version, cache policy, output schema and validation rules |
| Planner | Evaluate a snapshot without running algorithms, mutating storage, starting jobs or contacting services |
| Coordinator | Own state transitions, publication, subscriptions, cancellation, retries and admission to configured workers |
| Storage adapter | Resolve, validate and retain results. Support application-owned storage and a later default implementation. |
| Execution adapter | Run algorithms, report progress, support cancellation where possible and return the original attempt identity |
| Inspection interface | Expose graph relationships, actual and desired inputs, reasons, status and timing with sensitive data removed |

**Experimental.** Compare an explicit graph built from existing primitives with a Salsa-based implementation on identical workloads. Both must expose declared dependencies before dispatch and defer decisions whose inputs are unknown. Requiring a second independent graph to explain an engine's choices counts as integration cost. See the [comparison protocol](../milestones/M0-validation.md#engine-comparison).

## 4. Computation and validity contract

### 4.1 Declare the graph

**Required from M1.** Register each computation with a stable kind, developer-controlled semantic version, typed named inputs, parameter and output schemas, and a scope. Parameterize instances by a meaningful selection such as a segment, calibration span or match. A stage can manage many observations without a graph node for every frame.

Validate a snapshot before use. Reject duplicate ports, missing required inputs, incompatible types, cycles with a diagnostic path, ambiguous identifiers and references outside the workspace. Resolve only dependencies reachable from the requested result. Preserve order where it carries meaning. Give otherwise equivalent plans a stable ordering.

An optional input can be intentionally absent, available, pending or failed. Intentional absence is an explicit versioned choice. Pending and failed inputs remain unsatisfied for strict consumers. Eligible previous data may accompany either state as a preview. Encoding both absence and pending as an empty value would create a false hit.

### 4.2 Resolve demand

1. Capture the desired target, generation, input snapshot and catalog version.
2. Walk backwards from a one-time request or active subscription. A changed input makes its consumers candidates for reconsideration.
3. Compare all actual semantic inputs with validated prior evidence. Return a hit with its source, a miss with its cause, blocked work with a reason, or a deferred decision when an upstream output is unknown.
4. Return an inspectable plan. Only an execution request or an active subscription with an applicable execution policy can cause work to start.
5. Validate each new output under its original attempt. Compare it with the previous output. If the effective value is unchanged, stop propagation along that edge. Reconsider any other changed inputs independently.
6. Recheck authority before publishing. Notify interested consumers and retain the causal explanation.

**Example.** A changed landmark can produce the same effective calibration fit. Tracking can remain valid if it consumes only that fit and its other inputs are unchanged. A stage reading the raw landmark must still reconsider it.

Default to exact canonical equality. A custom comparison requires a versioned stage contract and evidence that all affected consumers preserve their decisions. A tiny difference across a classification threshold is significant. If an allegedly deterministic key produces conflicting outputs, isolate the disputed evidence and report the conflict.

### 4.3 Preserve actual dependencies

The reference consumer supplies these domain relationships through adapters. They also define integration fixtures.

| Result | Inputs that can affect it |
|---|---|
| Raw player observations | Converted video and samples, view, detector and pose weights, preprocessing, algorithm and payload versions |
| Raw ball candidates | Video and model identities, ordered window, padding, background and segment context as applicable |
| Court mapping | Calibration and lens fit, resolved registration, reference relationships, camera motion, view and spans |
| Prepared player segment | Raw observations, mapping, anchors and sampling parameters |
| Match player tracking | Prepared segments, roster, team ends, shared appearance evidence and identity propagation |
| Solved ball path | Ball candidates, effective geometry, registration, motion, view and solver version |
| Automatic events | Solved ball path, optional players, repeated-frame evidence and detector version |
| Fitted flights | Path, court mapping, optional players and ordered observed shots including contact, hitter, bounce and landing |

A late identity correction may affect earlier segments. Keep the match-wide solve until a smaller scope is shown equivalent. Host statistics continue to use authoritative recorded facts. Deleting a cache cannot delete a human edit or accept an algorithmic suggestion.

## 5. Identity and result publication

| Identity | Question answered | Rule |
|---|---|---|
| Target | What is the consumer viewing? | Workspace, selection and stage |
| Generation | Which request owns this view? | Advance even on undo. Pair with a session epoch or persist safely. |
| Computation key | Which computation is this? | Stable across retries, restarts and equivalent undo |
| Attempt ID | Which execution answered? | Unique per try |
| Artifact ID | Which validated output exists? | Identify the canonical payload and schema independently of the request |
| Plan ID | What work was reviewed? | Bind the normalized proposal, snapshot, evidence, backend capabilities and relevant policy |

A computation key includes actual named dependency identities, ordered sequences, relevant scope, parameters, method and schema versions, resolved model weights and any environment differences that change meaning. Exclude clocks, file locations, retry counts and request generations. Version the encoding. Normalize unordered fields, specify numeric treatment and reject ambiguous values. A content identifier alone cannot establish that a producer is trusted.

**Required from M3.** A single coordinator owns authoritative transitions. Workers may run concurrently. Do not hold state ownership across blocking I/O, algorithm execution or application callbacks. Applying a completion and checking its right to publish are indivisible.

For A → B → A, the third request has a new generation and may share the first computation key. A late completion cannot overwrite the current target through the first subscription. The coordinator may independently select eligible validated evidence under the third generation. Explicitly cancelled or incompatible attempts lose publication rights.

### Read and execution behavior

Freshness and work status are independent. A failed update can coexist with an eligible preview. Subscribers can inspect the underlying failure even when the preview is visible.

| Situation | Strict consumer | Preview consumer |
|---|---|---|
| All bindings current | Validated result | Same result |
| Updating with eligible older input | Pending | Provisional value with actual inputs, desired inputs, age and reason |
| Required input missing | Missing with explanation | Same unless an explicit preview rule applies |
| Update failed | Typed failure | Failure plus eligible marked preview when allowed |

Begin with explicit preview eligibility for stale player input in flight fitting. Require a compatible workspace, source, view, scope, model and schema. Evaluate equivalent safeguards for events before enabling event previews. Keep preview evidence separate and bounded. An observation with zero detections is a valid processed sample. A missing observation is unknown.

Coalesce identical compatible work within a workspace. Cancelling one subscriber detaches it. After the last consumer leaves, apply the selected policy, such as cooperative cancellation or finishing for reuse. Never let superseded work update an unrelated request. A failed computation stays failed until relevant inputs change or the caller retries. Only explicitly safe temporary failures admit bounded automatic retries.

Support immediate, demand-driven, manual, latest-only and debounced execution. Provide progress and change notifications with status queries for recovery. Bound queues and report saturation. Later execution pools, dynamic priorities, temporary edit scopes and low-priority prefetch must respect authorization. The application owns commit, discard and undo.

## 6. Public interfaces

**Required direction.** Rust and Python expose the same behavioral contract. Python offers explicit registration plus optional decorators. A host can wrap an existing function without editing the algorithm. The following sketch describes intent and makes no promise about final syntax.

```text
register   Flight ← Path, Mapping, OptionalPlayers, RecordedShots
inspect    Flight(segment 145), strict       → pending, waiting for P8
subscribe  Flight(segment 145), preview      → handle with current state and events
update     RecordedShots ← S12              → reconsider affected flight
detach     handle                           → other subscriptions remain active
```

Provide synchronous and asynchronous requests and reactive handles. Distinguish inspection from requesting work. A caller can force recomputation, invalidate a selected cache entry, inspect provenance or verify against a clean result within its execution permissions. Verification must not overwrite evidence before reporting a mismatch.

The CLI supports offline planning, explanation, graph export, benchmarking and diagnostics as the corresponding capabilities mature. Version external formats and validate bounds before allocation. Keep executable commands and unrestricted object deserialization outside adapter data. An interactive graph inspector is deferred.

## 7. Deferred capabilities and safeguards

**Storage · M4.** Support disabled, memory, persistent and combined caching per computation. Offer host adapters and a default store. Immutable files plus a transactional metadata index are proposed. Stage and validate payloads, install before committing references, and reconcile interruptions at both boundaries. Reject unsafe paths and unsupported schemas. Missing or corrupt results become explained misses. Quarantine disputed data. Apply byte budgets and recency-based eviction while protecting leases, pins and required dependencies. Report pressure if protected data exceeds budget.

**Video · M5.** Separate reuse boundaries from editorial segments. Support segment-relative and globally aligned sampling. Retain exact-segment behavior until a real profile establishes equivalence and a worker can execute the proposed work. See [temporal examples and acceptance cases](../../architecture/temporal-computation.md).

**External execution · M7.** An adapter can offer estimates for time, bytes, resources and cost. The host controls credentials, pricing, limits and consent. Bind authorization to an immutable proposal. Recheck current evidence, expiry, scope and backend before dispatch. Changed work requires a fresh plan and approval. A query, retry or prefetch cannot silently authorize paid work.

One owner persists each remote obligation separately from disposable caches. Preserve the original model, backend, attempt and cancellation intent across restarts. A lost acknowledgement means submission is uncertain. Reconcile before resubmitting. On workspace switches, detach or cancel according to host policy and isolate late outputs. Never switch executors silently. Cross-backend reuse requires demonstrated compatibility.

**Operations.** Redact paths, credentials, identities, raw media and annotation coordinates from ordinary diagnostics. Keep telemetry local by default. On a false hit, disable the affected reuse rule, preserve minimal diagnostic evidence, invalidate its namespace and compare against a clean result. Keep a reversible path to the host implementation.

## 8. Adoption and open decisions

M0–M3 are the initial direction. The [roadmap](../../roadmap.md) defines evidence for continuing, revising or stopping at every milestone. The [verification strategy](../../verification/strategy.md) governs acceptance. Use [critical-module coverage targets](../../verification/strategy.md#coverage-policy) to find gaps, then test observable behavior and challenge those tests with targeted mutations. Refactoring a correct implementation should leave the behavioral suite useful.

| Open question | Resolution |
|---|---|
| Which incremental engine and binding mechanism? | M0 comparison, isolated install and packaged launch evidence |
| Which latency and memory budgets are meaningful? | M0 measurements followed by representative M3 interaction tests |
| Does the shared manager reduce maintenance work? | Compare adapter burden and duplicated responsibilities across flights and events at M3 |
| Which store and retention semantics are appropriate? | M4 adapter and recovery experiments, including retention versus guaranteed replay |
| Can real observations move across segment boundaries? | M5 model, batch, offset, context and downstream parity trials |
| Which licenses, maintainers and compatibility commitments apply? | Resolved for `v0.1.0` under the MIT License; revisit 1.0 stability after real adoption. |

The [glossary](../../terminology.md) defines the terms used throughout this proposal. Revision 0.2 records design decisions and experiments to run. It makes no claim of a working TokeiFlow implementation or production performance.
