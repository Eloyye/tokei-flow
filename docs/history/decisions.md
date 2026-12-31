# Decision register · RFC 0001 revision 0.2

[Historical records](README.md) · [Documentation index](../README.md) · [RFC 0001](rfcs/0001-tokeiflow.md) · [Roadmap](../roadmap.md)

> [!NOTE]
> **Historical record.** This register preserves the 84 pre-implementation product interview decisions (RFC 0001 revision 0.2). All eight milestones (M0–M8) are now implemented in `v0.1.0` under the MIT License; see the [Roadmap](../roadmap.md) and [Documentation index](../README.md) for current capabilities.

The IDs refer to the 84 interview questions. The draft also used Q numbers for performance scenarios. Those are now named in the [measurement protocol](../verification/strategy.md#measurement-protocol). This register records intent. The roadmap assigns delivery stages.

**Reading the status column.** Required decisions apply when their capability ships. Proposed choices can change with evidence. Experimental items need trials. Deferred items sit outside the MVP. Excluded items stay outside the product. Context records a motivation or the close of a discussion.

**Latest correction.** Q72 changed from D to **C** after Q79. The later instruction controls the policy. Q79's numbers survive as review references. There is no strict repository-wide percentage requirement. See [coverage policy](../verification/strategy.md#coverage-policy).

## 1 · Product direction

| ID | Status | Decision |
|---|---|---|
| Q1 | Context | Prioritize reducing lifecycle complexity, preventing stale answers and building reusable infrastructure, in that order. |
| Q2 | Required | Build an independent video analysis library with pb-tokei as the first full reference consumer. |
| Q3 | Context | The project can succeed without saving GPU money. |
| Q4 | Required | Prefer the simplest practical design that meets the agreed objectives. |
| Q5 | Context | Judge success by responsive editing, easier algorithm integration, explainable validity and engineering quality. |

## 2 · Responsibilities

| ID | Status | Decision |
|---|---|---|
| Q6 | Required | Manage computation lifecycle. Applications supply algorithms and workers. |
| Q7 | Required | Propagate changes automatically from declared inputs. |
| Q8 | Required | Configure recomputation policy per computation. |
| Q9 | Required | Distinguish eligible previews from current results. |
| Q10 | Required | Reuse validated historical results after undo, redo or experimentation when retained. |
| Q11 | Required | Explain reuse, invalidation, deferral, blocking and execution decisions in structured form. |
| Q12 | Required | Support arbitrary computations in video workflows, including calculations without direct frame inputs. |

## 3 · Temporal computation and baseline

| ID | Status | Decision |
|---|---|---|
| Q13 | Required | Let each algorithm determine its natural reuse boundary independently of editorial segments. |
| Q14 | Deferred | Support global and segment-relative sampling. Validate quality before changing the host default. |
| Q15 | Required | Declare temporal scope explicitly. Unproven independence permits only conservative reuse. |
| Q16 | Required | Distinguish reusable evidence from work an available worker can actually perform. |
| Q17 | Deferred | Deliver exact reuse and dependency management before partial frame assembly. |
| Q18 | Required | Begin with M0 baseline measurements and architectural experiments. |

## 4 · Graph behavior

| ID | Status | Decision |
|---|---|---|
| Q19 | Required | Declare dependencies through typed computation inputs. |
| Q20 | Required | Evaluate on demand through subscriptions and one-time requests. |
| Q21 | Required | Stop change propagation on equivalent outputs when all other relevant inputs still match. |
| Q22 | Required | Let developers choose computation granularity and parameterize targets. |
| Q23 | Required | Preserve global dependencies until narrower recomputation is proven safe. |
| Q24 | Required | Distinguish intentional absence, pending, failure, availability and permitted preview evidence. |
| Q25 | Required | Provide structured inspection and export. M8 adds an offline interactive graph viewer. |

## 5 · Identity and persistence

| ID | Status | Decision |
|---|---|---|
| Q26 | Required | Manage target, generation, key, attempt, artifact and plan identities separately as needed. |
| Q27 | Required | Support per-stage cache policies, including disabled, memory, persistent and combined storage. |
| Q28 | Required | M4 provides a Rust storage adapter and a local file store. |
| Q29 | Required | Pass lightweight references for large payloads and allow small inline results. |
| Q30 | Required | M4 uses byte budgets, recency, pins, leases and dependency protection. Cost weighting remains deferred. |
| Q31 | Required | M8 provides named provenance snapshots and comparisons. They hold no values. Full experiment management is outside scope. |
| Q32 | Required | Developer-controlled versions determine compatibility. Automated assistance can follow. |
| Q33 | Required | Default to exact equality. Permit validated stage-specific equivalence rules. |
| Q34 | Required | Provide inspection, targeted invalidation, forced recomputation and clean verification within execution permissions. |

## 6 · Interactive coordination

| ID | Status | Decision |
|---|---|---|
| Q35 | Required | Support synchronous and asynchronous requests and reactive subscriptions. |
| Q36 | Required | Start with immediate, on-demand, latest-only, debounced and manual policies. |
| Q37 | Deferred | Distinguish transient previews from committed input changes. The host owns editing transactions. |
| Q38 | Required | Share compatible work and preserve independent subscription lifetimes. |
| Q39 | Required | Allow cooperative cancellation or authorized completion for reuse after supersession. |
| Q40 | Deferred | Let applications update execution priorities dynamically. |
| Q41 | Deferred | Support low-priority speculative requests without implicit spending authority. |
| Q42 | Required | Preserve failures until inputs change or retry is requested. Allow bounded retries of explicitly safe temporary errors. |
| Q43 | Required | Bound queues and concurrency. Extend to configurable execution pools at M6. |
| Q44 | Required | Combine state queries with events and bounded progress notifications. |

## 7 · External work

| ID | Status | Decision |
|---|---|---|
| Q45 | Required | Coordinate external execution generically through adapters. |
| Q46 | Required | Carry estimates. The host owns pricing, spending limits and billing decisions. |
| Q47 | Required | Separate side-effect-free planning from authorization tied to an immutable proposal. |
| Q48 | Deferred | Support pluggable recovery with one journal owner. Preserve the host's existing job manager initially. |
| Q49 | Required | Represent uncertain submissions explicitly and prevent blind resubmission. |
| Q50 | Required | Give remote work independent supersession policies and preserve its original identity. |
| Q51 | Required | Support multiple executors. Reuse across them only under proven compatibility. |
| Q52 | Excluded | Automatic cluster management and distributed scheduling belong to external systems. |
| Q53 | Deferred | Real cloud integration follows the local MVP and simulated recovery trials. |

## 8 · Implementation and distribution

| ID | Status | Decision |
|---|---|---|
| Q54 | Required | Use a Rust core with a first-class Python interface. Validate the boundary from M0. |
| Q55 | Experimental | Compare existing incremental infrastructure with an explicit graph built from existing primitives before choosing. |
| Q56 | Required | Embed incrementally in existing applications, one stage at a time. |
| Q57 | Required | Make explicit registration fundamental and decorators optional. |
| Q58 | Required | Keep an offline developer CLI for reproducible inspection and diagnostics. |
| Q59 | Required | Keep the native core language-independent and usable without Python. |
| Q60 | Deferred | Aim for an independent open-source library after experimental development. |
| Q61 | Context | Rust was chosen for performance potential, memory safety, correctness and engineering quality. |

## 9 · Engineering quality

| ID | Status | Decision |
|---|---|---|
| Q62 | Required | Establish clean-run equivalence for each optimization before enabling it. |
| Q63 | Required | Use property-based testing from the first implementation. |
| Q64 | Required | Keep independent reference evaluators for critical optimizations. |
| Q65 | Required | Apply formal verification selectively to critical properties with documented bounds. |
| Q66 | Required | Use a single writer for authoritative transitions and permit concurrent workers. |
| Q67 | Required | Model concurrent cancellation, completion, supersession, retries and subscriber isolation. |
| Q68 | Required | Fuzz external data boundaries as they appear. |
| Q69 | Required | Inject failures in storage and external recovery paths. |
| Q70 | Required | Calibrate performance thresholds against measured M0 workloads. |
| Q71 | Required | Introduce verification tooling in tiers as corresponding risks appear. |
| Q72 | Required | **Corrected to C.** Use critical-module coverage targets with behavioral and mutation tests. Avoid coupling tests to implementation details. |
| Q73 | Required | Initially test macOS arm64 and Linux x86-64. Verify other supported host packaging targets before adoption there. |
| Q74 | Required | Use shared behavioral conformance scenarios for native and Python interfaces. |

## 10 · Delivery and scope

| ID | Status | Decision |
|---|---|---|
| Q75 | Required | The first usable MVP is the embedded interactive manager. The standalone core is an internal milestone. |
| Q76 | Required | Follow M0–M3 initially. Treat M4–M8 as conditional capability milestones. |
| Q77 | Required | Use pb-tokei as the reference consumer while keeping the project independently buildable. |
| Q78 | Required | Review continuation, revision and stopping criteria at each milestone. |
| Q79 | Proposed | Retain 90% overall for context and 95% for critical modules as a review target under corrected Q72. Calibrate against actual code. |
| Q80 | Required | Maintain one authoritative RFC with focused supporting documents. |
| Q81 | Required | Separate requirements, proposals, experiments, deferred work and exclusions explicitly. |
| Q82 | Deferred | Consider experimental package publication after the MVP. Settle licensing and release ownership first. |
| Q83 | Required | Deliver revision 0.2 and supporting documents while preserving the first draft. Implementation is separate. |
| Q84 | Context | No additional capabilities were requested at the close of the interview. |
