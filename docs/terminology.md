# TokeiFlow glossary

[Documentation index](README.md) · [RFC 0001 computation contract](history/rfcs/0001-tokeiflow.md#4-computation-and-validity-contract)

## Graph and execution

| Term | Meaning |
|---|---|
| Computation | A versioned operation with declared inputs, output, scope and policies. |
| Target | The logical result a consumer wants, such as the flight for segment 145 in one workspace. |
| Node | One instance of a computation for a particular selection. |
| Port | A named, typed input. An edge connects another result to that port. |
| Dependency graph | A directed acyclic description of which inputs each computation consumes. |
| Snapshot | An immutable view of requested inputs and choices. |
| Provenance snapshot | A named record of the identities of a graph's inputs, parameters and results at one moment. It can be compared with another one. It holds no values and cannot restore a result. |
| Profiling report | Local counts and timings of each computation's runs and reuse. Unrelated to an execution profile or a temporal profile. |
| Plan | An explanation of hits, missing work, blocked work and decisions waiting for evidence. Inspecting a plan launches nothing. |
| Demand | An active request or subscription for a result. Policies determine when work can start. |
| Subscription | One consumer's continuing interest in a target. Several consumers may share one attempt. |
| Coordinator | The single owner of authoritative lifecycle changes. Workers can run concurrently. |
| Adapter | Code connecting application data, storage or execution to the library's contract. |
| Coalescing | Sharing one compatible execution among multiple consumers. |
| Change pruning | Stopping propagation along an edge when the upstream result remains equivalent. |
| Execution profile | Named rules an external backend must satisfy to run a computation. Part of the computation's identity. |
| Proposal | An immutable description of external work that is missing now, with estimates. Making one starts nothing. |
| Approval | The host's permission to dispatch one proposal once, before it expires. |
| Submission | One recorded attempt to have a backend run one item. It is uncertain until the provider confirms an outcome. |
| Journal | The durable record of submissions. It has one owner and is separate from result caches. |
| Reconcile | Ask providers about recorded submissions and publish verified results. |
| Deferred decision | A downstream decision awaiting an upstream result. A deferred roadmap item instead denotes work outside the MVP. |

## Identity and freshness

| Term | Meaning |
|---|---|
| Generation | A target's request sequence within an epoch. Undo advances the sequence. |
| Computation key | Identity of the requested operation and its actual semantic inputs. Equivalent undo can return to an earlier key. |
| Attempt ID | Identity of a particular execution. Retrying the same computation creates a new attempt. |
| Artifact | A validated immutable output. Its artifact ID identifies the output contents and schema. |
| Catalog | A snapshot of available evidence and locations used to decide reuse. |
| Plan ID | Identity of the reviewed work and execution assumptions. A changed proposal requires a fresh decision. |
| Binding | Association between a target and a result with recorded actual inputs. Publication makes an eligible binding visible. |
| Provenance | The inputs, producer and circumstances that produced a particular result. |
| Current | All required bindings match the requested computation under the validated contract. |
| Provisional | An explicitly permitted preview using earlier evidence. It remains ineligible for strict export. |
| Strict read | A request that accepts only a current result and otherwise reports status. |
| Superseded | A newer request owns the target. An old attempt may still be useful elsewhere. |
| Cancelled | The attempt has lost the right to publish. A remote cancellation request can remain unconfirmed. |
| Clean run | Independent evaluation from authoritative inputs without relying on existing derived results. |
| False hit / false miss | Reusing an incompatible answer / declining a compatible answer. Only the former can silently substitute invalid evidence. |
| Pin | A retention request protecting selected artifacts and necessary dependencies from ordinary eviction. |

## Video and measurement

| Term | Meaning |
|---|---|
| Play segment | An inclusive interval of presentation frames for a camera view in pb-tokei. |
| Scope | The portion of input or state that can affect a computation. It can extend beyond a play segment. |
| Sample | One required absolute presentation frame. |
| Observation | Evidence that a sample was processed, including a valid empty detection result. |
| Stride | Number of frames between regular samples. The alignment origin determines which frames lie on the grid. |
| Profile | Trusted versioned rules defining when observations can be used interchangeably. |
| Logical coverage | Requested samples already supported by compatible, validated evidence. |
| Executable work | Samples the selected worker actually needs to process given its assembly capabilities. |
| p95 | The 95th percentile of measured durations. Report workload and sample size alongside it. |
| Mutation test | A test of the suite itself using a deliberately changed implementation to see whether the suite detects a meaningful behavior change. |
