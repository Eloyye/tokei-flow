# Durable Result Storage

[Documentation index](../README.md) · [Roadmap](../roadmap.md) · [Storage API](../../crates/tokeiflow/src/storage/mod.rs) · [Recovery tests](../../crates/tokeiflow/tests/persistence.rs) · [Python tests](../../python/tests/test_storage.py)

## Choose a policy

Storage is opt-in. The Rust `storage` feature enables the adapter API and, on Linux and macOS, the file store. The Python wheel includes both. Choose the policy independently on each computation.

| Rust `CachePolicy` | Python `cache=` | Behavior |
|---|---|---|
| `Disabled` | `False` or `"disabled"` | Execute on demand. The result can still support downstream pruning. |
| `InMemory` | `True` or `"memory"` | Retain resident results only. This is the default. |
| `Persistent` | `"persistent"` | Read and validate a stored result on demand. Keep no historical payload in the memory catalog. |
| `Combined` | `"combined"` | Prefer resident results, promote verified durable hits, and write successful executions to both tiers. |

A missing store leaves the memory tier available where requested. The synchronous evaluator reports `Storage(NotConfigured)` on a durable miss. Planning and read-only inspections never fetch payloads or change recency. A plan reports `Storage(Unchecked)` when evaluation needs to consult the adapter. A validated hit during evaluation has source `Persistent`. Subsequent memory hits use normal catalog reasons.

## Try a restart

Run this Python example twice from the same directory. On a cold cache the function executes once. On the second run the execution count is zero.

```python
from pathlib import Path
import tokeiflow as tf

store = tf.Storage(Path("demo-cache").resolve(), budget=1 << 20)
graph = tf.GraphBuilder(workspace="demo")
graph.add_input("a", int, 3)

@graph.computation("double", version=(1, 0, 0), inputs={"x": int},
                   output=int, cache="combined")
def double(x):
    return 2 * x

graph.add_node("b", "double", {"x": "a"})
engine = graph.build(storage=store, memory_budget=4096)
result = engine.evaluate("b")
print(result.value, result.explanation["executed_count"])
with store.lease(result.computation_key):
    print(store.inspect()["bytes"])
```

For interactive work, pass the same arguments to `graph.build_coordinator` instead of `graph.build`. The coordinator keeps active publications separate from historical retention. A running request can finish with a zero-byte cache. The M3 retention and publication gates still apply. Previews, cancelled attempts and failed outputs never enter durable storage.

In Rust, set `.cache_policy(CachePolicy::Combined)` on a computation builder. Pass the validated graph to `Engine::with_storage(graph, store.clone())` or `Coordinator::with_storage(graph, config, store.clone())`. Open the handle with `Storage::open(root, budget_in_bytes)?`. Use `Catalog::with_storage` to combine this with custom executor and clock adapters. Use `Engine::set_memory_budget` or configure `Catalog::set_byte_budget` before construction.

## Ownership and validation

- Supply a private cache root. The local store reserves its `.tokeiflow` subdirectory, rejects parent traversal and symlinks, and takes a nonblocking exclusive directory lock. The reserved cache and journal directories must belong to the effective user. New directories and files use modes 0700 and 0600, subject to the process umask. Reads reject files owned by other users or with multiple hard links. Share one handle and release every clone and lease before reopening. Keep user edits, job obligations, external objects and all other authoritative state outside the reserved directory.
- Keep computation versions, schemas and equivalence contracts accurate. Every lookup starts with current inputs and the semantic key. It checks the recorded workspace, kind, version, schema, equivalence contract and port evidence. Decoding recomputes the exact artifact and content identities. Evaluation also recomputes output equivalence. Restored evidence uses attempt zero. The original producing attempt remains in storage inspection.
- The standard codecs cover scalar values, strings, blobs, dynamic values and Python inline containers and external references. Register additional Rust types on every open with `store.register_json::<T>()` for a versioned `FlowValue` implementing Serde serialization and owned deserialization. A failed lossless round trip skips the write. A reference retains only its digest. Hosts own the corresponding bytes and must ensure their availability.
- Treat storage and codecs as trusted local components. Checksums detect accidental corruption. They cannot authenticate a malicious writer who replaces both data and metadata.
- Differing exact outputs for a retained key quarantine it across restarts when the index commit succeeds. Inspect both artifact identities in `store.inspect().conflicts` before explicitly invalidating the disputed key. If the device refuses the quarantine write, the running process blocks reuse and reports a write failure. Resolve the fault and isolate that cache before reopening.

## Retention and inspection

The memory budget charges canonical encoded bytes per validated key. The durable budget charges encoded payload bytes per key, even when multiple keys share an object. Metadata, staging space, host resources, active publications and outstanding result handles are outside those limits.

Eviction selects the least recently used eligible key, breaking ties by key. A durable pin survives restart. Leases are counted and end on guard drop or Python context exit. Both protect all retained producers of the consumed artifacts transitively. A pin cannot reconstruct previously evicted inputs or guarantee future replay. Releasing a pin or the last lease rechecks the budget. Inspection reports retained bytes and pressure above budget.

Use `store.set_pinned(key, true)`, `store.lease(key)`, `store.set_budget(bytes)` and `store.inspect()`. Python accepts the full hexadecimal result key. Rust also exposes independent resident pins with `Engine::set_memory_pinned`. `clear_catalog` drops memory state. Targeted node invalidation acts on both tiers for the current workspace. Explicit storage invalidation overrides retention and only affects durable data. Existing result handles stay valid.

## Recovery and host adapters

1. Encode and round-trip the output. Stage, sync and verify its bytes before installing the digest-named object.
2. Write and sync a checksummed versioned index snapshot. Atomically rename it and sync the directory. Drop old objects only after the reference change commits.
3. On open, validate the index before sweeping staging and unreferenced objects. Reject unreadable, corrupt or unknown index formats without resetting the directory. A host can fall back to memory or open a new cache root.
4. Validate referenced payloads on demand. Missing or corrupt payloads produce explained misses and successful recomputation repairs the object. Write failures leave validated computations usable. Inspect the last 32 storage issues for read, write, schema and cleanup errors.

Implement [`StorageAdapter`](../../crates/tokeiflow/src/storage/mod.rs) for an exclusive application cache namespace and call `Storage::with_adapter(adapter, budget)`. The host supplies atomic index load and commit, immutable object installation and read, and a sweep over the live digest set. The engine owns serialization, lineage checks, retention and conflicts. The [fault-injecting host](../../crates/tokeiflow/tests/persistence.rs) demonstrates the interface.

The local adapter targets small embedded catalogs. It limits index snapshots to 32 MiB and individual payloads to 64 MiB. Commits rewrite the index, including changes to durable recency. Operations are synchronous and may hold the coordinator lock. Keep adapters local and bounded, and avoid reentering the coordinator. Use separate authoritative storage for operational records.

## Verification and adoption decision

The [shared replay](../../fixtures/persistence-v1.json) reopens the cache for each input in a two-stage chain. Both Rust and Python count algorithm calls at the worker boundary.

| Input | Clean result | Executions after open |
|---|---|---|
| 3 | 12 | 2 |
| 3 | 12 | 0 |
| 4 | 16 | 2 |
| 3 | 12 | 0 |

The recovery suite simulates storage exhaustion, failure before commit, lost acknowledgement after commit, interrupted cleanup, abandoned staging, missing objects and corrupt bytes. It also changes lineage while recomputing the index checksum, checks quarantine after restart, exercises pins and overlapping leases, and verifies that host edit and journal files survive. Run `cargo test --locked --features storage --test persistence` and `python python/check_wheel.py`.

**Decision.** Keep the file store opt-in. The synthetic replay saves four of eight executions. Production host latency, large-catalog throughput and physical power-loss behavior remain unmeasured. Existing integrations can continue to own their durable cache.
