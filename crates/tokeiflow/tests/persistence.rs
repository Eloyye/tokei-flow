//! A10 and A14: recovery, retention and fail-closed result validation.
#![cfg(all(feature = "storage", unix))]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::os::unix::fs::symlink;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use serde::Deserialize;
use tokeiflow::{
    CachePolicy, ComputationDefinition, Coordinator, CoordinatorConfig, DependencyGraph, Digest,
    Engine, EvalError, EvalOptions, GraphBuilder, MissReason, NodeBuilder, NodeEvaluationStatus,
    NodeId, ReadMode, ReuseSource, SemanticVersion, Storage, StorageAdapter, StorageIssue,
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn graph(
    workspace: &str,
    policy: CachePolicy,
    calls: &Arc<AtomicUsize>,
) -> Result<DependencyGraph> {
    let mut g = GraphBuilder::with_workspace(workspace);
    g.add_input_with_value("a", 3_i64)?;
    let counter = calls.clone();
    g.register_computation(
        ComputationDefinition::builder::<i64>("double", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(policy)
            .build(move |inv| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 2)
            })?,
    );
    g.add_node(NodeBuilder::new("b", "double").bind("x", "a"));
    g.add_node(NodeBuilder::new("c", "double").bind("x", "b"));
    Ok(g.build()?)
}

#[derive(Deserialize)]
struct Replay {
    version: u32,
    workspace: String,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
struct Step {
    input: i64,
    output: i64,
    executions: usize,
}

#[test]
fn shared_restart_fixture() -> Result {
    let fixture: Replay =
        serde_json::from_str(include_str!("../../../fixtures/persistence-v1.json"))?;
    assert_eq!(fixture.version, 1);
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    for step in fixture.steps {
        let calls = Arc::default();
        let store = Storage::open(&root, 1024)?;
        let mut engine = Engine::with_storage(
            graph(&fixture.workspace, CachePolicy::Persistent, &calls)?,
            store.clone(),
        );
        engine.set_input("a", step.input)?;
        let before = fs::read(root.join(".tokeiflow/index")).ok();
        engine.plan("c")?;
        assert_eq!(fs::read(root.join(".tokeiflow/index")).ok(), before);
        let report = engine.evaluate_as::<i64>("c")?;
        assert_eq!(report.value, step.output);
        assert_eq!(report.value, step.input * 4);
        assert_eq!(calls.load(Ordering::SeqCst), step.executions);
        assert!(engine.catalog().is_empty());
        assert!(store.inspect().issues.is_empty());
        if step.executions == 0 {
            assert!(matches!(
                report.explanation.nodes[&NodeId::from("c")].status,
                NodeEvaluationStatus::Reused {
                    source: ReuseSource::Persistent,
                    ..
                }
            ));
        }
    }
    Ok(())
}

#[test]
fn policies_isolation_promotion_and_invalidation() -> Result {
    let store = Storage::with_adapter(Host::default(), 1024)?;
    let calls = Arc::default();
    for policy in [CachePolicy::Disabled, CachePolicy::InMemory] {
        let mut engine = Engine::with_storage(graph("one", policy, &calls)?, store.clone());
        engine.evaluate("c")?;
        assert_eq!(
            engine.evaluate("c")?.explanation.executed_count,
            if policy == CachePolicy::Disabled {
                2
            } else {
                0
            }
        );
        assert!(store.inspect().entries.is_empty());
    }
    let mut engine = Engine::with_storage(
        graph("one", CachePolicy::Persistent, &calls)?,
        store.clone(),
    );
    engine.evaluate("c")?;
    let mut other =
        Engine::with_storage(graph("two", CachePolicy::Combined, &calls)?, store.clone());
    assert_eq!(other.evaluate("c")?.explanation.executed_count, 2);
    let mut combined =
        Engine::with_storage(graph("one", CachePolicy::Combined, &calls)?, store.clone());
    assert_eq!(combined.evaluate("c")?.explanation.executed_count, 0);
    assert_eq!(combined.inspect_catalog().validated_count, 2);
    combined.invalidate_node("b")?;
    assert_eq!(combined.evaluate("c")?.explanation.executed_count, 1);
    assert_eq!(store.inspect().entries.len(), 4);
    store.set_budget(0)?;
    assert_eq!(combined.evaluate("c")?.explanation.executed_count, 0);
    combined.clear_catalog();
    assert_eq!(combined.evaluate("c")?.explanation.executed_count, 2);
    Ok(())
}

#[test]
fn recover_staging_and_orphans_without_touching_host_files() -> Result {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let cache = root.join(".tokeiflow");
    let store = Storage::open(&root, 1024)?;
    assert!(Storage::open(&root, 1024).is_err());
    drop(store);
    fs::write(root.join("edits"), "edit")?;
    fs::write(root.join("jobs"), "unacknowledged")?;
    fs::write(cache.join("pending"), b"interrupted")?;
    let orphan = cache.join(format!("{}.blob", "f".repeat(64)));
    fs::write(&orphan, "not committed")?;
    let store = Storage::open(&root, 0)?;
    assert!(!cache.join("pending").exists());
    assert!(!orphan.exists());
    assert_eq!(fs::read_to_string(root.join("edits"))?, "edit");
    assert_eq!(fs::read_to_string(root.join("jobs"))?, "unacknowledged");
    drop(store);
    symlink(root.join("edits"), cache.join("index"))?;
    assert!(Storage::open(&root, 0).is_err());
    fs::remove_file(cache.join("index"))?;
    fs::write(cache.join("index"), "tokeiflow-index-v99")?;
    assert!(Storage::open(&root, 0).is_err());
    assert!(Storage::open(root.join("../unsafe"), 0).is_err());
    assert_eq!(fs::read_to_string(root.join("edits"))?, "edit");
    Ok(())
}

#[test]
fn missing_and_corrupt_objects_are_explained_then_repaired() -> Result {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let graph = graph("one", CachePolicy::Persistent, &Arc::default())?;
    for issue in [StorageIssue::MissingObject, StorageIssue::Corrupt] {
        let store = Storage::open(&root, 100)?;
        Engine::with_storage(graph.clone(), store.clone()).evaluate("b")?;
        let file = root.join(".tokeiflow").join(format!(
            "{}.blob",
            store.inspect().entries[0].object.to_hex()
        ));
        drop(store);
        if issue == StorageIssue::MissingObject {
            fs::remove_file(file)?;
        } else {
            fs::write(file, "9")?;
        }
        let mut engine = Engine::with_storage(graph.clone(), Storage::open(&root, 100)?);
        let report = engine.evaluate_as::<i64>("b")?;
        assert_eq!(report.value, 6);
        assert!(
            matches!(report.explanation.nodes[&NodeId::from("b")].status,
            NodeEvaluationStatus::Executed {miss_reason: MissReason::Storage(actual), ..} if actual == issue)
        );
        assert_eq!(engine.evaluate("b")?.explanation.executed_count, 0);
    }
    let index = root.join(".tokeiflow/index");
    let mut bytes = fs::read(&index)?;
    *bytes.last_mut().ok_or("empty index")? ^= 1;
    fs::write(index, bytes)?;
    assert!(Storage::open(&root, 100).is_err());
    Ok(())
}

#[test]
fn pins_and_counted_leases_protect_transitive_dependencies() -> Result {
    let host = Host::default();
    let store = Storage::with_adapter(host.clone(), 100)?;
    let graph = graph("one", CachePolicy::Combined, &Arc::default())?;
    let mut engine = Engine::with_storage(graph, store.clone());
    let report = engine.evaluate("c")?;
    let key = report.computation_key.ok_or("key")?;
    store.set_pinned(key, true)?;
    assert!(engine.set_memory_pinned(key, true));
    engine.set_memory_budget(0);
    assert!(engine.inspect_catalog().pressure > 0);
    assert_eq!(engine.inspect_catalog().validated_count, 2);
    assert!(engine.set_memory_pinned(key, false));
    assert!(engine.catalog().is_empty());
    drop(engine);
    drop(store);
    let store = Storage::with_adapter(host, 0)?;
    let one = store.lease(key).ok_or("missing")?;
    let two = store.lease(key).ok_or("missing")?;
    store.set_pinned(key, false)?;
    drop(one);
    assert_eq!(store.inspect().entries.len(), 2);
    assert_eq!(store.inspect().pressure, 3);
    drop(two);
    assert!(store.inspect().entries.is_empty());
    assert_eq!(store.inspect().pressure, 0);
    assert_eq!(report.value.downcast_ref::<i64>(), Some(&12));
    Ok(())
}

#[test]
fn eviction_uses_persisted_recency_and_keeps_shared_payloads() -> Result {
    let host = Host::default();
    let store = Storage::with_adapter(host.clone(), 100)?;
    let graph = graph("one", CachePolicy::Persistent, &Arc::default())?;
    let mut engine = Engine::with_storage(graph.clone(), store.clone());
    for n in [1_i64, 2, 3, 1] {
        engine.set_input("a", n)?;
        engine.evaluate("b")?;
    }
    drop(engine);
    drop(store);
    let store = Storage::with_adapter(host, 2)?;
    let mut engine = Engine::with_storage(graph, store.clone());
    for n in [1_i64, 3, 2] {
        engine.set_input("a", n)?;
        assert_eq!(
            engine.evaluate("b")?.explanation.executed_count,
            usize::from(n == 2)
        );
    }
    store.set_budget(100)?;
    let mut other = Engine::with_storage(
        self::graph("other", CachePolicy::Persistent, &Arc::default())?,
        store.clone(),
    );
    other.set_input("a", 2_i64)?;
    other.evaluate("b")?;
    other.invalidate_node("b")?;
    assert_eq!(engine.evaluate("b")?.explanation.executed_count, 0);
    Ok(())
}

#[test]
fn disputed_output_remains_blocked_across_restart() -> Result {
    let host = Host::default();
    let mut g = GraphBuilder::new();
    let counter = AtomicUsize::default();
    g.register_computation(
        ComputationDefinition::builder::<u64>("unstable", SemanticVersion::default())
            .cache_policy(CachePolicy::Persistent)
            .build(move |_| Ok(counter.fetch_add(1, Ordering::SeqCst) as u64))?,
    );
    g.add_node(NodeBuilder::new("x", "unstable"));
    let graph = g.build()?;
    let mut engine = Engine::with_storage(graph.clone(), Storage::with_adapter(host.clone(), 100)?);
    let key = engine.evaluate("x")?.computation_key.ok_or("key")?;
    assert!(matches!(
        engine.evaluate_with("x", EvalOptions::force_target()),
        Err(EvalError::ConflictingEvidence { .. })
    ));
    drop(engine);
    let store = Storage::with_adapter(host, 0)?;
    assert_eq!(store.inspect().conflicts.len(), 1);
    let mut engine = Engine::with_storage(graph, store);
    assert!(matches!(
        engine.evaluate("x"),
        Err(EvalError::Blocked { .. })
    ));
    assert!(engine.invalidate_key(&key));
    engine.evaluate("x")?;
    Ok(())
}

#[test]
fn coordinator_completes_even_when_cache_cannot_retain_upstream() -> Result {
    for policy in [
        CachePolicy::Combined,
        CachePolicy::Persistent,
        CachePolicy::InMemory,
    ] {
        let store = Storage::with_adapter(Host::default(), 0)?;
        let mut catalog = tokeiflow::Catalog::with_storage(store.clone());
        catalog.set_byte_budget(0);
        let config = CoordinatorConfig::default();
        let coordinator = Coordinator::with_adapters(
            graph("one", policy, &Arc::default())?,
            catalog,
            config,
            Arc::new(tokeiflow::ThreadPoolExecutor::new(2)),
            Arc::new(tokeiflow::SystemClock::new()),
        )?;
        let snap = coordinator
            .request_async("c", ReadMode::Strict)?
            .wait_timeout(Duration::from_secs(5))?;
        assert_eq!(
            snap.value.ok_or("missing output")?.downcast_ref::<i64>(),
            Some(&12)
        );
        assert!(store.inspect().entries.is_empty());
        assert!(coordinator.verify_clean("c")?.matches);
    }
    Ok(())
}

#[derive(Debug, Default)]
struct Data {
    objects: BTreeMap<Digest, Vec<u8>>,
    index: Option<Vec<u8>>,
    fail: Option<Fault>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    DiskFull,
    BeforeCommit,
    AfterCommit,
    Sweep,
}

#[derive(Debug, Clone, Default)]
struct Host(Arc<Mutex<Data>>);

impl Host {
    fn data(&self) -> MutexGuard<'_, Data> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl StorageAdapter for Host {
    fn load_index(&self) -> io::Result<Option<Vec<u8>>> {
        Ok(self.data().index.clone())
    }

    fn commit_index(&self, bytes: &[u8]) -> io::Result<()> {
        let mut data = self.data();
        if data.fail == Some(Fault::BeforeCommit) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        data.index = Some(bytes.to_vec());
        if data.fail == Some(Fault::AfterCommit) {
            return Err(io::Error::other("lost commit acknowledgement"));
        }
        Ok(())
    }

    fn install(&self, id: Digest, bytes: &[u8]) -> io::Result<()> {
        let mut data = self.data();
        if data.fail == Some(Fault::DiskFull) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        data.objects.insert(id, bytes.to_vec());
        Ok(())
    }

    fn read_object(&self, id: Digest) -> io::Result<Vec<u8>> {
        self.data()
            .objects
            .get(&id)
            .cloned()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    fn sweep(&self, keep: &BTreeSet<Digest>) -> io::Result<()> {
        let mut data = self.data();
        if data.fail == Some(Fault::Sweep) {
            return Err(io::Error::other("interrupted cleanup"));
        }
        data.objects.retain(|id, _| keep.contains(id));
        Ok(())
    }
}

#[test]
fn adapter_faults_reopen_to_verified_hit_or_safe_miss() -> Result {
    for fault in [
        Fault::DiskFull,
        Fault::BeforeCommit,
        Fault::AfterCommit,
        Fault::Sweep,
    ] {
        let host = Host::default();
        let store = Storage::with_adapter(host.clone(), 100)?;
        let graph = graph("one", CachePolicy::Persistent, &Arc::default())?;
        let mut engine = Engine::with_storage(graph.clone(), store.clone());
        engine.evaluate("b")?;
        host.data().fail = Some(fault);
        engine.set_input("a", 5_i64)?;
        assert_eq!(engine.evaluate_as::<i64>("b")?.value, 10);
        if fault == Fault::Sweep {
            store.set_budget(0)?;
        }
        assert!(!store.inspect().issues.is_empty());
        drop(engine);
        drop(store);
        host.data().fail = None;
        let store = Storage::with_adapter(host.clone(), 100)?;
        assert_eq!(host.data().objects.len(), store.inspect().entries.len());
        let mut engine = Engine::with_storage(graph, store);
        engine.set_input("a", 5_i64)?;
        let report = engine.evaluate_as::<i64>("b")?;
        assert_eq!(report.value, 10);
        assert_eq!(
            report.explanation.executed_count,
            usize::from(fault != Fault::AfterCommit)
        );
        engine.set_input("a", 3_i64)?;
        assert_eq!(engine.evaluate_as::<i64>("b")?.value, 6);
    }
    Ok(())
}

#[test]
fn restored_lineage_is_checked_independently_of_the_index_checksum() -> Result {
    let host = Host::default();
    let graph = graph("one", CachePolicy::Persistent, &Arc::default())?;
    let mut engine = Engine::with_storage(graph.clone(), Storage::with_adapter(host.clone(), 100)?);
    let key = engine.evaluate("b")?.computation_key.ok_or("key")?;
    drop(engine);
    // Simulate a host metadata bug. A valid checksum cannot establish lineage.
    let raw = host.data().index.clone().ok_or("index")?;
    let header = b"tokeiflow-index-v1\n";
    let body = &raw[header.len() + 32..];
    for (field, replacement, expected) in [
        (
            "dependencies",
            serde_json::json!({}),
            MissReason::IncompatibleEvidence,
        ),
        (
            "computation_version",
            serde_json::json!({"major": 2, "minor": 0, "patch": 0}),
            MissReason::IncompatibleEvidence,
        ),
        (
            "equivalence_digest",
            serde_json::json!("0".repeat(64)),
            MissReason::Storage(StorageIssue::Corrupt),
        ),
        (
            "artifact_id",
            serde_json::json!("0".repeat(64)),
            MissReason::Storage(StorageIssue::Corrupt),
        ),
    ] {
        let mut index: serde_json::Value = serde_json::from_slice(body)?;
        index["entries"][key.to_hex()]["evidence"][field] = replacement;
        let changed = serde_json::to_vec(&index)?;
        host.data().index = Some(
            [
                header.as_slice(),
                blake3::hash(&changed).as_bytes(),
                &changed,
            ]
            .concat(),
        );
        let store = Storage::with_adapter(host.clone(), 100)?;
        let mut engine = Engine::with_storage(graph.clone(), store);
        let report = engine.evaluate_as::<i64>("b")?;
        assert_eq!(report.value, 6);
        assert!(
            matches!(report.explanation.nodes[&NodeId::from("b")].status,
            NodeEvaluationStatus::Executed {miss_reason, ..} if miss_reason == expected)
        );
        assert_eq!(engine.evaluate("b")?.explanation.executed_count, 0);
    }
    Ok(())
}

#[test]
fn external_dispute_invalidates_other_live_bindings() -> Result {
    let store = Storage::with_adapter(Host::default(), 100)?;
    let graph = graph("one", CachePolicy::Combined, &Arc::default())?;
    let mut reader = Engine::with_storage(graph.clone(), store.clone());
    let key = reader.evaluate("b")?.computation_key.ok_or("key")?;
    let mut writer = Engine::with_storage(graph, store.clone());
    let other = tokeiflow::ValueEnvelope::new(99_i64)?;
    assert!(matches!(
        writer.record_external_evidence("b", key, other, BTreeMap::new()),
        Err(EvalError::ConflictingEvidence { .. })
    ));
    assert!(reader.inspect_provenance("b").is_none());
    assert!(matches!(
        reader.evaluate("b"),
        Err(EvalError::Blocked { .. })
    ));
    assert_eq!(store.inspect().conflicts.len(), 1);
    Ok(())
}

#[test]
fn host_value_codec_requires_explicit_registration_on_reopen() -> Result {
    let host = Host::default();
    let mut g = GraphBuilder::new();
    g.register_computation(
        ComputationDefinition::builder::<Vec<i64>>("custom", SemanticVersion::default())
            .cache_policy(CachePolicy::Persistent)
            .build(|_| Ok(vec![1_i64, 2, 3]))?,
    );
    g.add_node(NodeBuilder::new("x", "custom"));
    let graph = g.build()?;
    let store = Storage::with_adapter(host.clone(), 100)?;
    store.register_json::<Vec<i64>>();
    Engine::with_storage(graph.clone(), store).evaluate("x")?;
    let store = Storage::with_adapter(host, 100)?;
    let mut engine = Engine::with_storage(graph, store.clone());
    let report = engine.evaluate("x")?;
    assert!(matches!(
        report.explanation.nodes[&NodeId::from("x")].status,
        NodeEvaluationStatus::Executed {
            miss_reason: MissReason::Storage(StorageIssue::UnsupportedSchema),
            ..
        }
    ));
    store.register_json::<Vec<i64>>();
    let restored = engine.evaluate_as::<Vec<i64>>("x")?;
    assert_eq!(restored.value, [1, 2, 3]);
    assert_eq!(restored.explanation.executed_count, 0);
    Ok(())
}

#[test]
fn storage_enforces_private_permissions_and_pins_operations_to_locked_fd() -> Result {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir()?;
    let base = temp.path().canonicalize()?;
    let root = base.join("workspace");
    let cache = root.join(".tokeiflow");

    // Pre-create an overly permissive reserved directory to verify tightening on open.
    fs::create_dir_all(&cache)?;
    fs::set_permissions(&cache, fs::Permissions::from_mode(0o755))?;

    let store = Storage::open(&root, 4096)?;
    assert_eq!(
        fs::symlink_metadata(&cache)?.permissions().mode() & 0o777,
        0o700
    );

    let mut engine = Engine::with_storage(
        graph("priv", CachePolicy::Persistent, &Arc::default())?,
        store.clone(),
    );
    engine.evaluate("b")?;

    let index = cache.join("index");
    assert_eq!(
        fs::symlink_metadata(&index)?.permissions().mode() & 0o777,
        0o600
    );
    let blob = cache.join(format!(
        "{}.blob",
        store.inspect().entries[0].object.to_hex()
    ));
    assert_eq!(
        fs::symlink_metadata(&blob)?.permissions().mode() & 0o777,
        0o600
    );

    // Rename the parent directory while the store is open and replace the original path
    // with a symlink to a decoy directory. Operations must remain pinned to the original fd.
    let moved = base.join("moved-workspace");
    let decoy = base.join("decoy");
    fs::create_dir_all(decoy.join(".tokeiflow"))?;
    fs::rename(&root, &moved)?;
    symlink(&decoy, &root)?;

    engine.set_input("a", 9_i64)?;
    assert_eq!(engine.evaluate_as::<i64>("b")?.value, 18);
    assert!(!decoy.join(".tokeiflow/index").exists());
    drop(engine);
    drop(store);

    // Opening through the symlinked parent must be rejected.
    assert!(Storage::open(&root, 4096).is_err());

    // The moved directory holds the committed private index and blobs.
    let reopened = Storage::open(&moved, 4096)?;
    assert_eq!(reopened.inspect().entries.len(), 2);
    Ok(())
}

#[test]
fn storage_rejects_fifo_without_blocking() -> Result {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    drop(Storage::open(&root, 1024)?);

    let fifo = root.join(".tokeiflow/index");
    let status = std::process::Command::new("mkfifo").arg(&fifo).status()?;
    assert!(status.success());

    let err = Storage::open(&root, 1024)
        .err()
        .ok_or("FIFO index must be rejected")?;
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    Ok(())
}

proptest::proptest! {
    #[test]
    fn index_reader_handles_arbitrary_checksummed_bodies(
        bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..4096)
    ) {
        let host = Host::default();
        let raw = [b"tokeiflow-index-v1\n".as_slice(), blake3::hash(&bytes).as_bytes(), &bytes].concat();
        host.data().index = Some(raw);
        if let Ok(store) = Storage::with_adapter(host, 100) {
            proptest::prop_assert_eq!(store.inspect().pressure, 0);
        }
    }
}
