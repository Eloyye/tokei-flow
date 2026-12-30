//! A01–A05, A14. Observe coverage, selected evidence and worker submissions.
#[path = "../examples/temporal_fixture/mod.rs"]
mod fixture;

use fixture::{artifact, detect, request, samples};
use proptest::prelude::*;
use tokeiflow::temporal::{
    Action, Clip, Context, Dependency, MAX_SAMPLES, MissReason, Observation, Request, Sample,
    Sampling, TemporalError, TemporalIndex, Window, Worker,
};

type Result = std::result::Result<(), TemporalError>;

// Independent oracle scans every absolute frame, including both endpoints.
fn scan(s: Sampling) -> Vec<u32> {
    let origin = s.origin.unwrap_or(s.start);
    (s.start..=s.end)
        .filter(|&f| f == s.start || f == s.end || f % s.stride == origin % s.stride)
        .collect()
}

proptest! {
    #[test]
    fn a01_sampling_matches_scan(start in any::<u32>(), length in 0..300_u32,
            stride in prop_oneof![1..40_u32, 1..=u32::MAX], origin in proptest::option::of(any::<u32>())) {
        let s = Sampling { start, end: start.saturating_add(length), stride, origin };
        let expected = scan(s);
        prop_assert_eq!(s.count().map(|n| n as usize), Ok(expected.len()));
        prop_assert_eq!(s.frames(), Ok(expected));
    }

    #[test]
    fn a02_arbitrary_coverage_matches_clean(mask in any::<u32>(), conflicting in any::<u32>(),
            start in 0..16_u32, end in 16..32_u32, stride in 1..12_u32, origin in proptest::option::of(0..50_u32)) {
        let mut source = request(0, 31);
        source.sampling.stride = 1;
        let mut index = TemporalIndex::new(source.profile.clone(), Dependency::Independent)?;
        for (id, bits) in [(1, mask), (2, conflicting)] {
            let mut subset: Vec<_> = (0..32).filter(|i| (bits >> i) & 1 == 1).map(detect).collect();
            if id == 2 {
                for sample in &mut subset {
                    if (mask >> sample.frame) & 1 == 1 {
                        sample.observation = different(*sample).observation;
                    }
                }
            }
            if !subset.is_empty() {
                index.insert(artifact(id), source.clone(), subset)?;
            }
        }
        let mut query = request(start, end);
        query.sampling = Sampling {start, end, stride, origin};
        let required = scan(query.sampling);
        let plan = index.plan(&query, Worker::Sparse)?;
        let d = plan.decision();
        let expected: Vec<_> = required.iter().copied().filter(|f| ((mask ^ conflicting) >> f) & 1 == 1).collect();
        prop_assert_eq!(d.reused.iter().map(|h| h.sample.frame).collect::<Vec<_>>(), expected);
        prop_assert_eq!(d.reused.len() + d.missing.len(), required.len());
        prop_assert_eq!(index.assemble(&plan, Worker::Sparse, samples(&d.work))?, samples(&required));
    }
}

fn different(s: Sample) -> Sample {
    Sample {
        frame: s.frame,
        observation: if s.observation == Observation::Empty {
            detect(2).observation
        } else {
            Observation::Empty
        },
    }
}

#[test]
fn a01_boundaries_and_invalid_requests() -> Result {
    let max = u32::MAX;
    for (start, end, stride, origin) in [
        (max, max, 1, None),
        (max - 5, max, 2, Some(max)),
        (3, 5, 4, Some(0)),
        (0, 2, max, Some(1)),
        (max - 3, max, max, None),
    ] {
        let s = Sampling {
            start,
            end,
            stride,
            origin,
        };
        assert_eq!(s.frames()?, scan(s));
    }
    let mut s = Sampling {
        start: 0,
        end: max,
        stride: 1,
        origin: None,
    };
    assert_eq!(s.frames(), Err(TemporalError::TooManySamples));
    s.end = MAX_SAMPLES;
    assert_eq!(s.frames(), Err(TemporalError::TooManySamples));
    s.end -= 1;
    assert_eq!(s.frames()?.len(), MAX_SAMPLES as usize);
    s.stride = 0;
    assert_eq!(s.frames(), Err(TemporalError::InvalidSampling));
    s.stride = 1;
    s.start = max;
    assert_eq!(s.frames(), Err(TemporalError::InvalidSampling));
    let clip = Clip {
        offset: max,
        verified: true,
    };
    assert_eq!(clip.absolute(1), Err(TemporalError::InvalidClip));
    assert_eq!(clip.local(max - 1), Err(TemporalError::InvalidClip));
    assert_eq!(clip.absolute(clip.local(max)?)?, max);
    Ok(())
}

#[cfg(feature = "serde")]
#[test]
fn a02_shared_split_and_resize_fixture() -> std::result::Result<(), Box<dyn std::error::Error>> {
    #[derive(serde::Deserialize)]
    struct Fixture {
        version: u32,
        original: Request,
        prior: Vec<u32>,
        edits: Vec<Edit>,
    }
    #[derive(serde::Deserialize)]
    struct Edit {
        start: u32,
        end: u32,
        origin: Option<u32>,
        required: Vec<u32>,
        missing: Vec<u32>,
    }
    let fixture: Fixture =
        serde_json::from_str(include_str!("../../../fixtures/temporal-v1.json"))?;
    assert_eq!(fixture.version, 1);
    let mut query = fixture.original;
    assert_eq!(query.sampling.frames()?, fixture.prior);
    let mut index = TemporalIndex::new(query.profile.clone(), Dependency::Independent)?;
    index.insert(artifact(1), query.clone(), samples(&fixture.prior))?;
    for edit in fixture.edits {
        query.sampling = Sampling {
            start: edit.start,
            end: edit.end,
            stride: 4,
            origin: edit.origin,
        };
        let plan = index.plan(&query, Worker::Sparse)?;
        let d = plan.decision();
        assert_eq!(d.required, edit.required);
        assert_eq!(d.work, edit.missing);
        assert_eq!(
            index.assemble(&plan, Worker::Sparse, samples(&d.work))?,
            samples(&edit.required)
        );
    }
    Ok(())
}

#[test]
fn a02_merge_prefers_exact_then_lowest_id_and_preserves_empty() -> Result {
    let full = request(100, 120);
    let mut index = TemporalIndex::new(full.profile.clone(), Dependency::Independent)?;
    for (id, start, end) in [(3, 100, 111), (2, 112, 120), (1, 100, 112)] {
        let src = request(start, end);
        let mut values = samples(&scan(src.sampling));
        values.reverse();
        index.insert(artifact(id), src, values)?;
    }
    let plan = index.plan(&full, Worker::AssemblyOnly)?;
    let d = plan.decision();
    assert_eq!(d.action, Action::Assemble);
    assert_eq!(d.reused[0].artifact, artifact(1));
    assert_eq!(d.reused[0].sample.observation, Observation::Empty);
    assert_eq!(d.reused[3].artifact, artifact(1));
    assert_eq!(d.reused[4].artifact, artifact(2));
    assert_eq!(
        index.assemble(&plan, Worker::AssemblyOnly, vec![])?,
        samples(&scan(full.sampling))
    );
    index.insert(artifact(9), full.clone(), samples(&scan(full.sampling)))?;
    let exact = index.plan(&full, Worker::Unavailable)?;
    assert_eq!(exact.decision().action, Action::ReadExact(artifact(9)));
    assert!(
        exact
            .decision()
            .reused
            .iter()
            .all(|r| r.artifact == artifact(9))
    );
    Ok(())
}

#[test]
fn a03_worker_matrix_and_revalidation() -> Result {
    let full = request(100, 120);
    let mut index = TemporalIndex::new(full.profile.clone(), Dependency::Independent)?;
    index.insert(artifact(1), full.clone(), samples(&scan(full.sampling)))?;
    let left = request(100, 111);
    let right = request(112, 120);
    let sparse = index.plan(&left, Worker::Sparse)?;
    for (worker, first, second) in [
        (Worker::Sparse, Action::Sparse, Action::Assemble),
        (Worker::WholeWithAssembly, Action::Whole, Action::Assemble),
        (Worker::Whole, Action::Whole, Action::Whole),
        (Worker::AssemblyOnly, Action::Blocked, Action::Assemble),
        (Worker::Unavailable, Action::Blocked, Action::Blocked),
    ] {
        for (query, action) in [(&left, first), (&right, second)] {
            let plan = index.plan(query, worker)?;
            let d = plan.decision();
            let reference = index.plan(query, Worker::Sparse)?;
            assert_eq!(d.reused, reference.decision().reused);
            assert_eq!(d.missing, reference.decision().missing);
            assert_eq!(d.action, action);
            let work = match action {
                Action::Whole => scan(query.sampling),
                Action::Sparse => vec![111],
                _ => vec![],
            };
            assert_eq!(d.work, work);
            if action == Action::Blocked {
                assert_eq!(
                    index.assemble(&plan, worker, vec![]),
                    Err(TemporalError::Blocked)
                );
            } else if action == Action::Whole {
                let fresh: Vec<_> = samples(&work).into_iter().map(different).collect();
                assert_eq!(index.assemble(&plan, worker, fresh.clone())?, fresh);
            } else {
                assert_eq!(
                    index.assemble(&plan, worker, samples(&work))?,
                    samples(&scan(query.sampling))
                );
            }
        }
    }
    for bad in [vec![], vec![detect(100)], vec![detect(111), detect(111)]] {
        assert_eq!(
            index.assemble(&sparse, Worker::Sparse, bad),
            Err(TemporalError::InvalidSamples)
        );
    }
    assert_eq!(
        index.recheck(&sparse, Worker::Whole),
        Err(TemporalError::StalePlan)
    );
    assert!(index.remove(artifact(1)));
    assert!(!index.remove(artifact(1)));
    assert_eq!(
        index.recheck(&sparse, Worker::Sparse),
        Err(TemporalError::StalePlan)
    );
    Ok(())
}

#[test]
fn a04_exact_profiles_reject_partial_changed_and_disputed_segments() -> Result {
    for (dependency, context) in [
        (
            Dependency::Segment,
            Context::Segment {
                background: "bg".into(),
            },
        ),
        (
            Dependency::Stateful,
            Context::Stateful {
                incoming: "state".into(),
                globals: "globals".into(),
            },
        ),
    ] {
        let mut full = request(100, 120);
        full.context = context;
        let values = samples(&scan(full.sampling));
        let mut index = TemporalIndex::new(full.profile.clone(), dependency)?;
        assert_eq!(
            index.insert(artifact(1), full.clone(), values[..3].to_vec()),
            Err(TemporalError::InvalidSamples)
        );
        index.insert(artifact(1), full.clone(), values.clone())?;
        assert_eq!(
            index.plan(&full, Worker::Unavailable)?.decision().action,
            Action::ReadExact(artifact(1))
        );
        for (end, stride, origin) in [(112, 4, None), (120, 4, Some(0)), (120, 5, None)] {
            let mut changed = full.clone();
            changed.sampling = Sampling {
                start: 100,
                end,
                stride,
                origin,
            };
            let plan = index.plan(&changed, Worker::Sparse)?;
            assert_eq!(plan.decision().reused, []);
            assert_eq!(plan.decision().action, Action::Whole);
        }
        let mut conflict = values.clone();
        conflict[1] = different(conflict[1]);
        index.insert(artifact(2), full.clone(), conflict)?;
        let disputed = index.plan(&full, Worker::Unavailable)?;
        assert_eq!(disputed.decision().action, Action::Blocked);
        assert_eq!(disputed.decision().reused, []);
        assert_eq!(disputed.decision().missing.len(), values.len());
        assert_eq!(disputed.decision().missing[1].reason, MissReason::Conflict);
        assert_eq!(
            disputed.decision().missing[0].reason,
            MissReason::DisputedSegment
        );
    }
    Ok(())
}

#[test]
fn a05_context_and_profile_are_trusted_separately() -> Result {
    let full = request(100, 120);
    let mut index = TemporalIndex::new(full.profile.clone(), Dependency::Independent)?;
    index.insert(artifact(1), full.clone(), samples(&scan(full.sampling)))?;
    for mutate in [
        |r: &mut Request| r.profile.model.push('2'),
        |r: &mut Request| r.profile.version += 1,
        |r: &mut Request| r.profile.preprocessing.push('2'),
        |r: &mut Request| r.profile.method.push('2'),
        |r: &mut Request| r.profile.schema.push('2'),
    ] {
        let mut changed = full.clone();
        mutate(&mut changed);
        assert_eq!(
            index.plan(&changed, Worker::Sparse),
            Err(TemporalError::UnknownProfile)
        );
        assert_eq!(
            index.insert(artifact(2), changed, vec![detect(100)]),
            Err(TemporalError::UnknownProfile)
        );
    }
    for mutate in [
        |r: &mut Request| r.timeline.workspace.push('2'),
        |r: &mut Request| r.timeline.video.push('2'),
        |r: &mut Request| r.timeline.alignment.push('2'),
        |r: &mut Request| r.timeline.view.push('2'),
    ] {
        let mut changed = full.clone();
        mutate(&mut changed);
        assert_eq!(index.plan(&changed, Worker::Sparse)?.decision().reused, []);
    }
    let mut changed = full.clone();
    changed.clip.offset = 90;
    assert_eq!(
        index.plan(&changed, Worker::Unavailable)?.decision().action,
        Action::ReadExact(artifact(1))
    );
    changed.clip.verified = false;
    assert_eq!(
        index.plan(&changed, Worker::Sparse),
        Err(TemporalError::InvalidClip)
    );
    let guarded = TemporalIndex::new(full.profile.clone(), Dependency::default())?;
    assert_eq!(
        guarded.plan(&full, Worker::Sparse),
        Err(TemporalError::InvalidContext)
    );

    let range = |start, end, id: &str| Context::Range {
        start,
        end,
        inputs: id.into(),
    };
    let state = |s: &str, g: &str| Context::Stateful {
        incoming: s.into(),
        globals: g.into(),
    };
    for (dependency, before, after) in [
        (Dependency::Range, range(0, 200, "a"), range(1, 200, "a")),
        (Dependency::Range, range(0, 200, "a"), range(0, 201, "a")),
        (Dependency::Range, range(0, 200, "a"), range(0, 200, "b")),
        (Dependency::Stateful, state("x", "y"), state("z", "y")),
        (Dependency::Stateful, state("x", "y"), state("x", "z")),
        (
            Dependency::Global,
            Context::Global { inputs: "a".into() },
            Context::Global { inputs: "b".into() },
        ),
        (
            Dependency::Segment,
            Context::Segment {
                background: "a".into(),
            },
            Context::Segment {
                background: "b".into(),
            },
        ),
    ] {
        let mut query = full.clone();
        query.context = before;
        let mut index = TemporalIndex::new(query.profile.clone(), dependency)?;
        index.insert(artifact(1), query.clone(), samples(&scan(query.sampling)))?;
        query.context = after;
        let plan = index.plan(&query, Worker::Sparse)?;
        assert_eq!(plan.decision().reused, []);
        assert!(
            plan.decision()
                .missing
                .iter()
                .all(|m| m.reason == MissReason::IncompatibleContext)
        );
    }
    Ok(())
}

#[test]
fn a05_ordered_windows_are_local_to_each_output() -> Result {
    let window = |f: u32| Window {
        frames: vec![f - 1, f, f, f + 1],
        position: 1,
        padding: "repeat".into(),
        background: "bg".into(),
    };
    let mut src = request(100, 108);
    src.context = Context::Window(vec![window(100), window(104), window(108)]);
    let mut index = TemporalIndex::new(src.profile.clone(), Dependency::Window)?;
    index.insert(artifact(7), src, samples(&[100, 104, 108]))?;
    let mut query = request(104, 108);
    for mutate in [
        |w: &mut Window| w.frames.swap(0, 3),
        |w: &mut Window| w.position = 2,
        |w: &mut Window| w.padding.push('2'),
        |w: &mut Window| w.background.push('2'),
    ] {
        let mut changed = window(104);
        mutate(&mut changed);
        query.context = Context::Window(vec![changed, window(108)]);
        let plan = index.plan(&query, Worker::Sparse)?;
        assert_eq!(plan.decision().work, [104]);
        assert_eq!(plan.decision().reused[0].sample, detect(108));
    }
    query.context = Context::Window(vec![window(104)]);
    assert_eq!(
        index.plan(&query, Worker::Sparse),
        Err(TemporalError::InvalidContext)
    );
    query.context = Context::Window(vec![window(108), window(104)]);
    assert_eq!(
        index.plan(&query, Worker::Sparse),
        Err(TemporalError::InvalidContext)
    );
    Ok(())
}

#[test]
fn a05_order_independent_conflicts_override_exact_and_bad_inserts_are_atomic() -> Result {
    let full = request(100, 120);
    let mut previous = None;
    for order in [[1, 2, 3], [3, 2, 1], [2, 3, 1]] {
        let mut index = TemporalIndex::new(full.profile.clone(), Dependency::Independent)?;
        for bad in [
            vec![],
            vec![detect(100), detect(101)],
            vec![detect(100), detect(100)],
        ] {
            assert_eq!(
                index.insert(artifact(1), full.clone(), bad),
                Err(TemporalError::InvalidSamples)
            );
        }
        assert_eq!(index.plan(&full, Worker::Sparse)?.decision().reused, []);
        for id in order {
            let observations = if id == 2 {
                vec![different(detect(100))]
            } else {
                samples(&scan(full.sampling))
            };
            index.insert(artifact(id), full.clone(), observations)?;
        }
        assert_eq!(
            index.insert(artifact(1), full.clone(), vec![detect(100)]),
            Err(TemporalError::DuplicateArtifact)
        );
        let plan = index.plan(&full, Worker::Sparse)?;
        assert_eq!(plan.decision().work, [100]);
        assert_eq!(plan.decision().missing[0].reason, MissReason::Conflict);
        assert_eq!(plan.decision().action, Action::Sparse);
        if let Some(other) = previous {
            assert_eq!(plan, other);
        }
        previous = Some(plan);
    }
    Ok(())
}

#[test]
fn a14_incomplete_or_unbounded_evidence_fails_closed() -> Result {
    let mut query = request(100, 100);
    let mut invalid = query.profile.clone();
    invalid.version = 0;
    assert!(matches!(
        TemporalIndex::new(invalid, Dependency::Independent),
        Err(TemporalError::InvalidIdentity)
    ));
    let index = TemporalIndex::new(query.profile.clone(), Dependency::Range)?;
    query.context = Context::Range {
        start: 101,
        end: 200,
        inputs: "r".into(),
    };
    assert_eq!(
        index.plan(&query, Worker::Sparse),
        Err(TemporalError::InvalidContext)
    );
    let index = TemporalIndex::new(query.profile.clone(), Dependency::Window)?;
    query.context = Context::Window(vec![Window {
        frames: vec![100; 257],
        padding: "edge".into(),
        position: 0,
        background: "bg".into(),
    }]);
    assert_eq!(
        index.plan(&query, Worker::Sparse),
        Err(TemporalError::InvalidContext)
    );
    let index = TemporalIndex::new(query.profile.clone(), Dependency::Stateful)?;
    for incoming in [" ".into(), "bad\nstate".into(), "x".repeat(257)] {
        query.context = Context::Stateful {
            incoming,
            globals: "g".into(),
        };
        assert_eq!(
            index.plan(&query, Worker::Sparse),
            Err(TemporalError::InvalidIdentity)
        );
    }
    Ok(())
}
