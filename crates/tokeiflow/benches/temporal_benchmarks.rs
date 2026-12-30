//! Deterministic M5 benchmark. Run the release executable under a resident
//! memory monitor separately from compilation.
#[path = "../examples/temporal_fixture/mod.rs"]
mod fixture;
use std::hint::black_box;
use std::time::{Duration, Instant};

use fixture::{artifact, request, samples};
use tokeiflow::temporal::{Dependency, Observation, Request, TemporalError, TemporalIndex, Worker};

const SEGMENTS: u32 = 300;

fn build(overlap: bool, conflict: bool) -> Result<(TemporalIndex, Vec<Request>), TemporalError> {
    let queries: Vec<_> = (0..SEGMENTS)
        .map(|i| request(i * 1440, i * 1440 + 1439))
        .collect();
    let mut index = TemporalIndex::new(queries[0].profile.clone(), Dependency::Independent)?;
    for i in 0..10_000 {
        let mut src = queries[(i % SEGMENTS) as usize].clone();
        let dispute = conflict && (SEGMENTS..2 * SEGMENTS).contains(&i);
        if i >= SEGMENTS {
            if !overlap && !dispute {
                src.timeline.video = format!("other-{i}");
            }
            src.sampling.start += (i / SEGMENTS) * 4;
            src.sampling.end = src.sampling.start + 28;
        }
        let mut values = samples(&src.sampling.frames()?);
        if dispute {
            // Frame 4 in each original has a non-empty detection.
            values[0].observation = Observation::Empty;
        }
        index.insert(artifact(i), src, values)?;
    }
    Ok((index, queries))
}

fn percentiles(mut times: Vec<Duration>) -> (Duration, Duration) {
    times.sort_unstable();
    (
        times[times.len() / 2 - 1],
        times[times.len() * 95 / 100 - 1],
    )
}

fn measure(
    label: &str,
    index: &TemporalIndex,
    queries: &[Request],
    gaps: usize,
) -> Result<(), TemporalError> {
    let mut singles = Vec::new();
    let mut sweeps = Vec::new();
    for i in 0..110 {
        let sweep = Instant::now();
        for request in queries {
            let start = Instant::now();
            let plan = black_box(index.plan(black_box(request), Worker::Sparse)?);
            let elapsed = start.elapsed();
            assert_eq!(plan.decision().missing.len(), gaps);
            if i >= 10 {
                singles.push(elapsed);
            }
        }
        if i >= 10 {
            sweeps.push(sweep.elapsed());
        }
    }
    println!(
        "{label} p50/p95 query {:?} sweep {:?}",
        percentiles(singles),
        percentiles(sweeps)
    );
    Ok(())
}

fn main() -> Result<(), TemporalError> {
    for overlap in [false, true] {
        for conflict in [false, true] {
            let start = Instant::now();
            let (index, mut queries) = build(overlap, conflict)?;
            println!(
                "overlap={overlap} conflict={conflict} init {:?}",
                start.elapsed()
            );
            if conflict {
                measure("conflict", &index, &queries, 1)?;
            } else {
                measure("hit", &index, &queries, 0)?;
                for q in &mut queries {
                    q.sampling.end -= 1;
                }
                measure("gap", &index, &queries, 1)?;
            }
        }
    }
    Ok(())
}
