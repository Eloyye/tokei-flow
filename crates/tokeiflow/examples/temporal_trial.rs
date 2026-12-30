//! Deterministic synthetic trial of exact caching versus sparse execution.
//! Neither branch retains edited results. Each edit starts from the same pair
//! of complete originals. No production profile is enabled by this trial.
mod temporal_fixture;

use temporal_fixture::{artifact, detect, request, samples};
use tokeiflow::temporal::{
    Action, Dependency, Observation, Sample, Sampling, TemporalError, TemporalIndex, Worker,
};

#[derive(Default, Debug)]
struct Cost {
    starts: usize,
    submitted: usize,
    batches: usize,
    input_bytes: usize,
}

impl Cost {
    fn run(&mut self, frames: &[u32]) -> Vec<Sample> {
        self.starts += usize::from(!frames.is_empty());
        self.submitted += frames.len();
        self.batches += frames.len().div_ceil(32);
        // Estimated decoded RGB input and host-to-worker transfer, at 64x64.
        self.input_bytes += frames.len() * 64 * 64 * 3;
        samples(frames)
    }
}

// Scan every frame independently of the production grid and index.
fn clean(s: Sampling) -> Vec<Sample> {
    let anchor = s.origin.unwrap_or(s.start);
    (s.start..=s.end)
        .filter(|&f| f == s.start || f == s.end || f % s.stride == anchor % s.stride)
        .map(detect)
        .collect()
}

fn classify(output: &[Sample]) -> bool {
    output
        .iter()
        .filter(|s| s.observation != Observation::Empty)
        .count()
        * 5
        >= output.len() * 4
}

fn main() -> Result<(), TemporalError> {
    let mut exact = Cost::default();
    let mut candidate = Cost::default();
    let mut eligible = 0;
    let mut edits = 0;
    let mut eligible_before = 0;
    let mut eligible_after = 0;
    for pair in 0..20 {
        let start = 2880 * pair;
        let end = start + 1439;
        let base = request(start, end);
        let original = clean(base.sampling);
        let mut index = TemporalIndex::new(base.profile.clone(), Dependency::Independent)?;
        for (id, source) in [(1, base.clone()), (2, request(end + 1, end + 1440))] {
            let prior = clean(source.sampling);
            index.insert(artifact(id), source, prior)?;
        }
        let mut global = request(start + 1, end);
        global.sampling.origin = Some(0);
        let mut other = base.clone();
        other.timeline.video = "source-b".into();
        for mut edit in [
            base.clone(),
            request(start, start + 719),
            request(start + 720, end),
            request(start + 1, end),
            global,
            request(start, end - 5),
            request(start, end + 1440),
            other,
        ] {
            edits += 1;
            edit.clip.offset = edit.sampling.start;
            let expected = clean(edit.sampling);
            let required: Vec<_> = expected.iter().map(|s| s.frame).collect();
            let hit = edit.timeline == base.timeline && edit.sampling == base.sampling;
            let baseline = if hit {
                original.clone()
            } else {
                exact.run(&required)
            };
            let plan = index.plan(&edit, Worker::Sparse)?;
            let d = plan.decision();
            assert_eq!(d.required, required);
            assert_eq!(matches!(d.action, Action::ReadExact(_)), hit);
            if !hit && !d.reused.is_empty() {
                eligible += 1;
                eligible_before += required.len();
                eligible_after += d.work.len();
            }
            index.recheck(&plan, Worker::Sparse)?;
            let fresh = candidate.run(&d.work);
            let result = index.assemble(&plan, Worker::Sparse, fresh)?;
            assert_eq!(baseline, expected);
            assert_eq!(classify(&result), classify(&expected));
            assert_eq!(result, expected);
        }
    }
    println!(
        "eligible edits {eligible}/{edits}, submitted on eligible edits {eligible_before} -> {eligible_after}"
    );
    println!("exact {exact:?}\nsparse {candidate:?}\nzero output or classification differences");
    assert!(eligible >= 100 && 5 * eligible_after <= 4 * eligible_before);
    assert!(candidate.batches <= exact.batches);
    Ok(())
}

#[test]
fn sparse_trial_matches_clean_evaluation() -> Result<(), TemporalError> {
    main()
}
