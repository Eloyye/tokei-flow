//! Synthetic detector shared by the trial, tests and benchmark.
use tokeiflow::temporal::{
    Clip, Context, Observation, Profile, Request, Sample, Sampling, Timeline,
};
use tokeiflow::{ArtifactId, ContentDigest, Digest};

pub(crate) fn request(start: u32, end: u32) -> Request {
    Request {
        profile: Profile {
            version: 1,
            model: "synthetic-v1".into(),
            preprocessing: "rgb-v1".into(),
            method: "detect-v1".into(),
            schema: "boxes-v1".into(),
        },
        timeline: Timeline {
            workspace: "match".into(),
            video: "source-a".into(),
            alignment: "pts-v1".into(),
            view: "north".into(),
        },
        clip: Clip {
            offset: 0,
            verified: true,
        },
        sampling: Sampling {
            start,
            end,
            stride: 4,
            origin: None,
        },
        context: Context::Independent,
    }
}

pub(crate) fn artifact(n: u32) -> ArtifactId {
    let mut bytes = [0; 32];
    bytes[..4].copy_from_slice(&n.to_be_bytes());
    ArtifactId::from_digest(Digest::from_bytes(bytes))
}

pub(crate) fn detect(frame: u32) -> Sample {
    // Every pair shares an image. Keep separate presentation indices.
    let picture = frame / 2;
    let observation = if picture.is_multiple_of(5) {
        Observation::Empty
    } else {
        let payload = blake3::hash(&picture.to_be_bytes());
        Observation::Value(ContentDigest::from_digest(Digest::from_bytes(
            *payload.as_bytes(),
        )))
    };
    Sample { frame, observation }
}

pub(crate) fn samples(frames: &[u32]) -> Vec<Sample> {
    frames.iter().copied().map(detect).collect()
}
