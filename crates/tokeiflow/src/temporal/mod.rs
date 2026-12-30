//! Opt-in temporal planning for a host-validated algorithm and timeline.
//!
//! The host registers a [profile](Profile) with a trusted [dependency](Dependency)
//! and indexes validated, available manifests. A [plan](Plan) separates logical
//! coverage from worker submissions. No operation here starts a worker, reads
//! media, changes the graph cache or authorizes dispatch.

mod index;
mod sampling;

pub use index::{Action, Decision, Miss, MissReason, Plan, Reuse, TemporalIndex, Worker};
pub use sampling::{Clip, MAX_SAMPLES, Sampling};

use crate::ContentDigest;

/// Invalid metadata and execution preconditions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TemporalError {
    /// Reversed bounds or zero stride.
    #[error("expected inclusive ordered bounds and a positive stride")]
    InvalidSampling,
    /// Hard allocation limit exceeded.
    #[error("too many temporal samples")]
    TooManySamples,
    /// Unverified or unrepresentable frame mapping.
    #[error("invalid clip alignment or offset")]
    InvalidClip,
    /// Missing, malformed or oversized identifier.
    #[error("invalid temporal identity")]
    InvalidIdentity,
    /// The request does not match the registered profile.
    #[error("unknown temporal profile")]
    UnknownProfile,
    /// Dependency evidence is missing or inconsistent.
    #[error("incomplete or incompatible temporal context")]
    InvalidContext,
    /// Duplicate, missing or unexpected observations.
    #[error("invalid temporal observations")]
    InvalidSamples,
    /// Replacing an existing manifest under its ID is forbidden.
    #[error("artifact already indexed")]
    DuplicateArtifact,
    /// A worker or source decision changed.
    #[error("temporal plan changed, replan before dispatch")]
    StalePlan,
    /// A blocked plan cannot produce a result.
    #[error("no compatible execution path")]
    Blocked,
}

fn validate_id(value: &str) -> Result<(), TemporalError> {
    if value.len() > 256 || value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(TemporalError::InvalidIdentity);
    }
    Ok(())
}

/// Fully resolved semantic identity. Change the version when the algorithm
/// contract changes, including the evidence needed to establish equivalence.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Profile {
    /// Positive contract version.
    pub version: u32,
    /// Immutable weights identity.
    pub model: String,
    /// Resolved input transformations and parameters.
    pub preprocessing: String,
    /// Algorithm and configuration identity.
    pub method: String,
    /// Observation payload schema and version.
    pub schema: String,
}

impl Profile {
    fn validate(&self) -> Result<(), TemporalError> {
        if self.version == 0 {
            return Err(TemporalError::InvalidIdentity);
        }
        for id in [&self.model, &self.preprocessing, &self.method, &self.schema] {
            validate_id(id)?;
        }
        Ok(())
    }
}

/// Host-declared reuse boundary. Use the default until independent trials
/// establish a narrower dependency for this specific profile.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Dependency {
    /// Only complete compatible segments.
    #[default]
    Segment,
    /// Independent absolute frames.
    Independent,
    /// Per-output ordered temporal windows.
    Window,
    /// Frames sharing an identical enclosing range and its context.
    Range,
    /// Complete segments with verified incoming state and global inputs.
    Stateful,
    /// Frames conditioned on a shared set of global inputs.
    Global,
}

/// Workspace and absolute presentation timeline. Paths and clip offsets
/// alone cannot establish equality of these inputs.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Timeline {
    /// Host isolation boundary.
    pub workspace: String,
    /// Immutable converted media identity.
    pub video: String,
    /// Verified mapping to the presentation timeline.
    pub alignment: String,
    /// Camera or transformed view.
    pub view: String,
}

/// All inputs to one ordered window. Repeated frames are significant.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Window {
    /// Absolute frames, in model input order.
    pub frames: Vec<u32>,
    /// Zero-based position of the requested output in this window.
    pub position: u32,
    /// Padding policy and applied padding.
    pub padding: String,
    /// Background identity, including how it was computed.
    pub background: String,
}

/// Evidence supplied for a request. Its variant must match the trusted dependency.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum Context {
    /// Independent observations.
    Independent,
    /// One window per required frame, in sampling order.
    Window(Vec<Window>),
    /// Exact segment with all segment-specific context.
    Segment {
        /// Background and other segment-dependent input identity.
        background: String,
    },
    /// A larger, enclosing range.
    Range {
        /// Inclusive range start.
        start: u32,
        /// Inclusive range end.
        end: u32,
        /// Identity of inputs shared over this range.
        inputs: String,
    },
    /// Segment conditioned on previous state and global inputs.
    Stateful {
        /// Incoming state identity.
        incoming: String,
        /// Global input identity.
        globals: String,
    },
    /// Observations conditioned on global inputs.
    Global {
        /// Global input identity.
        inputs: String,
    },
}

/// Absolute request used for both validated evidence and new queries.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Request {
    /// Fully resolved algorithm.
    pub profile: Profile,
    /// Source identity.
    pub timeline: Timeline,
    /// Host-verified location of the source.
    pub clip: Clip,
    /// Inclusive interval and grid.
    pub sampling: Sampling,
    /// Resolved dependency evidence.
    pub context: Context,
}

impl Request {
    fn validate(
        &self,
        profile: &Profile,
        dependency: Dependency,
    ) -> Result<Vec<u32>, TemporalError> {
        if &self.profile != profile {
            return Err(TemporalError::UnknownProfile);
        }
        let t = &self.timeline;
        for id in [&t.workspace, &t.video, &t.alignment, &t.view] {
            validate_id(id)?;
        }
        self.clip.local(self.sampling.start)?;
        let frames = self.sampling.frames()?;
        match (dependency, &self.context) {
            (Dependency::Independent, Context::Independent) => {}
            (Dependency::Segment, Context::Segment { background }) => validate_id(background)?,
            (Dependency::Stateful, Context::Stateful { incoming, globals }) => {
                validate_id(incoming)?;
                validate_id(globals)?;
            }
            (Dependency::Global, Context::Global { inputs }) => validate_id(inputs)?,
            (Dependency::Range, Context::Range { start, end, inputs })
                if *start <= self.sampling.start && *end >= self.sampling.end =>
            {
                validate_id(inputs)?;
            }
            (Dependency::Window, Context::Window(windows)) if windows.len() == frames.len() => {
                for (window, frame) in windows.iter().zip(&frames) {
                    if window.frames.len() > 256
                        || window.frames.get(window.position as usize) != Some(frame)
                    {
                        return Err(TemporalError::InvalidContext);
                    }
                    validate_id(&window.padding)?;
                    validate_id(&window.background)?;
                    for &neighbor in &window.frames {
                        self.clip.local(neighbor)?;
                    }
                }
            }
            _ => return Err(TemporalError::InvalidContext),
        }
        Ok(frames)
    }
}

/// A validated observation. Absence of a sample is represented by no manifest
/// entry for the frame, never by `Empty`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Observation {
    /// Processed successfully with no detections.
    Empty,
    /// Exact digest of the host-owned payload and schema.
    Value(ContentDigest),
}

/// One processed sample in an artifact manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Sample {
    /// Absolute frame.
    pub frame: u32,
    /// Validated outcome.
    pub observation: Observation,
}
