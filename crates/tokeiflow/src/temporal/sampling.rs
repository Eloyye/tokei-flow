use super::TemporalError;

/// Hard limit on a single materialized request, including both endpoints.
pub const MAX_SAMPLES: u32 = 65_536;

/// Inclusive absolute presentation frames. A missing origin uses the segment's start.
/// A fixed origin describes a grid extending in both directions on the timeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Sampling {
    /// First required frame.
    pub start: u32,
    /// Last required frame.
    pub end: u32,
    /// Spacing of regular samples.
    pub stride: u32,
    /// Absolute grid anchor for global sampling, or `None` for relative sampling.
    pub origin: Option<u32>,
}

impl Sampling {
    // Find the first grid point strictly after start. Keeping endpoints out of
    // this progression makes singleton, aligned and unaligned tails identical.
    fn grid(self) -> Result<(u64, u32), TemporalError> {
        let start = u64::from(self.start);
        let end = u64::from(self.end);
        let stride = u64::from(self.stride);
        if stride == 0 || end < start {
            return Err(TemporalError::InvalidSampling);
        }
        let origin = u64::from(self.origin.unwrap_or(self.start));
        let first = start + 1 + (origin + stride - (start + 1) % stride) % stride;
        let interior = end.saturating_sub(first).div_ceil(stride);
        let count = 1 + interior + u64::from(start != end);
        if count > u64::from(MAX_SAMPLES) {
            return Err(TemporalError::TooManySamples);
        }
        Ok((
            first,
            u32::try_from(count).map_err(|_| TemporalError::TooManySamples)?,
        ))
    }

    /// Count and enforce the allocation limit without enumerating frames.
    pub fn count(self) -> Result<u32, TemporalError> {
        self.grid().map(|(_, count)| count)
    }

    fn positions(self) -> Result<impl ExactSizeIterator<Item = u64>, TemporalError> {
        let (first, count) = self.grid()?;
        Ok((0..count).map(move |i| {
            if i == 0 {
                u64::from(self.start)
            } else if i == count - 1 {
                u64::from(self.end)
            } else {
                first + u64::from(i - 1) * u64::from(self.stride)
            }
        }))
    }

    /// Enumerate the validated request in strictly increasing order.
    pub fn frames(self) -> Result<Vec<u32>, TemporalError> {
        let positions = self.positions()?;
        let mut frames = Vec::with_capacity(positions.len());
        for frame in positions {
            frames.push(u32::try_from(frame).map_err(|_| TemporalError::InvalidSampling)?);
        }
        Ok(frames)
    }
}

/// Host verification of the correspondence between clip-local and timeline frames.
/// The offset locates media and never substitutes for the timeline identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Clip {
    /// Absolute presentation frame at clip-local index zero.
    pub offset: u32,
    /// The adapter has verified the mapping against this source.
    pub verified: bool,
}

impl Clip {
    /// Convert a local position to an absolute frame, rejecting overflow.
    pub fn absolute(self, local: u32) -> Result<u32, TemporalError> {
        if !self.verified {
            return Err(TemporalError::InvalidClip);
        }
        self.offset
            .checked_add(local)
            .ok_or(TemporalError::InvalidClip)
    }

    /// Locate an absolute frame in the verified clip.
    pub fn local(self, absolute: u32) -> Result<u32, TemporalError> {
        if !self.verified {
            return Err(TemporalError::InvalidClip);
        }
        absolute
            .checked_sub(self.offset)
            .ok_or(TemporalError::InvalidClip)
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn temporal_count_is_bounded() {
        let sampling = Sampling {
            start: kani::any(),
            end: kani::any(),
            stride: kani::any(),
            origin: kani::any(),
        };
        if let Ok((first, count)) = sampling.grid() {
            assert!(sampling.stride > 0 && sampling.start <= sampling.end);
            assert!(first > u64::from(sampling.start));
            assert!((1..=MAX_SAMPLES).contains(&count));
            assert!((count == 1) == (sampling.start == sampling.end));
            kani::cover!(count > 2);
        }
    }

    #[kani::proof]
    #[kani::unwind(8)]
    fn temporal_iteration_terminates() {
        let start: u32 = kani::any();
        let width: u32 = kani::any();
        kani::assume(width < 6 && start <= u32::MAX - width);
        let sampling = Sampling {
            start,
            end: start + width,
            stride: 1 + (kani::any::<u32>() % 4),
            origin: kani::any(),
        };
        let mut positions = sampling.positions().unwrap();
        let count = positions.len();
        let mut previous = positions.next().unwrap();
        assert!(previous == u64::from(start));
        let mut seen = 1;
        for frame in positions {
            assert!(previous < frame && frame <= u64::from(sampling.end));
            previous = frame;
            seen += 1;
        }
        assert!(previous == u64::from(sampling.end) && seen == count);
    }
}
