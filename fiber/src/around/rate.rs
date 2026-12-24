/// How often one address may ask one worker: every worker counts for itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rate {
    PerSec(u32),
    PerMin(u32),
    PerHour(u32),
}

impl Rate {
    pub(super) const fn steps(self) -> (u64, u64) {
        const SECOND: u64 = 1_000_000_000;
        let (count, span) = match self {
            Self::PerSec(count) => (count as u64, SECOND),
            Self::PerMin(count) => (count as u64, 60 * SECOND),
            Self::PerHour(count) => (count as u64, 3600 * SECOND),
        };
        assert!(
            count != 0 && count <= span,
            "a rate is one request or more, and not more than one in a nanosecond"
        );
        (span / count, span)
    }
}
