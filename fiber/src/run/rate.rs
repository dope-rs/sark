use std::time;

/// How often one address may ask one worker: eight let through up to eight times that, a count for all is Redis' work.
///
/// ```
/// use sark_fiber::run;
/// use std::time;
///
/// const _: run::Rate = run::Rate::new(60, time::Duration::from_mins(1));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rate {
    count: u32,
    span: time::Duration,
}

impl Rate {
    /// So many requests in so much time; nothing, or no time for it, does not compile.
    ///
    /// ```compile_fail,E0080
    /// use sark_fiber::run;
    /// use std::time;
    ///
    /// const _: run::Rate = run::Rate::new(0, time::Duration::from_mins(1));
    /// ```
    pub const fn new(count: u32, span: time::Duration) -> Self {
        const LONG: u128 = 100 * 366 * 86_400 * 1_000_000_000;
        let nanos = span.as_nanos();
        assert!(
            count != 0 && count as u128 <= nanos,
            "a rate is one request or more, with a nanosecond or more for each"
        );
        assert!(
            nanos <= LONG,
            "a rate looks back a hundred years at the most"
        );
        Self { count, span }
    }

    pub(crate) const fn steps(self) -> (u64, u64) {
        let span = self.span.as_nanos() as u64;
        (span / self.count as u64, span)
    }
}
