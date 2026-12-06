use crate::{
    block::Initial,
    conn::machine::{ops::Shutdown, streams::Egress},
    frame::numbers,
};
use sark_core::manifold::schedule;

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Drain {
    Complete,
    Pending,
}

impl Drain {
    /// Stops new streams while admitted owners retire.
    pub fn begin<R: Initial>(out: Egress<'_, '_, R>, activity: schedule::Quiescence) -> Self {
        out.conn
            .shutdown(numbers::ErrorCode::NoError, Shutdown::Drain);
        Self::finish(out, activity)
    }

    pub fn finish<R: Initial>(out: Egress<'_, '_, R>, activity: schedule::Quiescence) -> Self {
        match activity {
            schedule::Quiescence::Quiet => out.conn.state.lifecycle.finish_drain(),
            schedule::Quiescence::Busy => Self::Pending,
        }
    }
}
