use o3::buffer::write;
use sark_core::life::session;

use crate::conn::{event, machine::ops::state, outputs::transfer};

#[must_use = "dropping a bound write keeps the H2 egress state unchanged"]
pub(crate) struct Bound<'a, R: crate::Role, C: session::Storage + 'a, const PREFIX: usize> {
    pub(in crate::conn::machine) state: &'a mut state::State<R>,
    pub(in crate::conn::machine) write: transfer::Prepared<'a, C, PREFIX>,
}

impl<'a, R, C, const PREFIX: usize> Bound<'a, R, C, PREFIX>
where
    R: crate::Role,
    C: session::Storage + 'a,
{
    pub(crate) fn is_drained(&self) -> bool {
        self.write.is_drained()
    }

    pub(crate) fn commit<W: write::Sink, E: event::Receipt<C>>(
        self,
        prefix: &mut W,
    ) -> Result<event::Write<E, C>, W::Error> {
        let Self { state, write } = self;
        let (write, mut tail) = write.commit_to(prefix)?;
        let output = state.finish_write::<C, E>(write);
        state.flush_resets(&mut tail);
        Ok(output)
    }
}
