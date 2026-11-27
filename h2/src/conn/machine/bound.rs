use o3::buffer::write;

use crate::conn::{event, machine::ops::state, outputs::transfer};

#[must_use = "dropping a bound write keeps the H2 egress state unchanged"]
pub(crate) struct Bound<'a, 'd, R: crate::Role, const PREFIX: usize> {
    pub(in crate::conn::machine) state: &'a mut state::State<R>,
    pub(in crate::conn::machine) write: transfer::Prepared<'a, 'd, PREFIX>,
}

impl<'a, 'd, R, const PREFIX: usize> Bound<'a, 'd, R, PREFIX>
where
    R: crate::Role,
{
    pub(crate) fn is_drained(&self) -> bool {
        self.write.is_drained()
    }

    pub(crate) fn commit<W: write::Sink, E: event::Receipt>(
        self,
        prefix: &mut W,
    ) -> Result<event::Write<'d, E>, W::Error> {
        let Self { state, write } = self;
        let (write, mut tail) = write.commit_to(prefix)?;
        let output = state.finish_write::<E>(write);
        state.flush_resets(&mut tail);
        Ok(output)
    }
}
