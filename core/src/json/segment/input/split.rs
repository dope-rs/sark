use crate::json::{
    Error, Result,
    segment::{
        input::{Input, Position},
        sealed,
    },
};
use o3::alloc::Global;
use std::{mem::replace, ops, task::Poll};

/// A bounded transfer of an admitted range into its final owner table.
pub(in crate::json::segment) struct Split<'d> {
    pub(in crate::json::segment) range: ops::Range<usize>,
    pub(in crate::json::segment) next: Position,
    pub(in crate::json::segment) end: Position,
    pub(in crate::json::segment) output: Input<'d>,
}

impl<'d> Split<'d> {
    pub(in crate::json::segment) fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.output.release(budget)
    }

    /// The caller retains this input unchanged until the transfer finishes.
    pub(in crate::json::segment) fn between(
        source: &Input<'d>,
        range: ops::Range<usize>,
        next: Position,
        last: Position,
    ) -> Result<Self> {
        let part = source
            .parts
            .get(last.group as usize)
            .ok_or(Error::Invalid)?;
        let end = last.next(part.is_last(last.row));
        let rows = if next.group == last.group {
            last.row - next.row
        } else {
            let first = source
                .parts
                .get(next.group as usize)
                .ok_or(Error::Invalid)?;
            last.extra(part) - next.extra(first)
        };
        Ok(Self {
            range,
            next,
            end,
            output: Input {
                parts: Global
                    .try_vec((last.group - next.group + 1) as usize)
                    .map_err(Error::Allocation)?,
                extra: Global.try_vec(rows as usize).map_err(Error::Allocation)?,
                len: 0,
                admitted: true,
            },
        })
    }

    pub(in crate::json::segment) fn step(
        &mut self,
        source: &Input<'d>,
        budget: &mut usize,
    ) -> Result<Option<Input<'d>>> {
        Ok(sealed::transfer(self, source, budget)?
            .then(|| replace(&mut self.output, Input::empty())))
    }
}
