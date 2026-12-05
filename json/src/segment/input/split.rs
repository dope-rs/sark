use crate::{
    Error,
    segment::input::{Input, Position},
};
use o3::alloc::VecExt as _;
use std::{mem::replace, ops, task::Poll};

/// A bounded transfer of an admitted range into its final owner table.
pub(in crate::segment) struct Split<'d> {
    pub(in crate::segment) range: ops::Range<usize>,
    pub(in crate::segment) next: Position,
    pub(in crate::segment) end: Position,
    pub(in crate::segment) output: Input<'d>,
}

impl<'d> Split<'d> {
    pub(in crate::segment) fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.output.release(budget).0
    }

    /// The caller retains this input unchanged until the transfer finishes.
    pub(in crate::segment) fn new(
        source: &Input<'d>,
        range: ops::Range<usize>,
    ) -> crate::Result<Self> {
        source.validate(&range)?;
        if range.is_empty() {
            return Ok(Self {
                range,
                next: Position::START,
                end: Position::START,
                output: Input {
                    admitted: true,
                    ..Input::empty()
                },
            });
        }
        let (next, _) = Position::at(source, range.start).ok_or(Error::Invalid)?;
        let (last, _) = Position::at(source, range.end - 1).ok_or(Error::Invalid)?;
        let end = last.following(source).ok_or(Error::Invalid)?;
        let first = source.extra.partition_point(|row| row.start <= range.start);
        let limit = source.extra.partition_point(|row| row.start < range.end);
        Ok(Self {
            range,
            next,
            end,
            output: Input {
                parts: Vec::try_new((last.group - next.group + 1) as usize)
                    .map_err(Error::Allocation)?,
                extra: Vec::try_new(limit - first).map_err(Error::Allocation)?,
                len: 0,
                admitted: true,
            },
        })
    }

    pub(in crate::segment) fn step(
        &mut self,
        source: &Input<'d>,
        budget: &mut usize,
    ) -> crate::Result<Option<Input<'d>>> {
        use crate::segment;

        Ok(segment::raw::transfer(self, source, budget)?
            .then(|| replace(&mut self.output, Input::empty())))
    }
}
