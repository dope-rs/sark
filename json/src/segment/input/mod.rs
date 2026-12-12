use std::{iter, task::Poll};

use o3::{
    alloc::{self, VecExt as _},
    buffer::{self, resident, segments, storage},
    mem::Rejected,
};

use crate::{Error, segment::scanner::Released};
use part::{Entry, Kind, Part, Row, Spans};

pub(in crate::segment) mod part;
mod split;
pub(super) use split::Split;

const _: () = assert!(usize::BITS >= u32::BITS);

pub(super) struct Input<'d> {
    pub(in crate::segment) parts: Vec<Part<'d>>,
    pub(in crate::segment) extra: Vec<Row>,
    pub(in crate::segment) len: usize,
    pub(in crate::segment) admitted: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Position {
    pub(super) group: u32,
    pub(super) row: u32,
}

impl Position {
    pub(super) const START: Self = Self { group: 0, row: 0 };

    pub(super) fn relative(self, first: Self) -> Self {
        Self {
            group: self.group - first.group,
            row: if self.group == first.group {
                self.row - first.row
            } else {
                self.row
            },
        }
    }

    pub(super) fn next(self, last: bool) -> Self {
        if last {
            Self {
                group: self.group + 1,
                row: 0,
            }
        } else {
            Self {
                group: self.group,
                row: self.row + 1,
            }
        }
    }

    pub(super) fn end(input: &Input<'_>) -> Position {
        Position {
            group: input.parts.len() as u32,
            row: 0,
        }
    }

    fn extra(self, part: &Part<'_>) -> u32 {
        let start = match &part.kind {
            Kind::Plain(_, start) => *start,
            Kind::Ranges(_, spans) => spans.extra.start,
        };
        start + self.row
    }

    pub(super) fn tail<'a, 'd>(
        self,
        input: &'a Input<'d>,
        local: usize,
    ) -> Option<(buffer::View<'a, storage::Shared<resident::State<'d>>>, bool)> {
        let part = input.parts.get(self.group as usize)?;
        let (owner, range) = part.view(&input.extra, self.row)?;
        let view = buffer::View::new(owner).get(range)?;
        Some((view.get(local..view.len())?, part.is_last(self.row)))
    }

    pub(super) fn entry<'a, 'd>(self, input: &'a mut Input<'d>) -> Option<Entry<'a, 'd>> {
        let start = input.start(self.group as usize)?;
        input
            .parts
            .get_mut(self.group as usize)?
            .entry(&mut input.extra, start, self)
    }
}

impl<'d> Input<'d> {
    pub(super) const fn empty() -> Self {
        Self {
            parts: Vec::new(),
            extra: Vec::new(),
            len: 0,
            admitted: false,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) const fn is_admitted(&self) -> bool {
        self.admitted
    }

    /// Retires one logical span per unit; physical ownership ends at its last live span.
    pub(super) fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.drain::<false>(budget, &mut Released::new())
    }

    pub(super) fn drain<const CREDIT: bool>(
        &mut self,
        budget: &mut usize,
        credit: &mut Released,
    ) -> Poll<()> {
        let mut released = Released::new();
        self.admitted = false;
        while *budget != 0 {
            let Some(part) = self.parts.last_mut() else {
                break;
            };
            match &mut part.kind {
                Kind::Ranges(backing, Spans { extra, .. }) if extra.start != extra.end => {
                    if let Some(mut row) = self.extra.pop() {
                        let bytes = backing.retire(&mut row.span.live);
                        if CREDIT {
                            released.record(bytes);
                        }
                        extra.end -= 1;
                        part.end = row.start;
                        self.len = row.start;
                    }
                }
                kind => {
                    if CREDIT {
                        released.record(match kind {
                            Kind::Plain(owner, _) => owner.len(),
                            Kind::Ranges(_, Spans { first, .. }) => {
                                first.live.map_or(0, |len| len.get() as usize)
                            }
                        });
                    }
                    drop(self.parts.pop());
                    self.len = self.parts.last().map_or(0, |part| part.end);
                }
            }
            *budget -= 1;
        }
        if CREDIT {
            credit.append(released);
        }
        if self.parts.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    pub(super) fn try_json(owner: storage::Shared) -> crate::Result<Self> {
        let mut input = Self::new(iter::once(owner))?;
        let (view, _) = Position::START.tail(&input, 0).ok_or(Error::Invalid)?;
        crate::Raw::try_new(view.as_slice()).map_err(Rejected::discard)?;
        input.admitted = true;
        Ok(input)
    }

    pub(super) fn new<I>(owners: I) -> crate::Result<Self>
    where
        I: IntoIterator<IntoIter: ExactSizeIterator>,
        storage::Shared<resident::State<'d>>: From<I::Item>,
    {
        let owners = owners.into_iter();
        let mut input = Self {
            parts: Vec::try_new(owners.len()).map_err(Error::Allocation)?,
            ..Self::empty()
        };
        for owner in owners {
            let owner = storage::Shared::<resident::State<'_>>::from(owner);
            if owner.is_empty() {
                continue;
            }
            if input.parts.len() == u32::MAX as usize {
                return Err(Error::InputSegments {
                    current: segments::Count::new(u32::MAX),
                    add: segments::Count::ONE,
                });
            }
            let add = owner.len();
            let end = input.len.checked_add(add).ok_or(Error::InputLength {
                current: input.len,
                add,
            })?;
            alloc::VecExt::try_vacant::<true>(&mut input.parts)
                .map_err(Error::Allocation)?
                .insert(Part {
                    kind: Kind::Plain(owner, 0),
                    end,
                });
            input.len = end;
        }
        Ok(input)
    }

    pub(in crate::segment) fn start(&self, group: usize) -> Option<usize> {
        if group == 0 {
            Some(0)
        } else {
            Some(self.parts.get(group - 1)?.end)
        }
    }
}
