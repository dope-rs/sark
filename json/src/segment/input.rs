use std::{mem, num::NonZero, ops, task::Poll};

use o3::{
    alloc::{self, BoxSliceExt as _, VecExt as _},
    buffer::{resident, segments, storage},
    mem::{Rejected, raw},
};

use crate::{Error, segment::PushError};

const _: () = assert!(usize::BITS >= u32::BITS);

pub(super) struct Input<'d> {
    parts: Vec<Part<'d>>,
    extra: Vec<Row>,
    len: usize,
    admitted: bool,
}

struct Part<'d> {
    kind: Kind<'d>,
    end: usize,
}

enum Kind<'d> {
    Plain(storage::Shared<resident::State<'d>>),
    Ranges {
        owner: Option<raw::Owner<segments::ranges::raw::Header<'d>>>,
        extra: ops::Range<u32>,
        first_start: u32,
        first_live: Option<NonZero<u32>>,
        remaining: usize,
    },
}

#[derive(Clone, Copy)]
struct Row {
    physical_start: u32,
    live: Option<NonZero<u32>>,
    start: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Position {
    pub(super) group: u32,
    pub(super) row: u32,
}

impl Position {
    pub(super) const START: Self = Self { group: 0, row: 0 };

    pub(super) fn next(self, group_end: bool) -> Self {
        if group_end {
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
}

pub(super) struct Entry<'a, 'd> {
    pub(super) range: ops::Range<usize>,
    pub(super) next: Position,
    release: Release<'a, 'd>,
}

enum Release<'a, 'd> {
    Plain(&'a mut storage::Shared<resident::State<'d>>),
    Ranges {
        owner: &'a mut Option<raw::Owner<segments::ranges::raw::Header<'d>>>,
        remaining: &'a mut usize,
        live: &'a mut Option<NonZero<u32>>,
    },
}

impl Entry<'_, '_> {
    pub(super) fn len(&self) -> usize {
        match &self.release {
            Release::Plain(owner) => owner.len(),
            Release::Ranges { live, .. } => live.map_or(0, |len| len.get() as usize),
        }
    }

    pub(super) fn clear(self) {
        match self.release {
            Release::Plain(owner) => drop(mem::take(owner)),
            Release::Ranges {
                owner,
                remaining,
                live,
            } => {
                retire(owner, remaining, live);
            }
        }
    }
}

fn retire(
    owner: &mut Option<raw::Owner<segments::ranges::raw::Header<'_>>>,
    remaining: &mut usize,
    live: &mut Option<NonZero<u32>>,
) -> usize {
    let Some(len) = live.take() else { return 0 };
    let len = len.get() as usize;
    *remaining -= len;
    if *remaining == 0 {
        drop(owner.take());
    }
    len
}

impl<'d> Part<'d> {
    fn group_end(&self, row: u32) -> bool {
        match &self.kind {
            Kind::Plain(_) => true,
            Kind::Ranges { extra, .. } => row == extra.end - extra.start,
        }
    }

    fn range(&self, rows: &[Row], mut start: usize, row: u32) -> Option<ops::Range<usize>> {
        let mut end = self.end;
        if let Kind::Ranges { extra, .. } = &self.kind {
            let index = extra.start as usize + row as usize;
            if row != 0 {
                start = rows.get(index - 1)?.start;
            }
            if index < extra.end as usize {
                end = rows.get(index)?.start;
            }
        }
        Some(start..end)
    }

    fn view<'a>(
        &'a self,
        rows: &'a [Row],
        row: u32,
    ) -> Option<(&'a storage::Shared<resident::State<'d>>, ops::Range<usize>)> {
        Some(match &self.kind {
            Kind::Plain(owner) => (owner, 0..owner.len()),
            Kind::Ranges {
                owner,
                extra,
                first_start,
                first_live,
                ..
            } => {
                let (start, live) = if row == 0 {
                    (*first_start, *first_live)
                } else {
                    let row = rows.get(extra.start as usize + row as usize - 1)?;
                    (row.physical_start, row.live)
                };
                let len = live?.get() as usize;
                (
                    owner.as_ref()?.get().source(),
                    start as usize..start as usize + len,
                )
            }
        })
    }
}

/// A bounded transfer of an admitted range into its final owner table.
pub(super) struct Split<'d> {
    range: ops::Range<usize>,
    next: Position,
    end: Position,
    output: Input<'d>,
}

impl<'d> Split<'d> {
    pub(super) fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.output.release(budget).0
    }

    /// The caller retains this input unchanged until the transfer finishes.
    pub(super) fn new(source: &Input<'d>, range: ops::Range<usize>) -> crate::Result<Self> {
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
        let (next, _) = source.locate(range.start).ok_or(Error::Invalid)?;
        let (last, _) = source.locate(range.end - 1).ok_or(Error::Invalid)?;
        let end = source.following(last).ok_or(Error::Invalid)?;
        let first_extra = source.extra.partition_point(|row| row.start <= range.start);
        let last_extra = source.extra.partition_point(|row| row.start < range.end);
        Ok(Self {
            range,
            next,
            end,
            output: Input {
                parts: Vec::try_new((last.group - next.group + 1) as usize)
                    .map_err(Error::Allocation)?,
                extra: Vec::try_new(last_extra - first_extra).map_err(Error::Allocation)?,
                len: 0,
                admitted: true,
            },
        })
    }

    pub(super) fn step(
        &mut self,
        source: &Input<'d>,
        budget: &mut usize,
    ) -> crate::Result<Option<Input<'d>>> {
        while self.next != self.end && *budget != 0 {
            let part = source
                .parts
                .get(self.next.group as usize)
                .ok_or(Error::Invalid)?;
            let group_start = source
                .start(self.next.group as usize)
                .ok_or(Error::Invalid)?;
            let range = part
                .range(&source.extra, group_start, self.next.row)
                .ok_or(Error::Invalid)?;
            let start = range.start.max(self.range.start);
            let end = range.end.min(self.range.end);
            let (owner, physical) = part
                .view(&source.extra, self.next.row)
                .ok_or(Error::Invalid)?;
            let physical =
                physical.start + (start - range.start)..physical.start + (end - range.start);
            let len = end - start;
            let output_end = self.output.len + len;
            match &part.kind {
                Kind::Plain(_) => {
                    let owner = o3::buffer::View::new(owner)
                        .get(physical)
                        .ok_or(Error::Invalid)?
                        .try_retain()
                        .map_err(Error::Retain)?;
                    // SAFETY: new reserved one slot per selected physical group.
                    (unsafe { alloc::raw::Vacant::new(&mut self.output.parts) }).insert(Part {
                        kind: Kind::Plain(owner),
                        end: output_end,
                    });
                }
                Kind::Ranges { owner, .. } => {
                    let row = Row {
                        physical_start: physical.start as u32,
                        live: NonZero::new(len as u32),
                        start: self.output.len,
                    };
                    if self.next.row != 0
                        && let Some(Part {
                            kind:
                                Kind::Ranges {
                                    extra, remaining, ..
                                },
                            end,
                        }) = self.output.parts.last_mut()
                    {
                        // SAFETY: new reserved exactly the selected nonfirst spans.
                        (unsafe { alloc::raw::Vacant::new(&mut self.output.extra) }).insert(row);
                        extra.end += 1;
                        *remaining += len;
                        *end = output_end;
                    } else {
                        let owner = owner
                            .as_ref()
                            .ok_or(Error::Invalid)?
                            .try_clone()
                            .map_err(Error::Retain)?;
                        let extra = self.output.extra.len() as u32;
                        // SAFETY: new reserved one slot per selected physical group.
                        (unsafe { alloc::raw::Vacant::new(&mut self.output.parts) }).insert(Part {
                            kind: Kind::Ranges {
                                owner: Some(owner),
                                extra: extra..extra,
                                first_start: row.physical_start,
                                first_live: row.live,
                                remaining: len,
                            },
                            end: output_end,
                        });
                    }
                }
            }
            self.output.len = output_end;
            self.next = self.next.next(part.group_end(self.next.row));
            *budget -= 1;
        }
        Ok((self.next == self.end).then(|| mem::replace(&mut self.output, Input::empty())))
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

    pub(super) fn end(&self) -> Position {
        Position {
            group: self.parts.len() as u32,
            row: 0,
        }
    }

    pub(super) const fn is_admitted(&self) -> bool {
        self.admitted
    }

    /// Retires one logical span per unit; physical ownership ends at its last live span.
    pub(super) fn release(&mut self, budget: &mut usize) -> (Poll<()>, super::scanner::Released) {
        let mut released = super::scanner::Released::new();
        self.admitted = false;
        while *budget != 0 {
            let Some(part) = self.parts.last_mut() else {
                return (Poll::Ready(()), released);
            };
            match &mut part.kind {
                Kind::Ranges {
                    owner,
                    extra,
                    remaining,
                    ..
                } if extra.start != extra.end => {
                    if let Some(mut row) = self.extra.pop() {
                        released.record(retire(owner, remaining, &mut row.live));
                        extra.end -= 1;
                        part.end = row.start;
                        self.len = row.start;
                    }
                }
                kind => {
                    let bytes = match kind {
                        Kind::Plain(owner) => owner.len(),
                        Kind::Ranges { first_live, .. } => {
                            first_live.map_or(0, |len| len.get() as usize)
                        }
                    };
                    released.record(bytes);
                    drop(self.parts.pop());
                    self.len = self.parts.last().map_or(0, |part| part.end);
                }
            }
            *budget -= 1;
        }
        (
            if self.parts.is_empty() {
                Poll::Ready(())
            } else {
                Poll::Pending
            },
            released,
        )
    }

    pub(super) fn try_json(owner: storage::Shared) -> crate::Result<Self> {
        let mut input = Self::new(std::iter::once(owner))?;
        let (bytes, _) = input.bytes_at(Position::START, 0).ok_or(Error::Invalid)?;
        crate::Raw::try_new(bytes).map_err(Rejected::discard)?;
        input.admitted = true;
        Ok(input)
    }

    pub(super) fn new<I, O>(owners: I) -> crate::Result<Self>
    where
        I: IntoIterator<Item = O>,
        I::IntoIter: ExactSizeIterator,
        storage::Shared<resident::State<'d>>: From<O>,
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
            alloc::VecExt::try_vacant(&mut input.parts)
                .map_err(Error::Allocation)?
                .insert(Part {
                    kind: Kind::Plain(owner),
                    end,
                });
            input.len = end;
        }
        Ok(input)
    }

    pub(super) fn try_new<I: Copy, R: Copy>(
        source: segments::raw::Data<'d, I, R>,
    ) -> Result<Self, alloc::Error> {
        let parts = source.part_count().get() as usize;
        let extra = source.count().get() as usize - parts;
        let mut input = Self {
            parts: Vec::try_new(parts)?,
            extra: Vec::try_new(extra)?,
            ..Self::empty()
        };
        input.extend(Some(source));
        Ok(input)
    }

    pub(super) fn push<I: Copy, R: Copy>(
        &mut self,
        source: Option<segments::raw::Data<'d, I, R>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, R>>, PushError>> {
        let Some(source) = source else {
            return Ok(());
        };
        if let Err(error) = self.check_length(source.len().get()) {
            return Err(Rejected::new(Some(source), error));
        }
        let added = segments::Count::new(source.count().get());
        if let Err(error) = self.check_count(added) {
            return Err(Rejected::new(Some(source), error));
        }
        let parts = source.part_count().get() as usize;
        if let Err(error) = self.reserve(parts, added.into_raw() as usize - parts) {
            return Err(Rejected::new(Some(source), PushError::Allocation(error)));
        }
        self.extend(Some(source));
        Ok(())
    }

    pub(super) fn push_page<'a, N: o3::buffer::raw::Length>(
        &mut self,
        input: o3::buffer::raw::Input<
            (
                Option<segments::raw::Data<'d>>,
                o3::base::Either<
                    o3::buffer::storage::NonEmpty<storage::Shared<resident::State<'d>>>,
                    o3::buffer::raw::Input<
                        o3::mem::raw::Owner<segments::ranges::raw::Header<'d>>,
                        &'a [(N, N)],
                    >,
                >,
            ),
            (NonZero<usize>, NonZero<u32>, NonZero<u32>),
        >,
    ) -> Result<
        (),
        Rejected<
            o3::buffer::raw::Input<
                (
                    Option<segments::raw::Data<'d>>,
                    o3::base::Either<
                        o3::buffer::storage::NonEmpty<storage::Shared<resident::State<'d>>>,
                        o3::buffer::raw::Input<
                            o3::mem::raw::Owner<segments::ranges::raw::Header<'d>>,
                            &'a [(N, N)],
                        >,
                    >,
                ),
                (NonZero<usize>, NonZero<u32>, NonZero<u32>),
            >,
            PushError,
        >,
    > {
        let end = match self.check_length(input.as_parts().1.0.get()) {
            Ok(end) => end,
            Err(error) => return Err(Rejected::new(input, error)),
        };
        let added = segments::Count::new(input.as_parts().1.1.get());
        if let Err(error) = self.check_count(added) {
            return Err(Rejected::new(input, error));
        }
        let parts = input.as_parts().1.2.get() as usize;
        if let Err(error) = self.reserve(parts, added.into_raw() as usize - parts) {
            return Err(Rejected::new(input, PushError::Allocation(error)));
        }
        let ((source, last), _) = input.into_parts();
        self.extend(source);
        let kind = match last {
            o3::base::Either::Left(owner) => Kind::Plain(owner.into_storage()),
            o3::base::Either::Right(input) => {
                let (owner, ranges) = input.into_parts();
                // SAFETY: the same batch issuer admitted at least two unchanged ranges.
                let &(first_start, first_end) = unsafe { &*ranges.as_ptr() };
                let first_start = first_start.into_usize() as u32;
                let first_end = first_end.into_usize() as u32;
                let extra = self.extra.len() as u32;
                let mut offset = self.len + (first_end - first_start) as usize;
                for &(start, finish) in ranges.iter().skip(1) {
                    let start = start.into_usize() as u32;
                    let finish = finish.into_usize() as u32;
                    let row = Row {
                        physical_start: start,
                        live: NonZero::new(finish - start),
                        start: offset,
                    };
                    offset += (finish - start) as usize;
                    // SAFETY: one joint admission reserved every final logical row.
                    (unsafe { alloc::raw::Vacant::new(&mut self.extra) }).insert(row);
                }
                Kind::Ranges {
                    owner: Some(owner),
                    extra: extra..self.extra.len() as u32,
                    first_start,
                    first_live: NonZero::new(first_end - first_start),
                    remaining: end - self.len,
                }
            }
        };
        // SAFETY: the same joint admission reserved this final physical group.
        (unsafe { alloc::raw::Vacant::new(&mut self.parts) }).insert(Part { kind, end });
        self.len = end;
        Ok(())
    }

    fn check_length(&self, add: usize) -> Result<usize, PushError> {
        self.len
            .checked_add(add)
            .ok_or(PushError::Length { len: self.len, add })
    }

    fn check_count(&self, added: segments::Count) -> Result<(), PushError> {
        let count = (self.parts.len() + self.extra.len()) as u32;
        count
            .checked_add(added.into_raw())
            .ok_or(PushError::Segments {
                current: segments::Count::new(count),
                add: added,
            })?;
        Ok(())
    }

    fn reserve(&mut self, parts: usize, extra: usize) -> Result<(), alloc::Error> {
        let required = self.extra.len() + extra;
        let pending = if required > self.extra.capacity() {
            let capacity = alloc::raw::Layout::<Row>::reserve(self.extra.capacity(), required);
            let mut rows = Vec::try_new(capacity)?;
            rows.extend_from_slice(&self.extra);
            Some(rows)
        } else {
            None
        };
        alloc::VecExt::try_reserve(&mut self.parts, parts)?;
        if let Some(rows) = pending {
            self.extra = rows;
        }
        Ok(())
    }

    fn extend<I: Copy, R: Copy>(&mut self, mut source: Option<segments::raw::Data<'d, I, R>>) {
        while let Some(part) = segments::raw::Part::next(&mut source) {
            let kind = match part {
                segments::raw::Part::Contiguous(owner) => {
                    let owner = owner.into_storage();
                    self.len += owner.len();
                    Kind::Plain(owner)
                }
                segments::raw::Part::Ranges(owner, _) => {
                    let origin = owner.source().as_ref().as_ptr() as usize;
                    let (first, rest) = owner.split_first();
                    let first_start = (first.as_ptr() as usize - origin) as u32;
                    let first_live = NonZero::new(first.len() as u32);
                    let start = self.len;
                    self.len += first.len();
                    let extra = self.extra.len() as u32;
                    for bytes in rest {
                        let row = Row {
                            physical_start: (bytes.as_ptr() as usize - origin) as u32,
                            live: NonZero::new(bytes.len() as u32),
                            start: self.len,
                        };
                        self.len += bytes.len();
                        // SAFETY: both vectors were reserved for this complete input.
                        (unsafe { alloc::raw::Vacant::new(&mut self.extra) }).insert(row);
                    }
                    Kind::Ranges {
                        owner: Some(owner.into_owner()),
                        extra: extra..self.extra.len() as u32,
                        first_start,
                        first_live,
                        remaining: self.len - start,
                    }
                }
            };
            // SAFETY: the admitted physical count reserved one slot for each part.
            (unsafe { alloc::raw::Vacant::new(&mut self.parts) }).insert(Part {
                kind,
                end: self.len,
            });
        }
    }

    fn validate(&self, range: &ops::Range<usize>) -> crate::Result<()> {
        if range.start > range.end || range.end > self.len {
            Err(Error::Invalid)
        } else {
            Ok(())
        }
    }

    pub(super) fn locate(&self, index: usize) -> Option<(Position, usize)> {
        let group = self.parts.partition_point(|part| part.end <= index);
        let part = self.parts.get(group)?;
        let mut start = self.start(group)?;
        let row = match &part.kind {
            Kind::Plain(_) => 0,
            Kind::Ranges { extra, .. } => {
                let rows = self.extra.get(extra.start as usize..extra.end as usize)?;
                let row = rows.partition_point(|row| row.start <= index);
                if let Some(previous) = row.checked_sub(1) {
                    start = rows.get(previous)?.start;
                }
                row as u32
            }
        };
        Some((
            Position {
                group: group as u32,
                row,
            },
            index - start,
        ))
    }

    fn following(&self, position: Position) -> Option<Position> {
        Some(
            position.next(
                self.parts
                    .get(position.group as usize)?
                    .group_end(position.row),
            ),
        )
    }

    fn start(&self, group: usize) -> Option<usize> {
        if group == 0 {
            Some(0)
        } else {
            Some(self.parts.get(group - 1)?.end)
        }
    }

    fn view(&self, position: Position) -> Option<(&storage::Shared<resident::State<'d>>, ops::Range<usize>)> {
        let part = self.parts.get(position.group as usize)?;
        part.view(&self.extra, position.row)
    }

    pub(super) fn bytes_at(&self, position: Position, local: usize) -> Option<(&[u8], bool)> {
        let part = self.parts.get(position.group as usize)?;
        let (owner, range) = part.view(&self.extra, position.row)?;
        Some((
            owner.as_ref().get(range)?.get(local..)?,
            part.group_end(position.row),
        ))
    }

    pub(super) fn entry(&mut self, position: Position) -> Option<Entry<'_, 'd>> {
        let start = self.start(position.group as usize)?;
        let part = self.parts.get_mut(position.group as usize)?;
        let range = part.range(&self.extra, start, position.row)?;
        let next = position.next(part.group_end(position.row));
        let release = match &mut part.kind {
            Kind::Plain(owner) => Release::Plain(owner),
            Kind::Ranges {
                owner,
                extra,
                first_live,
                remaining,
                ..
            } => {
                let live = if position.row == 0 {
                    first_live
                } else {
                    &mut self
                        .extra
                        .get_mut(extra.start as usize + position.row as usize - 1)?
                        .live
                };
                Release::Ranges {
                    owner,
                    remaining,
                    live,
                }
            }
        };
        Some(Entry {
            range,
            next,
            release,
        })
    }

    pub(super) fn needs_copy(&self, range: &ops::Range<usize>) -> crate::Result<bool> {
        self.validate(range)?;
        if range.is_empty() {
            return Ok(false);
        }
        let (position, local) = self.locate(range.start).ok_or(Error::Invalid)?;
        let (owner, physical) = self.view(position).ok_or(Error::Invalid)?;
        Ok(range.len() > physical.len() - local || owner.scope().is_some())
    }

    pub(super) fn try_own(
        &self,
        range: ops::Range<usize>,
    ) -> crate::Result<Option<storage::Shared>> {
        self.validate(&range)?;
        if range.is_empty() {
            return Ok(Some(storage::Shared::new()));
        }
        let (position, local) = self.locate(range.start).ok_or(Error::Invalid)?;
        let (owner, physical) = self.view(position).ok_or(Error::Invalid)?;
        if range.len() > physical.len() - local {
            return Ok(None);
        }
        o3::buffer::View::new(owner)
            .get(physical.start + local..physical.start + local + range.len())
            .ok_or(Error::Invalid)?
            .try_own()
            .map_err(Error::Retain)
    }

    pub(super) fn project(&self, range: ops::Range<usize>) -> crate::Result<storage::Shared> {
        self.validate(&range)?;
        let Some(len) = NonZero::new(range.len()) else {
            return Ok(storage::Shared::new());
        };
        let (mut position, mut local) = self.locate(range.start).ok_or(Error::Invalid)?;
        let (owner, physical) = self.view(position).ok_or(Error::Invalid)?;
        if len.get() <= physical.len() - local {
            let view = o3::buffer::View::new(owner)
                .get(physical.start + local..physical.start + local + len.get())
                .ok_or(Error::Invalid)?;
            return match view.try_own().map_err(Error::Retain)? {
                Some(shared) => Ok(shared),
                None => storage::Shared::try_copy(view.as_slice()).map_err(Error::from),
            };
        }
        let mut output = Box::try_uninit(len.get()).map_err(Error::Allocation)?;
        let mut target = &mut output[..];
        while !target.is_empty() {
            let (bytes, group_end) = self.bytes_at(position, local).ok_or(Error::Invalid)?;
            let take = target.len().min(bytes.len());
            let (head, tail) = target.split_at_mut(take);
            head.write_copy_of_slice(&bytes[..take]);
            target = tail;
            position = position.next(group_end);
            local = 0;
        }
        // SAFETY: consuming every exclusive target suffix initialized the exact allocation.
        let mut output = unsafe { output.assume_init() }.into_vec();
        storage::Shared::try_from(&mut output).map_err(Error::Exhausted)
    }
}
