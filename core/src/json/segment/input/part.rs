use std::{mem::take, num::NonZero, ops};

use o3::{
    buffer::{resident, segments::ranges, storage},
    mem,
};

use crate::json::segment::input::Position;

pub(in crate::json::segment) struct Part<'d> {
    pub(in crate::json::segment) kind: Kind<'d>,
    pub(in crate::json::segment) end: usize,
}

pub(in crate::json::segment) enum Kind<'d> {
    Plain(storage::Shared<resident::State<'d>>, u32),
    Ranges(Backing<'d>, Spans),
}

pub(in crate::json::segment) struct Backing<'d> {
    pub(in crate::json::segment) owner: Option<mem::raw::Owner<ranges::Header<'d>>>,
    pub(in crate::json::segment) left: usize,
}

#[derive(Clone, Copy)]
pub(in crate::json::segment) struct Span {
    pub(in crate::json::segment) start: u32,
    pub(in crate::json::segment) live: Option<NonZero<u32>>,
}

pub(in crate::json::segment) struct Spans {
    pub(in crate::json::segment) first: Span,
    pub(in crate::json::segment) extra: ops::Range<u32>,
}

#[derive(Clone, Copy)]
pub(in crate::json::segment) struct Row {
    pub(in crate::json::segment) span: Span,
    pub(in crate::json::segment) start: usize,
}

pub(in crate::json::segment) struct Entry<'a, 'd> {
    pub(in crate::json::segment) range: ops::Range<usize>,
    pub(in crate::json::segment) next: Position,
    release: Release<'a, 'd>,
}

enum Release<'a, 'd> {
    Plain(&'a mut storage::Shared<resident::State<'d>>),
    Ranges {
        backing: &'a mut Backing<'d>,
        live: &'a mut Option<NonZero<u32>>,
    },
}

impl Entry<'_, '_> {
    pub(in crate::json::segment) fn len(&self) -> usize {
        match &self.release {
            Release::Plain(owner) => owner.len(),
            Release::Ranges { live, .. } => live.map_or(0, |len| len.get() as usize),
        }
    }

    pub(in crate::json::segment) fn clear(self) {
        match self.release {
            Release::Plain(owner) => drop(take(owner)),
            Release::Ranges { backing, live } => {
                backing.retire(live);
            }
        }
    }
}

impl Backing<'_> {
    pub(in crate::json::segment) fn retire(&mut self, live: &mut Option<NonZero<u32>>) -> usize {
        let Some(len) = live.take() else { return 0 };
        let len = len.get() as usize;
        self.left -= len;
        if self.left == 0 {
            drop(self.owner.take());
        }
        len
    }
}

impl<'d> Part<'d> {
    pub(in crate::json::segment) fn is_last(&self, row: u32) -> bool {
        match &self.kind {
            Kind::Plain(..) => true,
            Kind::Ranges(_, Spans { extra, .. }) => row == extra.end - extra.start,
        }
    }

    pub(in crate::json::segment) fn view<'a>(
        &'a self,
        rows: &'a [Row],
        row: u32,
    ) -> Option<(&'a storage::Shared<resident::State<'d>>, ops::Range<usize>)> {
        Some(match &self.kind {
            Kind::Plain(owner, _) => (owner, 0..owner.len()),
            Kind::Ranges(backing, Spans { extra, first }) => {
                let span = if row == 0 {
                    *first
                } else {
                    rows.get(extra.start as usize + row as usize - 1)?.span
                };
                let start = span.start as usize;
                (
                    backing.owner.as_ref()?.source(),
                    start..start + span.live?.get() as usize,
                )
            }
        })
    }

    pub(in crate::json::segment) fn entry<'a>(
        &'a mut self,
        rows: &'a mut [Row],
        start: usize,
        position: Position,
    ) -> Option<Entry<'a, 'd>> {
        let (range, last, release) = match &mut self.kind {
            Kind::Plain(owner, _) => (start..self.end, true, Release::Plain(owner)),
            Kind::Ranges(backing, Spans { extra, first }) => {
                let index = extra.start as usize + position.row as usize;
                let last = index == extra.end as usize;
                let end = if last {
                    self.end
                } else {
                    rows.get(index)?.start
                };
                let (start, live) = if position.row == 0 {
                    (start, &mut first.live)
                } else {
                    let row = rows.get_mut(index - 1)?;
                    (row.start, &mut row.span.live)
                };
                (start..end, last, Release::Ranges { backing, live })
            }
        };
        Some(Entry {
            range,
            next: position.next(last),
            release,
        })
    }
}
