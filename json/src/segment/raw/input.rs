use std::{iter, num::NonZero};

use o3::{
    alloc::{self, VecExt as _},
    buffer::{self, resident, segments, segments::ranges, storage},
    mem,
};

use crate::{
    Error,
    segment::{
        PushError,
        input::{
            Input, Split,
            part::{Backing, Kind, Part, Row, Span, Spans},
        },
    },
};

pub(super) fn reserve(
    table: &mut Input<'_>,
    bytes: NonZero<usize>,
    count: NonZero<u32>,
    parts: NonZero<u32>,
) -> Result<(), PushError> {
    let add = bytes.get();
    table.len.checked_add(add).ok_or(PushError::Length {
        len: table.len,
        add,
    })?;
    let current = (table.parts.len() + table.extra.len()) as u32;
    current
        .checked_add(count.get())
        .ok_or(PushError::Segments {
            current: segments::Count::new(current),
            add: segments::Count::new(count.get()),
        })?;
    let required = table.extra.len() + (count.get() - parts.get()) as usize;
    let pending = if required > table.extra.capacity() {
        let capacity = alloc::raw::Layout::<Row>::reserve(table.extra.capacity(), required);
        let mut rows = Vec::try_new(capacity).map_err(PushError::Allocation)?;
        rows.extend_from_slice(&table.extra);
        Some(rows)
    } else {
        None
    };
    alloc::VecExt::try_reserve(&mut table.parts, parts.get() as usize)
        .map_err(PushError::Allocation)?;
    if let Some(rows) = pending {
        table.extra = rows;
    }
    Ok(())
}

pub(super) fn extend<'d, I: Copy, R: Copy>(
    table: &mut Input<'d>,
    mut source: Option<segments::raw::Data<'d, I, R>>,
) {
    while let Some(part) = segments::raw::Part::next(&mut source) {
        match part {
            segments::raw::Part::Contiguous(owner) => plain(table, owner.into_storage()),
            segments::raw::Part::Ranges(owner, _) => {
                let origin = owner.source().as_ref().as_ptr() as usize;
                let extent = |bytes: &[u8]| {
                    (
                        (bytes.as_ptr() as usize - origin) as u32,
                        bytes.len() as u32,
                    )
                };
                let (first, rest) = owner.split_first();
                let start = table.len;
                let spans = write_spans(table, extent(first), rest.map(extent));
                group(table, owner.into_owner(), spans, start);
            }
        }
    }
}

pub(super) fn write_spans(
    table: &mut Input<'_>,
    (start, bytes): (u32, u32),
    rest: impl Iterator<Item = (u32, u32)>,
) -> Spans {
    table.len += bytes as usize;
    let extra = table.extra.len() as u32;
    for (offset, size) in rest {
        write_row(&mut table.extra, &mut table.len, offset, size);
    }
    Spans {
        first: Span {
            start,
            live: NonZero::new(bytes),
        },
        extra: extra..table.extra.len() as u32,
    }
}

fn write_row(rows: &mut Vec<Row>, end: &mut usize, offset: u32, size: u32) {
    let row = Row {
        span: Span {
            start: offset,
            live: NonZero::new(size),
        },
        start: *end,
    };
    // SAFETY: the input or split constructor admitted one extra row per nonfirst span.
    (unsafe { alloc::raw::Vacant::new(rows) }).insert(row);
    *end += size as usize;
}

pub(super) fn plain<'d>(table: &mut Input<'d>, owner: storage::Shared<resident::State<'d>>) {
    table.len += owner.len();
    part(table, Kind::Plain(owner, table.extra.len() as u32));
}

pub(super) fn group<'d>(
    table: &mut Input<'d>,
    owner: mem::raw::Owner<ranges::raw::Header<'d>>,
    spans: Spans,
    start: usize,
) {
    let backing = Backing {
        owner: Some(owner),
        left: table.len - start,
    };
    part(table, Kind::Ranges(backing, spans));
}

fn part<'d>(table: &mut Input<'d>, kind: Kind<'d>) {
    // SAFETY: every admitted source group inserts once, including a clipped split group.
    (unsafe { alloc::raw::Vacant::new(&mut table.parts) }).insert(Part {
        kind,
        end: table.len,
    });
}

pub(super) fn append<'d>(split: &mut Split<'d>, source: &Input<'d>) -> crate::Result<()> {
    let index = split.next.group as usize;
    let row = split.next.row;
    let part = source.parts.get(index).ok_or(Error::Invalid)?;
    match &part.kind {
        Kind::Plain(owner, _) => {
            let base = source.start(index).ok_or(Error::Invalid)?;
            let start = base.max(split.range.start) - base;
            let end = part.end.min(split.range.end) - base;
            let retained = buffer::View::new(owner)
                .get(start..end)
                .ok_or(Error::Invalid)?
                .try_retain()
                .map_err(Error::Retain)?;
            plain(&mut split.output, retained);
        }
        Kind::Ranges(backing, spans) => {
            let (base, span) = if row == 0 {
                (source.start(index).ok_or(Error::Invalid)?, spans.first)
            } else {
                let row = source
                    .extra
                    .get(spans.extra.start as usize + row as usize - 1)
                    .ok_or(Error::Invalid)?;
                (row.start, row.span)
            };
            let len = span.live.ok_or(Error::Invalid)?.get() as usize;
            let start = base.max(split.range.start) - base;
            let end = (base + len).min(split.range.end) - base;
            let offset = span.start + start as u32;
            let size = (end - start) as u32;
            if row != 0
                && let Some(Part {
                    kind: Kind::Ranges(backing, spans),
                    end,
                }) = split.output.parts.last_mut()
            {
                write_row(&mut split.output.extra, &mut split.output.len, offset, size);
                spans.extra.end += 1;
                backing.left += size as usize;
                *end = split.output.len;
            } else {
                let owner = backing
                    .owner
                    .as_ref()
                    .ok_or(Error::Invalid)?
                    .try_clone()
                    .map_err(Error::Retain)?;
                let begin = split.output.len;
                let spans = write_spans(&mut split.output, (offset, size), iter::empty());
                group(&mut split.output, owner, spans, begin);
            }
        }
    }
    split.next = split.next.next(part.is_last(row));
    Ok(())
}
