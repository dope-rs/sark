use std::ops;

use o3::buffer::storage;

use crate::json::{
    input::{self, Nesting},
    segment::{Atom, Cursor, Entry, Field, Projection, ValueKind, cursor::Span},
    source::string::Scan,
};

pub(super) mod name;

pub(super) enum Stored {
    None,
    Bytes(Span),
    Frame(Span),
    Segments(Span),
    Copied(storage::Shared),
    Decoded(storage::Shared),
}

pub(super) enum Capture {
    Scalar,
    Bytes(Cursor),
    Frame(Cursor),
    Segments(Cursor),
}

impl Capture {
    pub(super) fn new<const ROW: bool>(
        mode: Option<Projection>,
        byte: u8,
        cursor: Cursor,
        origin: &Cursor,
    ) -> Self {
        let start = || if ROW { cursor.relative(origin) } else { cursor };
        match mode {
            Some(Projection::Bytes) => Self::Bytes(start()),
            Some(Projection::Frame) if byte == b'"' => Self::Frame(start()),
            Some(Projection::Segments) => Self::Segments(start()),
            _ => Self::Scalar,
        }
    }

    pub(super) fn finish(self, end: usize, kind: ValueKind) -> Entry {
        let span = |start| Span { start, end };
        let stored = match self {
            Self::Scalar => Stored::None,
            Self::Bytes(start) => Stored::Bytes(span(start)),
            Self::Frame(start) => Stored::Frame(span(start)),
            Self::Segments(start) => Stored::Segments(span(start)),
        };
        Entry { stored, kind }
    }

    fn pin(&self, end: usize) -> Pin {
        match self {
            Self::Scalar => Pin::Free,
            Self::Bytes(start) | Self::Frame(start) | Self::Segments(start) => {
                Pin::Range(start.absolute..end)
            }
        }
    }
}

pub(super) enum State<'a> {
    Leading,
    NameOrEnd,
    NameStart,
    Name(name::Name<'a>),
    Colon(Option<&'a Field<'a>>),
    ValueStart(Option<&'a Field<'a>>),
    String { capture: Capture, string: Scan },
    Compound { capture: Capture, nesting: Nesting },
    Atom { capture: Capture, atom: Atom },
    Trailing,
    Done,
}

pub(super) enum Pin {
    Free,
    Range(ops::Range<usize>),
}

impl State<'_> {
    pub(super) const fn is_done(&self) -> bool {
        matches!(self, Self::Done)
    }

    /// Returns only a prefix whose grammar has been validated and whose bytes
    /// leave the current state unchanged.
    pub(super) fn skip<'a>(&mut self, chunk: &'a [u8], first: Option<&name::First>) -> &'a [u8] {
        match self {
            Self::Leading
            | Self::NameOrEnd
            | Self::NameStart
            | Self::Colon(_)
            | Self::ValueStart(_)
            | Self::Trailing => input::leading(chunk),
            Self::Name(name) => name.skip(chunk, first),
            Self::String { string, .. } => string.skip(chunk),
            Self::Compound { nesting, .. } => nesting.skip(chunk),
            Self::Atom { .. } | Self::Done => &chunk[..0],
        }
    }

    pub(super) fn pin(&self, end: usize) -> Pin {
        match self {
            Self::String { capture, .. }
            | Self::Compound { capture, .. }
            | Self::Atom { capture, .. } => capture.pin(end),
            Self::Name(_)
            | Self::Colon(_)
            | Self::ValueStart(_)
            | Self::Leading
            | Self::NameOrEnd
            | Self::NameStart
            | Self::Trailing
            | Self::Done => Pin::Free,
        }
    }
}

pub(super) fn is_overlap(left: &ops::Range<usize>, right: &ops::Range<usize>) -> bool {
    left.start < right.end && right.start < left.end
}
