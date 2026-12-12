use std::ops;

use o3::{buffer::storage, mem::slice::Ext as _};

use crate::{
    Nesting,
    segment::{Atom, Cursor, Field, Projection, ValueKind, cursor::Span},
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

pub(super) struct Value {
    pub(super) stored: Stored,
    pub(super) kind: ValueKind,
}

impl Value {
    pub(super) fn original(&self) -> Option<ops::Range<usize>> {
        match &self.stored {
            Stored::Bytes(span) | Stored::Frame(span) | Stored::Segments(span) => {
                Some(span.start.absolute..span.end)
            }
            _ => None,
        }
    }
}

pub(super) enum Capture {
    Scalar(Option<usize>),
    Bytes(usize, Cursor),
    Frame(usize, Cursor),
    Segments(usize, Cursor),
}

impl Capture {
    pub(super) fn new<const ROW: bool>(
        field: Option<usize>,
        mode: Projection,
        cursor: Cursor,
        origin: &Cursor,
    ) -> Self {
        let Some(field) = field else {
            return Self::Scalar(None);
        };
        let start = || if ROW { cursor.relative(origin) } else { cursor };
        match mode {
            Projection::None | Projection::Scalar => Self::Scalar(Some(field)),
            Projection::Bytes => Self::Bytes(field, start()),
            Projection::Frame => Self::Frame(field, start()),
            Projection::Segments => Self::Segments(field, start()),
        }
    }

    pub(super) fn finish(self, end: usize, kind: ValueKind) -> Option<(usize, Value)> {
        let span = |start| Span { start, end };
        let (field, stored) = match self {
            Self::Scalar(field) => (field?, Stored::None),
            Self::Bytes(field, start) => (field, Stored::Bytes(span(start))),
            Self::Frame(field, start) => (field, Stored::Frame(span(start))),
            Self::Segments(field, start) => (field, Stored::Segments(span(start))),
        };
        Some((field, Value { stored, kind }))
    }

    fn pin(&self, end: usize) -> Pin {
        match self {
            Self::Scalar(_) => Pin::Free,
            Self::Bytes(_, start) | Self::Frame(_, start) | Self::Segments(_, start) => {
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
            | Self::Trailing => {
                chunk
                    .split_while(|byte| crate::input::is_whitespace(*byte))
                    .0
            }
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
