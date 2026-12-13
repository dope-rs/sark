use core::convert::Infallible;

use crate::http::h1::{
    field::{self, syntax},
    head::{Limit, ParseError, Semantic, line, tail::Tail},
};

pub(super) trait Kind: Copy {
    type Input: Copy;
    type Start: Copy;
    type Fields: Copy + Default;

    fn start<const CLOSED: bool, E>(
        input: Self::Input,
        bytes: &[u8],
    ) -> Result<line::Progress<Self::Start>, ParseError<E>>;

    fn fields(start: &Self::Start) -> u32;

    fn observe(
        start: &Self::Start,
        fields: Self::Fields,
        field: &field::Entry<'_>,
    ) -> Result<Self::Fields, Semantic>;

    fn finish<E>(
        fields: Self::Fields,
        start: Self::Start,
        tail: Tail,
    ) -> Result<Self, ParseError<E>>;
}

/// Parsing progress without input ownership.
#[derive(Clone)]
pub(super) struct State<K: Kind> {
    phase: Phase<K>,
}

#[derive(Clone, Copy)]
enum Phase<K: Kind> {
    Start {
        kind: K::Input,
        limit: Limit,
    },
    Line {
        kind: K::Input,
        cursor: line::Cursor,
        limit: Limit,
    },
    Fields {
        cursor: field::Cursor,
        start: K::Start,
        fields: K::Fields,
        bytes: usize,
    },
    Done(K),
}

impl<K: Kind> State<K> {
    pub(super) const fn new(kind: K::Input, limit: Limit) -> Self {
        Self {
            phase: Phase::Start { kind, limit },
        }
    }

    pub(super) fn read<'owner, E>(
        &mut self,
        source: &mut &'owner [u8],
    ) -> Result<Option<field::Entry<'owner>>, ParseError<E>> {
        let owner = *source;
        loop {
            match &mut self.phase {
                Phase::Start { kind, limit } => {
                    let bounded = owner.len().min(limit.bytes());
                    let progress = K::start::<false, E>(*kind, &owner[..bounded])?;
                    match progress {
                        line::Progress::Complete(start) => {
                            self.phase = Self::fields(start, *limit).phase;
                        }
                        line::Progress::Partial(cursor) => {
                            self.phase = Phase::Line {
                                kind: *kind,
                                cursor,
                                limit: *limit,
                            };
                            if owner.len() == bounded {
                                return Ok(None);
                            }
                        }
                    }
                }
                Phase::Line {
                    kind,
                    cursor,
                    limit,
                } => {
                    let (next, end) = cursor
                        .scan(owner, limit.bytes())
                        .map_err(ParseError::Boundary)?;
                    let Some(prefix) = end else {
                        *cursor = next;
                        return Ok(None);
                    };
                    let progress = K::start::<true, E>(*kind, prefix)?;
                    let line::Progress::Complete(start) = progress else {
                        return Err(ParseError::invalid());
                    };
                    self.phase = Self::fields(start, *limit).phase;
                }
                Phase::Fields {
                    cursor,
                    start,
                    fields,
                    bytes,
                } => {
                    let bounded = &owner[..owner.len().min(*bytes)];
                    let mut unread = bounded.get(cursor.next()..).unwrap_or_default();
                    let mut next = *cursor;
                    match next.read(&mut unread).map_err(ParseError::Field)? {
                        field::Progress::Field(line) => {
                            let token = bounded
                                .get(line.start()..)
                                .ok_or(ParseError::Field(syntax::Error::Invalid))?;
                            let field = line.bind(token).map_err(ParseError::Field)?;
                            let admitted =
                                K::observe(start, *fields, &field).map_err(ParseError::Semantic)?;
                            *cursor = next;
                            *fields = admitted;
                            return Ok(Some(field));
                        }
                        field::Progress::More if owner.len() > *bytes => {
                            return Err(ParseError::too_large(owner.len(), *bytes));
                        }
                        field::Progress::More => {
                            *cursor = next;
                            return Ok(None);
                        }
                        field::Progress::End(end) => {
                            let tail =
                                Tail::new(K::fields(start), end).map_err(ParseError::Boundary)?;
                            self.phase = Phase::Done(K::finish(*fields, *start, tail)?);
                            *source = unread;
                            return Ok(None);
                        }
                    }
                }
                Phase::Done(_) => return Ok(None),
            }
        }
    }

    pub(super) fn parts(&self) -> Option<K> {
        match self.phase {
            Phase::Done(parts) => Some(parts),
            _ => None,
        }
    }

    pub(super) fn scan(&mut self, mut owner: &[u8]) -> Result<Option<K>, ParseError<Infallible>> {
        while self.read::<Infallible>(&mut owner)?.is_some() {}
        Ok(self.parts())
    }

    pub(super) fn fields(start: K::Start, limit: Limit) -> Self {
        Self {
            phase: Phase::Fields {
                cursor: field::Cursor::new(K::fields(&start), limit.fields()),
                start,
                fields: K::Fields::default(),
                bytes: limit.bytes(),
            },
        }
    }
}
