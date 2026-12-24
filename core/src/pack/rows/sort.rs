use crate::{
    head,
    pack::{self, rows},
};
use o3::data::bytes::scan;

/// what a row is, by its name
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Sort {
    Verb,
    Scheme,
    Peer,
    Path,
    Protocol,
    Host,
    Length,
    Media,
    /// of an answer, no request may have it
    Status,
    Coding,
    Expect,
    Wants,
    Te,
    Plain,
    Bad,
}

/// what a row of each kind says for its kind alone
static MARKS: [u64; Sort::ALL.len()] = {
    let mut marks = [0; Sort::ALL.len()];
    let mut at = 0;
    while at < marks.len() {
        let sort = Sort::ALL[at];
        marks[at] = rows::Entry::mark(sort, sort.flags());
        at += 1;
    }
    marks
};

impl Sort {
    /// four bits name each of them
    pub(super) const ALL: [Self; 16] = [
        Self::Verb,
        Self::Scheme,
        Self::Peer,
        Self::Path,
        Self::Protocol,
        Self::Host,
        Self::Length,
        Self::Media,
        Self::Status,
        Self::Coding,
        Self::Expect,
        Self::Wants,
        Self::Te,
        Self::Plain,
        Self::Bad,
        Self::Bad,
    ];
    pub(crate) const NAME: u128 = head::Name::TOKEN & !scan::UPPER;

    pub(super) const fn mark(self) -> u64 {
        MARKS[self as usize]
    }

    const fn flags(self) -> u64 {
        match self {
            Self::Verb | Self::Scheme | Self::Peer | Self::Path | Self::Protocol => {
                rows::Entry::FRONT
            }
            Self::Status => rows::Entry::FRONT | rows::Entry::ODD,
            Self::Host | Self::Length | Self::Media | Self::Te | Self::Plain => rows::Entry::LINE,
            Self::Coding => rows::Entry::LINE | rows::Entry::CODING | rows::Entry::AGAIN,
            Self::Expect => rows::Entry::LINE | rows::Entry::EXPECT,
            Self::Wants => rows::Entry::LINE | rows::Entry::WANTS,
            Self::Bad => rows::Entry::BAD,
        }
    }

    pub(super) const fn new(name: &[u8]) -> Self {
        use crate::head::Known;
        match name {
            b":method" => Self::Verb,
            b":scheme" => Self::Scheme,
            b":authority" => Self::Peer,
            b":path" => Self::Path,
            b":protocol" => Self::Protocol,
            b":status" => Self::Status,
            [] | [b':', ..] => Self::Bad,
            _ => match Known::find(name) {
                Some(Known::Host) => Self::Host,
                Some(Known::Length) => Self::Length,
                Some(Known::Media) => Self::Media,
                Some(Known::Coding) => Self::Coding,
                Some(Known::Expect) => Self::Expect,
                Some(Known::Te) => Self::Te,
                Some(known) if known.is_in(Known::WANTS) => Self::Wants,
                Some(known) if known.is_in(Known::LINK) => Self::Bad,
                Some(_) | None => Self::Plain,
            },
        }
    }

    pub(super) fn of(name: &[u8], marks: pack::Marks) -> Self {
        use o3::data::bytes::scan::Class;
        let text = name.strip_prefix(b":").unwrap_or(name);
        if !marks.has_any(pack::Marks::NAME)
            || Class::<{ Self::NAME }, true>::cut(text).1.is_empty()
        {
            Self::new(name)
        } else {
            Self::Bad
        }
    }
}
