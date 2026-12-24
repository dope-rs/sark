use crate::{
    head,
    pack::{self, rows},
};
use o3::data::bytes::scan;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Fact {
    pub(super) mark: u64,
    pub(super) value: u64,
}

const VALUE: u128 = scan::ALL ^ (1 | 1 << 10 | 1 << 13);
const SCHEME: u128 = scan::ALNUM | 1 << b'+' | 1 << b'-' | 1 << b'.';

impl Fact {
    const STAR: Self = Self::with(rows::Sort::Path, rows::Entry::ODD, 0);

    const fn with(sort: rows::Sort, flags: u64, value: u64) -> Self {
        Self {
            mark: sort.mark() | flags,
            value,
        }
    }

    const fn right(sort: rows::Sort) -> Self {
        Self::with(sort, 0, 0)
    }

    const fn bad(sort: rows::Sort) -> Self {
        Self::with(sort, rows::Entry::BAD, 0)
    }

    const fn verb(text: &[u8]) -> Self {
        use crate::Verb;
        let Some(verb) = Verb::parse(text) else {
            return Self::with(rows::Sort::Verb, rows::Entry::ODD | rows::Entry::ALIEN, 0);
        };
        let flags = match verb {
            Verb::Connect => rows::Entry::ODD,
            Verb::Head => rows::Entry::SILENT,
            _ => 0,
        };
        Self::with(rows::Sort::Verb, flags, verb as u64)
    }

    pub(super) const fn fixed(name: &[u8], value: &[u8]) -> Self {
        let sort = rows::Sort::new(name);
        match (sort, value) {
            (rows::Sort::Verb, _) => Self::verb(value),
            (rows::Sort::Path, [b'/', ..]) => Self::with(sort, 0, value.len() as u64),
            (rows::Sort::Length, [digit]) => Self::with(sort, 0, (*digit - b'0') as u64),
            (rows::Sort::Coding, b"gzip, deflate") => Self::with(sort, 0, head::Accept::GZIP.0),
            (rows::Sort::Coding, b"gzip, deflate, br") => Self::with(sort, 0, head::Accept::BOTH.0),
            (rows::Sort::Scheme, [_, ..]) => Self::right(sort),
            (rows::Sort::Status, _) => Self::status(value),
            (rows::Sort::Media | rows::Sort::Wants | rows::Sort::Plain, _) => Self::right(sort),
            _ => Self::bad(sort),
        }
    }

    #[inline(always)]
    pub(super) fn judge(sort: rows::Sort, value: &[u8], marks: pack::Marks) -> Self {
        match (sort, value) {
            (rows::Sort::Path, [b'/', ..]) if !marks.has_any(pack::Marks::PATH) => {
                let path = if marks.has_any(pack::Marks::QUERY) {
                    scan::Class::<{ !(1 << b'?') }, false>::cut(value).0
                } else {
                    value
                };
                Self::with(sort, 0, path.len() as u64)
            }
            (rows::Sort::Plain | rows::Sort::Media | rows::Sort::Wants, _)
                if is_trim(value) && !marks.has_any(pack::Marks::CONTROL) =>
            {
                Self::right(sort)
            }
            (rows::Sort::Peer | rows::Sort::Host, [_, ..]) if !marks.has_any(pack::Marks::HOST) => {
                Self::right(sort)
            }
            (rows::Sort::Length, _) => Self::length(value),
            _ => Self::field(sort, value, marks),
        }
    }

    #[inline(never)]
    fn field(sort: rows::Sort, value: &[u8], marks: pack::Marks) -> Self {
        use crate::head::Host;
        let is_token = || {
            use crate::head::Name;
            !value.is_empty()
                && scan::Class::<{ Name::TOKEN }, true>::cut(value)
                    .1
                    .is_empty()
        };
        let is_name = || {
            value.first().is_some_and(u8::is_ascii_alphabetic)
                && scan::Class::<SCHEME, true>::cut(value).1.is_empty()
        };
        let is_clean = || {
            is_trim(value)
                && (!marks.has_any(pack::Marks::CONTROL)
                    || scan::Class::<VALUE, false>::cut(value).1.is_empty())
        };
        match sort {
            rows::Sort::Path => Self::target(value),
            rows::Sort::Verb if is_token() => Self::verb(value),
            rows::Sort::Coding if is_clean() => {
                Self::with(sort, 0, head::Accept::ANY.with(value).0)
            }
            rows::Sort::Scheme if is_name() => Self::right(sort),
            rows::Sort::Status => Self::status(value),
            rows::Sort::Protocol if is_token() => Self::right(sort),
            rows::Sort::Peer | rows::Sort::Host if Host::parse(value).is_some() => {
                Self::right(sort)
            }
            rows::Sort::Plain | rows::Sort::Wants | rows::Sort::Media if is_clean() => {
                Self::right(sort)
            }
            rows::Sort::Expect if value.eq_ignore_ascii_case(b"100-continue") => Self::right(sort),
            rows::Sort::Te if value.eq_ignore_ascii_case(b"trailers") => Self::right(sort),
            _ => Self::bad(sort),
        }
    }

    #[inline(always)]
    fn length(value: &[u8]) -> Self {
        use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
        let sort = rows::Sort::Length;
        let length = Parsing::<u64, Signless, Liberal, Entire>::parse(value);
        length.map_or(Self::bad(sort), |length| Self::with(sort, 0, length))
    }

    const fn status(value: &[u8]) -> Self {
        let sort = rows::Sort::Status;
        match value {
            [a @ b'1'..=b'9', b @ b'0'..=b'9', c @ b'0'..=b'9'] => {
                let code = 100 * (*a - b'0') as u64 + 10 * (*b - b'0') as u64 + (*c - b'0') as u64;
                Self::with(sort, 0, code)
            }
            _ => Self::bad(sort),
        }
    }

    fn target(value: &[u8]) -> Self {
        if value == b"*" {
            return Self::STAR;
        }
        use crate::request::Target;
        let sort = rows::Sort::Path;
        match Target::parse(value) {
            Some(target) => Self::with(sort, 0, target.path.len() as u64),
            None => Self::bad(sort),
        }
    }
}

#[inline(always)]
const fn is_trim(value: &[u8]) -> bool {
    !matches!(value, [b' ' | b'\t', ..] | [.., b' ' | b'\t'])
}
