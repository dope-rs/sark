//! The fixed QPACK field index.
use o3::buffer::storage::inline;
use sark_core::{
    http::field::{
        self, Origin,
        date::Stamp,
        metadata::{
            block::{encode::Fixed, table},
            integer::PrefixedInt,
            map::record,
        },
    },
    http::payload::compress::dynamic::ENTRY_OVERHEAD,
    literal,
};

/// Names and value validity are admitted once by the shared HTTP table owner.
pub(crate) static TABLE: Table<'_> = Table(DATA.0);

const DATE_NAME: usize = literal!(match TABLE.0.find(record::Entry::new(b"date", b"")) {
    Some(found) => Ok(found.name),
    None => Err(()),
});
pub(crate) const DATE_PREFIX: [u8; 2] = {
    assert!(DATE_NAME < 15 && Stamp::LEN < 127);
    [0x50 | DATE_NAME as u8, Stamp::LEN as u8]
};
pub(super) const DATE: usize = DATE_PREFIX.len() + Stamp::LEN;
const MAX_LINES: usize = 2 * inline::CAPACITY - 4 - DATE;

pub(crate) struct Indexed {
    pub(crate) lines: [u8; MAX_LINES],
    pub(crate) len: usize,
    pub(crate) size: usize,
}

const fn named(index: usize, len: usize) -> usize {
    PrefixedInt::<4>::new(index as u64).encoded_len().get()
        + PrefixedInt::<7>::new(len as u64).encoded_len().get()
        + len
}

pub(crate) const fn layout<S: field::Source>() -> Option<(usize, Option<Indexed>)> {
    let Some((status, fields)) = S::RESPONSE else {
        return None;
    };
    let mut item = status.as_record();
    let mut rest = fields.entries();
    let mut lines = [0; MAX_LINES];
    let mut len = 0;
    let mut size = 0;
    let mut indexed = true;
    loop {
        if matches!(item.indexing, field::Indexing::Never) {
            return None;
        }
        let Some(found) = TABLE.0.find(item) else {
            return None;
        };
        size += ENTRY_OVERHEAD + item.name.len() + item.value.len();
        match found.exact {
            Some(index) => {
                let width = PrefixedInt::<6>::new(index as u64).encoded_len().get();
                if len + width <= MAX_LINES {
                    if width == 1 {
                        lines[len] = 0xc0 | index as u8;
                    } else {
                        lines[len] = 0xff;
                        lines[len + 1] = (index - 63) as u8;
                    }
                }
                len += width;
            }
            None => {
                indexed = false;
                len += named(found.name, item.value.len());
            }
        }
        let Some((next, tail)) = rest.split_first() else {
            break;
        };
        item = next.as_record();
        rest = tail;
    }
    let plan = if indexed
        && len <= MAX_LINES
        && let Some(section) = S::EXACT_SECTION
        && section.size() <= size + ENTRY_OVERHEAD + b"date".len() + Stamp::LEN
    {
        Some(Indexed { lines, len, size })
    } else {
        None
    };
    Some((len, plan))
}

pub(crate) struct Table<'a>(table::Table<'a, 99, false>);

impl Fixed<99, false, 2> for Table<'_> {
    const TABLE: &'static table::Table<'static, 99, false> = &TABLE.0;

    fn group(name: &[u8]) -> Option<&table::Group<'_, 2>> {
        group(name)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Index(u64);

impl Index {
    pub(super) fn find<F: Origin, const EXACT: bool>(
        name: &[u8],
        value: &[u8],
    ) -> Option<record::Match<Self, Self>> {
        let found = Table::find::<F, EXACT>(name, value)?;
        Some(record::Match {
            name: Self::from_usize(found.name),
            exact: found.exact.map(Self::from_usize),
        })
    }

    fn from_usize(index: usize) -> Self {
        Self(index as u64)
    }

    pub(crate) const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Error {
    Reference { index: u64 },
}

const DATA: (table::Table<'_, 99, false>, [table::Group<'_, 2>; 52]) =
    literal!(table::Table::try_new(&[
        (b":authority", &[b""]),
        (b":path", &[b"/"]),
        (b"age", &[b"0"]),
        (b"content-disposition", &[b""]),
        (b"content-length", &[b"0"]),
        (b"cookie", &[b""]),
        (b"date", &[b""]),
        (b"etag", &[b""]),
        (b"if-modified-since", &[b""]),
        (b"if-none-match", &[b""]),
        (b"last-modified", &[b""]),
        (b"link", &[b""]),
        (b"location", &[b""]),
        (b"referer", &[b""]),
        (b"set-cookie", &[b""]),
        (
            b":method",
            &[
                b"CONNECT", b"DELETE", b"GET", b"HEAD", b"OPTIONS", b"POST", b"PUT"
            ]
        ),
        (b":scheme", &[b"http", b"https"]),
        (b":status", &[b"103", b"200", b"304", b"404", b"503"]),
        (b"accept", &[b"*/*", b"application/dns-message"]),
        (b"accept-encoding", &[b"gzip, deflate, br"]),
        (b"accept-ranges", &[b"bytes"]),
        (
            b"access-control-allow-headers",
            &[b"cache-control", b"content-type"]
        ),
        (b"access-control-allow-origin", &[b"*"]),
        (
            b"cache-control",
            &[
                b"max-age=0",
                b"max-age=2592000",
                b"max-age=604800",
                b"no-cache",
                b"no-store",
                b"public, max-age=31536000"
            ]
        ),
        (b"content-encoding", &[b"br", b"gzip"]),
        (
            b"content-type",
            &[
                b"application/dns-message",
                b"application/javascript",
                b"application/json",
                b"application/x-www-form-urlencoded",
                b"image/gif",
                b"image/jpeg",
                b"image/png",
                b"text/css",
                b"text/html; charset=utf-8",
                b"text/plain",
                b"text/plain;charset=utf-8"
            ]
        ),
        (b"range", &[b"bytes=0-"]),
        (
            b"strict-transport-security",
            &[
                b"max-age=31536000",
                b"max-age=31536000; includesubdomains",
                b"max-age=31536000; includesubdomains; preload"
            ]
        ),
        (b"vary", &[b"accept-encoding", b"origin"]),
        (b"x-content-type-options", &[b"nosniff"]),
        (b"x-xss-protection", &[b"1; mode=block"]),
        (
            b":status",
            &[
                b"100", b"204", b"206", b"302", b"400", b"403", b"421", b"425", b"500"
            ]
        ),
        (b"accept-language", &[b""]),
        (b"access-control-allow-credentials", &[b"FALSE", b"TRUE"]),
        (b"access-control-allow-headers", &[b"*"]),
        (
            b"access-control-allow-methods",
            &[b"get", b"get, post, options", b"options"]
        ),
        (b"access-control-expose-headers", &[b"content-length"]),
        (b"access-control-request-headers", &[b"content-type"]),
        (b"access-control-request-method", &[b"get", b"post"]),
        (b"alt-svc", &[b"clear"]),
        (b"authorization", &[b""]),
        (
            b"content-security-policy",
            &[b"script-src 'none'; object-src 'none'; base-uri 'none'"]
        ),
        (b"early-data", &[b"1"]),
        (b"expect-ct", &[b""]),
        (b"forwarded", &[b""]),
        (b"if-range", &[b""]),
        (b"origin", &[b""]),
        (b"purpose", &[b"prefetch"]),
        (b"server", &[b""]),
        (b"timing-allow-origin", &[b"*"]),
        (b"upgrade-insecure-requests", &[b"1"]),
        (b"user-agent", &[b""]),
        (b"x-forwarded-for", &[b""]),
        (b"x-frame-options", &[b"deny", b"sameorigin"]),
    ]));

impl<'a> Table<'a> {
    pub(crate) const MAX_BYTES: usize = DATA.0.max_bytes();

    pub(crate) fn resolve(&self, index: u64) -> Result<table::Entry<'_, 'a>, Error> {
        let raw = usize::try_from(index).map_err(|_range| Error::Reference { index })?;
        self.0.get(raw).ok_or(Error::Reference { index })
    }
}

#[sark_gen::field_index(group)]
const GROUPS: [table::Group<'static, 2>; 52] = DATA.1;

const _: () =
    assert!(core::mem::size_of::<table::Entry<'_, '_>>() <= 2 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Index>() == core::mem::size_of::<u64>());
