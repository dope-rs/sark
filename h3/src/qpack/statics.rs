//! The fixed QPACK field index.
use sark_http::field::{
    Origin,
    metadata::{
        block::table,
        map::record::{self, Entry},
    },
};
use sark_http::literal;

/// Names and value validity are admitted once by the shared HTTP table owner.
pub(crate) const STATIC: Table<'_> = Table(DATA.0);

pub(super) fn field<F: Origin>(field: Entry<'_>) -> Option<record::Match<Index, Index>> {
    let found = match const { STATIC.0.declared::<F>() } {
        Some(found) => found?,
        None => {
            let group = group(field.name)?;
            record::Match {
                name: group.first(),
                exact: group.exact(field.value),
            }
        }
    };
    Some(record::Match {
        name: Index::from_usize(found.name),
        exact: found.exact.map(Index::from_usize),
    })
}

pub(crate) struct Table<'a>(table::Table<'a, 99, false>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Index(u64);

impl Index {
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
    pub(crate) fn resolve(&self, index: u64) -> Result<table::Entry<'_, 'a>, Error> {
        let raw = index;
        if raw > usize::MAX as u64 {
            return Err(Error::Reference { index: raw });
        }
        self.0
            .get(raw as usize)
            .ok_or(Error::Reference { index: raw })
    }
}

#[sark_gen::field_index(group)]
const GROUPS: [table::Group<'static, 2>; 52] = DATA.1;

pub(super) fn name(name: &[u8]) -> Option<Index> {
    Some(Index::from_usize(group(name)?.first()))
}

const _: () =
    assert!(core::mem::size_of::<table::Entry<'_, '_>>() <= 2 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Index>() == core::mem::size_of::<u64>());
