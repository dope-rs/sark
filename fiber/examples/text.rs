use core::fmt::NumBuffer;
use sark_fiber::run::Log;
use std::{
    num::{IntErrorKind, ParseIntError},
    str::{self, Utf8Error},
};

use cartel_pg::{api::results::Collection, protocol::Reason, reply};
use sark_core::{
    http::{
        field::Value,
        payload::{
            fixed,
            response::{Body, status::Code},
        },
    },
    literal,
    request::Bytes,
};

use crate::{PG_CONNECTOR_ID, User, UserView};

type Pg<'d> = reply::Error<'d, PG_CONNECTOR_ID>;
pub(super) const EMPTY: Value<&[u8]> = literal!(Value::try_bytes(b""));

#[sark::response(raw)]
#[header("content-type", "text/plain; charset=utf-8")]
pub(super) struct Text<K, B: for<'a> Body<'a>> {
    status: Code,
    #[header("x-pg-key")]
    key: Value<K>,
    body: B,
}

pub(super) fn key(
    bytes: Bytes<'_>,
) -> Result<Value<Bytes<'_>>, Text<&[u8], impl for<'a> Body<'a> + use<>>> {
    match Value::new(bytes) {
        Ok(key) => Ok(key),
        Err(_) => Err(Text {
            status: Code::BAD_REQUEST,
            key: EMPTY,
            body: fixed::Body::new(b"invalid PostgreSQL key\n"),
        }),
    }
}

pub(super) enum Error {
    Reserve,
    Rollback,
    Diagnostic,
    IncompleteUtf8,
    InvalidUtf8,
    Overflow,
    Integer,
    NotFound,
    Request,
    RowUtf8,
    Row,
}

impl Error {
    pub(super) fn rollback(op: &Pg<'_>, rollback: &Pg<'_>) -> Self {
        let details = format_args!(
            "transaction: {:?}, rollback: {:?}",
            op.kind(),
            rollback.kind()
        );
        match Log::try_write(details) {
            Ok(()) => Self::Rollback,
            Err(_) => Self::Diagnostic,
        }
    }
}

impl From<Utf8Error> for Error {
    fn from(error: Utf8Error) -> Self {
        match error.error_len() {
            None => Self::IncompleteUtf8,
            Some(_) => Self::InvalidUtf8,
        }
    }
}

impl From<ParseIntError> for Error {
    fn from(error: ParseIntError) -> Self {
        match error.kind() {
            IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => Self::Overflow,
            _ => Self::Integer,
        }
    }
}

impl From<Pg<'_>> for Error {
    fn from(error: Pg<'_>) -> Self {
        match error.as_driver() {
            Some(cartel_pg::Error::NotFound) => Self::NotFound,
            _ => Self::Request,
        }
    }
}

impl From<cartel_pg::Error> for Error {
    fn from(error: cartel_pg::Error) -> Self {
        match error {
            cartel_pg::Error::Protocol(Reason::TextUtf8 { .. }) => Self::RowUtf8,
            _ => Self::Row,
        }
    }
}

pub(super) fn id(bytes: &[u8]) -> Result<i64, Error> {
    Ok(str::from_utf8(bytes)?.parse()?)
}

pub(super) fn one(prefix: &str, row: UserView<'_>) -> Result<String, Error> {
    let mut text = String::new();
    let bytes = prefix
        .len()
        .saturating_add(row.name.len())
        .saturating_add(23);
    if text.try_reserve_exact(bytes).is_err() {
        return Err(Error::Reserve);
    }
    text.push_str(prefix);
    line(&mut text, row);
    Ok(text)
}

pub(super) fn list(rows: &Collection<'_, '_, User, PG_CONNECTOR_ID>) -> Result<String, Error> {
    let mut text = String::new();
    let usage = rows.usage();
    let max = usage
        .bytes()
        .get()
        .saturating_add(usage.values().saturating_mul(5));
    if text.try_reserve_exact(max).is_err() {
        for row in rows.iter() {
            row?;
        }
        return Err(Error::Reserve);
    }
    for row in rows.iter() {
        line(&mut text, row?);
    }
    Ok(text)
}

fn line(text: &mut String, row: UserView<'_>) {
    text.extend([
        row.id.format_into(&mut NumBuffer::new()),
        ": ",
        row.name,
        "\n",
    ]);
}

pub(super) fn reply<K>(
    key: Value<K>,
    result: Result<String, Error>,
) -> Result<Text<K, String>, Text<K, impl for<'a> Body<'a>>> {
    match result {
        Ok(body) => Ok(Text {
            status: Code::OK,
            key,
            body,
        }),
        Err(error) => {
            let (status, bytes): (_, &[u8]) = match error {
                Error::Reserve => (Code::INTERNAL_SERVER_ERROR, b"cannot allocate response\n"),
                Error::Rollback => (
                    Code::BAD_GATEWAY,
                    b"PostgreSQL operation and rollback failed\n",
                ),
                Error::Diagnostic => (
                    Code::BAD_GATEWAY,
                    b"PostgreSQL operation, rollback and diagnostic output failed\n",
                ),
                Error::IncompleteUtf8 => (Code::BAD_REQUEST, b"incomplete UTF-8\n"),
                Error::InvalidUtf8 => (Code::BAD_REQUEST, b"invalid UTF-8\n"),
                Error::Overflow => (Code::BAD_REQUEST, b"id exceeds bigint range\n"),
                Error::Integer => (Code::BAD_REQUEST, b"expected a signed integer id\n"),
                Error::NotFound => (Code::NOT_FOUND, b"user not found\n"),
                Error::Request => (Code::BAD_GATEWAY, b"PostgreSQL request failed\n"),
                Error::RowUtf8 => (Code::BAD_GATEWAY, b"invalid PostgreSQL row UTF-8\n"),
                Error::Row => (Code::BAD_GATEWAY, b"invalid PostgreSQL row\n"),
            };
            Err(Text {
                status,
                key,
                body: fixed::Body::new(bytes),
            })
        }
    }
}
