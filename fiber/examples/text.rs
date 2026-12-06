use crate::output::Output;
use core::fmt::NumBuffer;
use std::{
    num::{IntErrorKind, ParseIntError},
    str::{self, Utf8Error},
};

use cartel_pg::{api::results::Collection, protocol::Reason, reply};
use sark_http::{
    field::{self, Value},
    payload::response::{Body, status::Code},
    request::Bytes,
};

use crate::{PG_CONNECTOR_ID, User, UserView};

type Pg<'d> = reply::Error<'d, PG_CONNECTOR_ID>;
pub(super) const EMPTY: Value<&[u8]> = field::literal!(Value::try_bytes(b""));

#[sark::response(raw)]
#[header("content-type", "text/plain; charset=utf-8")]
pub(super) struct Text<K, B: for<'a> Body<'a>> {
    status: Code,
    #[header("x-pg-key")]
    key: Value<K>,
    body: B,
}

pub(super) fn key(bytes: Bytes<'_>) -> Result<Value<Bytes<'_>>, Text<&[u8], &[u8]>> {
    match Value::new(bytes) {
        Ok(key) => Ok(key),
        Err(_) => Err(Text {
            status: Code::BAD_REQUEST,
            key: EMPTY,
            body: b"invalid PostgreSQL key\n",
        }),
    }
}

pub(super) struct Error(Code, &'static [u8]);

impl Error {
    const RESERVE: Self = Self(Code::INTERNAL_SERVER_ERROR, b"cannot allocate response\n");

    pub(super) fn rollback(op: &Pg<'_>, rollback: &Pg<'_>) -> Self {
        let details = format_args!(
            "transaction: {:?}, rollback: {:?}",
            op.kind(),
            rollback.kind()
        );
        Self(
            Code::BAD_GATEWAY,
            match Output::try_write(details) {
                Ok(()) => b"PostgreSQL operation and rollback failed\n",
                Err(_) => b"PostgreSQL operation, rollback and diagnostic output failed\n",
            },
        )
    }
}

impl From<Utf8Error> for Error {
    fn from(error: Utf8Error) -> Self {
        Self(
            Code::BAD_REQUEST,
            match error.error_len() {
                None => b"incomplete UTF-8\n",
                Some(_) => b"invalid UTF-8\n",
            },
        )
    }
}

impl From<ParseIntError> for Error {
    fn from(error: ParseIntError) -> Self {
        Self(
            Code::BAD_REQUEST,
            match error.kind() {
                IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => {
                    b"id exceeds bigint range\n"
                }
                _ => b"expected a signed integer id\n",
            },
        )
    }
}

impl From<Pg<'_>> for Error {
    fn from(error: Pg<'_>) -> Self {
        match error.as_driver() {
            Some(cartel_pg::Error::NotFound) => Self(Code::NOT_FOUND, b"user not found\n"),
            _ => Self(Code::BAD_GATEWAY, b"PostgreSQL request failed\n"),
        }
    }
}

impl From<cartel_pg::Error> for Error {
    fn from(error: cartel_pg::Error) -> Self {
        Self(
            Code::BAD_GATEWAY,
            match error {
                cartel_pg::Error::Protocol(Reason::TextUtf8 { .. }) => {
                    b"invalid PostgreSQL row UTF-8\n"
                }
                _ => b"invalid PostgreSQL row\n",
            },
        )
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
        return Err(Error::RESERVE);
    }
    text.push_str(prefix);
    line(&mut text, row);
    Ok(text)
}

pub(super) fn list(rows: &Collection<'_, '_, User>) -> Result<String, Error> {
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
        return Err(Error::RESERVE);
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
) -> Result<Text<K, String>, Text<K, &'static [u8]>> {
    match result {
        Ok(body) => Ok(Text {
            status: Code::OK,
            key,
            body,
        }),
        Err(Error(status, body)) => Err(Text { status, key, body }),
    }
}
