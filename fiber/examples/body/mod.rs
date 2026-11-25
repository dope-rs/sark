use core::fmt::NumBuffer;
use std::{collections::TryReserveError, num::ParseIntError, str::Utf8Error};

use cartel_pg::{
    api::results::{Collection, source},
    reply,
};
use sark_http::{
    field::{self, Value},
    payload::response::{Body, status::Code},
    request::Bytes,
};

use crate::{PG_CONNECTOR_ID, UserAbove, UserView};

type Pg<'d> = reply::Error<'d, PG_CONNECTOR_ID>;
pub(super) type Answer<K> = Result<Text<K, String>, Text<K, &'static [u8]>>;
pub(super) type Keyed<'d> = Result<Answer<Bytes<'d>>, Text<&'static [u8], &'static [u8]>>;
pub(super) const EMPTY: Value<&[u8]> = field::literal!(Value::try_bytes(b""));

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
) -> Result<Value<Bytes<'_>>, Text<&'static [u8], &'static [u8]>> {
    Value::new(bytes).map_err(|_| Text {
        status: Code::BAD_REQUEST,
        key: EMPTY,
        body: b"invalid PostgreSQL key\n" as &[u8],
    })
}

pub(super) fn id<'d>(bytes: &[u8]) -> Result<i64, Error<'d>> {
    std::str::from_utf8(bytes)
        .map_err(Error::Text)?
        .parse()
        .map_err(Error::Integer)
}

pub(super) enum Error<'d> {
    Text(Utf8Error),
    Integer(ParseIntError),
    Decode(cartel_pg::Error),
    Database(Pg<'d>),
    Rollback { operation: Pg<'d>, rollback: Pg<'d> },
    Reserve(TryReserveError),
}

impl<'d> From<Pg<'d>> for Error<'d> {
    fn from(error: Pg<'d>) -> Self {
        Self::Database(error)
    }
}

impl From<cartel_pg::Error> for Error<'_> {
    fn from(error: cartel_pg::Error) -> Self {
        Self::Decode(error)
    }
}

pub(super) fn one<'d>(prefix: &str, row: UserView<'_>) -> Result<String, Error<'d>> {
    let mut text = String::new();
    text.try_reserve_exact(
        prefix
            .len()
            .saturating_add(row.name.len())
            .saturating_add(23),
    )
    .map_err(Error::Reserve)?;
    text.push_str(prefix);
    line(&mut text, row);
    Ok(text)
}

pub(super) fn list<'d, B: source::Batch>(
    rows: &Collection<B, UserAbove>,
) -> Result<String, Error<'d>> {
    let mut text = String::new();
    let usage = rows.usage();
    // Each row has 18 wire bytes before its name and at most 23 text bytes around it.
    let max = usage
        .bytes()
        .get()
        .saturating_add(usage.values().get().saturating_mul(5));
    if let Err(error) = text.try_reserve_exact(max) {
        for row in rows.iter() {
            row?;
        }
        return Err(Error::Reserve(error));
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

pub(super) fn reply<K>(key: Value<K>, result: Result<String, Error<'_>>) -> Answer<K> {
    let error = match result {
        Ok(body) => {
            return Ok(Text {
                status: Code::OK,
                key,
                body,
            });
        }
        Err(error) => error,
    };
    let (status, message): (_, &'static [u8]) = match &error {
        Error::Text(error) if error.error_len().is_none() => {
            (Code::BAD_REQUEST, b"incomplete UTF-8\n")
        }
        Error::Text(_) => (Code::BAD_REQUEST, b"invalid UTF-8\n"),
        Error::Integer(error) => match error.kind() {
            std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                (Code::BAD_REQUEST, b"id exceeds bigint range\n")
            }
            _ => (Code::BAD_REQUEST, b"expected a signed integer id\n"),
        },
        Error::Database(error) => match error.as_driver() {
            Some(cartel_pg::Error::NotFound) => (Code::NOT_FOUND, b"user not found\n"),
            _ => (Code::BAD_GATEWAY, b"PostgreSQL request failed\n"),
        },
        Error::Decode(error) => match error {
            cartel_pg::Error::Protocol(cartel_pg::protocol::Reason::TextUtf8 { .. }) => {
                (Code::BAD_GATEWAY, b"invalid PostgreSQL row UTF-8\n")
            }
            _ => (Code::BAD_GATEWAY, b"invalid PostgreSQL row\n"),
        },
        Error::Rollback {
            operation,
            rollback,
        } => {
            let details = format_args!(
                "transaction: {:?}, rollback: {:?}",
                operation.kind(),
                rollback.kind()
            );
            match crate::error::write(details) {
                Ok(()) => (
                    Code::BAD_GATEWAY,
                    b"PostgreSQL operation and rollback failed\n",
                ),
                Err(_) => (
                    Code::BAD_GATEWAY,
                    b"PostgreSQL operation, rollback and diagnostic output failed\n",
                ),
            }
        }
        Error::Reserve(error) => {
            let _ = error;
            (Code::INTERNAL_SERVER_ERROR, b"cannot allocate response\n")
        }
    };
    Err(Text {
        status,
        key,
        body: message,
    })
}
