pub mod common;

use sark_core::{
    request::field::{self, NumberError},
    route::{self, Project, Schema, field::query::Fields as _},
};
use sark_http::{
    field::text::IntError,
    h1::{head::line, target},
    method::Known,
    request::RangeError,
    uri::path,
};
use std::num::IntErrorKind;

use common::request::{
    self, Mixed, MixedHeadersRaw, Ordered, OrderedHeadersRaw, OrderedIdentity, Query, QueryReq,
    QueryReqHeadersRaw, QueryReqIdentity,
};

fn projected(headers: QueryReqHeadersRaw, prefix: u8) {
    let head = headers.into();
    let mut body = ();
    let request =
        <QueryReq as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body).expect("query request");
    assert_eq!((request.count, request.limit, request.flag), (41, 7, true));
    assert_eq!(request.prefix, prefix);
}

#[test]
fn parses_unordered_query() {
    let input = request::UNORDERED;
    let mut headers = QueryReqHeadersRaw::default();
    <QueryReq as Schema>::Query::try_range(&mut headers, input, 2..input.len())
        .expect("valid unordered query");
    projected(headers, 17);
}

#[test]
fn mixed_default_and_error() {
    let input = b"min=x";
    let mut headers = MixedHeadersRaw::default();
    <Mixed as Schema>::Query::try_range(&mut headers, input, 0..input.len())
        .expect("custom query retains the parse error");
    let head = headers.into();
    let mut body = ();
    let request =
        <Mixed as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body).expect("mixed request");
    assert_eq!(request.count, 7);
    assert_eq!(
        request.min,
        Some(Err(NumberError::Parse(IntErrorKind::InvalidDigit)))
    );
}

#[test]
fn parses_ordered_query() {
    let input = request::ORDERED;
    let mut headers = OrderedHeadersRaw::default();

    assert_eq!(
        <Ordered as Schema>::Query::try_range(&mut headers, b"count=", 0..6),
        Err(route::Error::Query {
            field: OrderedIdentity::Query0,
            cause: field::Error::Integer {
                start: 6,
                end: 6,
                cause: IntError::Empty
            },
        }),
    );
    <Ordered as Schema>::Query::try_range(&mut headers, input, 2..input.len())
        .expect("valid ordered query");
    let head = headers.into();
    let mut body = ();
    let request =
        <Ordered as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body).expect("query request");
    assert_eq!((request.count, request.limit), (41, 7));
}

#[test]
fn matches_query_names() {
    let input = request::QUERY_PREFIX;
    let mut headers = OrderedHeadersRaw::default();

    let result = <Ordered as Schema>::Query::try_range(&mut headers, input, 0..input.len());

    assert_eq!(
        result,
        Err(route::Error::QueryExhausted {
            state: 2,
            fields: 2,
            start: 0,
            end: 9,
        })
    );
}

#[test]
fn rejects_bad_query_range() {
    let input = request::QUERY;
    let mut headers = QueryReqHeadersRaw::default();

    let result = <QueryReq as Schema>::Query::try_range(&mut headers, input, 0..input.len() + 1);

    assert_eq!(
        result,
        Err(route::Error::QueryRange(RangeError::Bounds {
            start: 0,
            end: input.len() + 1,
            capacity: input.len(),
        })),
    );
}

fn parse(input: &[u8], start: usize) -> Result<(), route::Error<QueryReqIdentity>> {
    <QueryReq as Schema>::Query::try_range(
        &mut QueryReqHeadersRaw::default(),
        input,
        start..input.len(),
    )
}

#[test]
fn integer_query_range() {
    use QueryReqIdentity::Query1;

    for (value, end, cause) in [
        (b"limit=1x2&flag=1".as_slice(), 9, IntError::InvalidByte),
        (
            b"limit=18446744073709551616x".as_slice(),
            27,
            IntError::Overflow,
        ),
    ] {
        assert_eq!(
            parse(value, 0),
            Err(route::Error::Query {
                field: Query1,
                cause: field::Error::Integer {
                    start: 6,
                    end,
                    cause
                },
            })
        );
    }
    assert!(parse(b"limit=7&&limit=invalid&flag=1", 0).is_ok());
}

fn admitted(input: &[u8]) -> line::Request<&[u8]> {
    let mut query = Query::default();
    let line = line::Request::try_route(input, Known::ALL, Some(&mut query))
        .expect("valid request line")
        .expect("complete request line");
    assert_eq!(query.calls, 1);
    assert!(query.error.is_none());
    projected(query.fields, 0);
    line
}

#[test]
fn uri_error_precedence() {
    let valid = b"GET /?count=41&limit=7&flag=1 HTTP/1.1\r\n";
    assert_eq!(admitted(valid).target(), b"/?count=41&limit=7&flag=1");

    let invalid = b"GET /?limit=1x&ignored=%G0 HTTP/1.1\r\n";
    let mut query = Query::default();
    let rejected = line::Request::try_route(invalid, Known::ALL, Some(&mut query))
        .err()
        .expect("invalid escape");
    assert!(matches!(query.error, Some(route::Error::Query { .. })));
    assert!(matches!(
        rejected,
        line::error::Request::Target(target::Error::Path(path::Error::Escape { at: 19, .. }))
    ));
}

#[test]
fn rereads_fragmented_query() {
    let get = b"GET http://example.test?count=41&limit=7&flag=1 HTTP/1.1\r\n".as_slice();
    let post = b"POST /p%2F?q=%0F&count=41&limit=7&flag=1 HTTP/1.1\r\n".as_slice();
    let cut = get.len() - b"1\r\n".len();
    for (input, cuts, path, auth) in [
        (
            get,
            cut..cut + 1,
            b"/".as_slice(),
            Some(b"example.test".as_slice()),
        ),
        (post, 0..post.len(), b"/p%2F", None),
    ] {
        for cut in cuts {
            assert!(
                matches!(
                    line::Request::try_route(
                        &input[..cut],
                        Known::ALL,
                        Some(&mut Query::default())
                    ),
                    Ok(None)
                ),
                "{cut}"
            );
        }
        let line = admitted(input);
        assert_eq!((line.path(), line.authority()), (Some(path), auth));
    }
}

#[test]
fn value_offsets() {
    for (input, base, start) in [
        (request::BAD_QUERY, 6, 20),
        (b"flag", 0, 4),
        (b"flag=", 0, 5),
        (b"flag==", 0, 5),
    ] {
        assert_eq!(
            parse(input, base),
            Err(route::Error::Query {
                field: QueryReqIdentity::Query2,
                cause: field::Error::Boolean {
                    start,
                    end: input.len()
                },
            }),
        );
    }
}
