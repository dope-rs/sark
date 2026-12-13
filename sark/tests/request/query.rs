use sark_core::{
    http::{
        field::text::IntError,
        h1::{head::line, target},
        method::Known,
        uri::path,
    },
    request::RangeError,
};
use sark_core::{
    request::field::{self, NumberError},
    route::{self, Project, Schema, field::query::Fields as _},
};
use std::num::IntErrorKind;

use crate::common::request::{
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
fn ordered() {
    let parse = <Ordered as Schema>::Query::try_range;
    let mut headers = OrderedHeadersRaw::default();
    assert_eq!(
        parse(&mut headers, b"count=", 0..6),
        Err(route::Error::Query {
            field: OrderedIdentity::Query0,
            cause: field::Error::Integer {
                start: 6,
                end: 6,
                cause: IntError::Empty
            },
        }),
    );
    let input = request::ORDERED;
    parse(&mut headers, input, 2..input.len()).expect("valid ordered query");
    let head = headers.into();
    let mut body = ();
    let request =
        <Ordered as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body).expect("query request");
    assert_eq!((request.count, request.limit), (41, 7));

    let input = request::QUERY_PREFIX;
    assert_eq!(
        parse(&mut Default::default(), input, 0..input.len()),
        Err(route::Error::QueryExhausted {
            state: 2,
            fields: 2,
            start: 0,
            end: 9,
        })
    );
}

#[test]
fn query_ranges() {
    use QueryReqIdentity::{Query1, Query2};
    use field::Error::{Boolean, Integer};

    let parse = <QueryReq as Schema>::Query::try_range;
    let input = request::QUERY;
    let end = input.len() + 1;
    assert_eq!(
        parse(&mut Default::default(), input, 0..end),
        Err(route::Error::QueryRange(RangeError::Bounds {
            start: 0,
            end,
            capacity: input.len(),
        })),
    );

    let invalid = Integer {
        start: 6,
        end: 9,
        cause: IntError::InvalidByte,
    };
    let overflow = Integer {
        start: 6,
        end: 27,
        cause: IntError::Overflow,
    };
    for (input, base, field, cause) in [
        (
            request::BAD_QUERY,
            6,
            Query2,
            Boolean { start: 20, end: 23 },
        ),
        (b"flag", 0, Query2, Boolean { start: 4, end: 4 }),
        (b"flag=", 0, Query2, Boolean { start: 5, end: 5 }),
        (b"flag==", 0, Query2, Boolean { start: 5, end: 6 }),
        (b"limit=1x2&flag=1", 0, Query1, invalid),
        (b"limit=18446744073709551616x", 0, Query1, overflow),
    ] {
        assert_eq!(
            parse(&mut Default::default(), input, base..input.len()),
            Err(route::Error::Query { field, cause })
        );
    }
    let input = b"limit=7&&limit=invalid&flag=1";
    parse(&mut Default::default(), input, 0..input.len()).expect("first limit wins");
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
