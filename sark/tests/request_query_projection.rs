pub mod common;

use sark_core::{
    request::field,
    route::{self, Project, Schema, field::query::Fields as _},
};
use sark_http::{
    field::text::IntError,
    h1::{head::line, target},
    method::Known,
    request::{
        RangeError,
        query::{Entries, Uri},
    },
    uri::path,
};

use common::request::{
    self, Ordered, OrderedHeadersRaw, OrderedIdentity, QueryReq, QueryReqHeadersRaw,
    QueryReqIdentity,
};

#[test]
fn parses_unordered_query() {
    let input = request::UNORDERED;
    let mut headers = QueryReqHeadersRaw::default();

    <QueryReq as Schema>::Query::try_range(&mut headers, input, 2..input.len())
        .expect("valid unordered query");
    let head = headers.into();
    let mut body = ();
    let request =
        <QueryReq as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body).expect("query request");
    assert_eq!((request.count, request.limit, request.flag), (41, 7, true));
    assert_eq!(request.prefix, 17);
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

#[test]
fn query_preserves_error() {
    let input = request::BAD_QUERY;
    let mut headers = QueryReqHeadersRaw::default();

    assert_eq!(
        <QueryReq as Schema>::Query::try_range(&mut headers, input, 6..input.len()),
        Err(route::Error::Query {
            field: QueryReqIdentity::Query2,
            cause: field::Error::Boolean { start: 20, end: 23 },
        }),
    );
}

#[test]
fn integer_query_range() {
    use QueryReqIdentity::Query1;

    fn parse(value: &[u8]) -> Result<(), route::Error<QueryReqIdentity>> {
        let mut fields = QueryReqHeadersRaw::default();
        <QueryReq as Schema>::Query::try_range(&mut fields, value, 0..value.len())
    }

    for (value, end, cause) in [
        (b"limit=1x2&flag=1".as_slice(), 9, IntError::InvalidByte),
        (
            b"limit=18446744073709551616x".as_slice(),
            27,
            IntError::Overflow,
        ),
    ] {
        assert_eq!(
            parse(value),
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
    assert!(parse(b"limit=7&&limit=invalid&flag=1").is_ok());
}

#[derive(Default)]
struct Query {
    fields: QueryReqHeadersRaw,
    error: Option<route::Error<QueryReqIdentity>>,
    calls: usize,
}

impl line::Capture for Query {
    fn query<const LINE: bool>(
        &mut self,
        _: Known,
        _: &[u8],
        entries: &mut Entries<'_, false, Uri<LINE>>,
    ) {
        self.calls += 1;
        self.error = <QueryReq as Schema>::Query::parse(&mut self.fields, entries).err();
    }
}

#[test]
fn uri_error_precedence() {
    let mut query = Query::default();
    let valid = b"GET /?count=41&limit=7&flag=1 HTTP/1.1\r\n";
    let admitted = line::Request::try_route(valid, Known::ALL, Some(&mut query))
        .expect("valid request line")
        .expect("complete request line");
    assert_eq!(admitted.target(), b"/?count=41&limit=7&flag=1");
    let head = query.fields.into();
    let mut body = ();
    let request =
        <QueryReq as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body).expect("typed request");
    assert_eq!((request.count, request.limit, request.flag), (41, 7, true));

    let invalid = b"GET /?limit=1x&ignored=%G0 HTTP/1.1\r\n";
    let mut query = Query::default();
    let rejected = line::Request::try_route(invalid, Known::ALL, Some(&mut query)).err().expect("invalid escape");
    assert!(matches!(query.error, Some(route::Error::Query { .. })));
    assert!(matches!(
        rejected,
        line::error::Request::Target(target::Error::Path(path::Error::Escape { at: 19, .. }))
    ));
}

#[test]
fn rereads_admitted_target() {
    let prefix = b"GET http://example.test?count=41&limit=7&flag=1 HTTP/1.";
    assert!(matches!(
        line::Request::try_route(prefix.as_slice(), Known::ALL, Some(&mut Query::default())),
        Ok(None)
    ));
    let mut query = Query::default();
    let input = b"GET http://example.test?count=41&limit=7&flag=1 HTTP/1.1\r\n";
    let line = line::Request::try_route(input.as_slice(), Known::ALL, Some(&mut query))
        .expect("valid request line")
        .expect("complete request line");
    assert_eq!(line.path(), Some(b"/".as_slice()));
    assert_eq!(line.authority(), Some(b"example.test".as_slice()));
    assert_eq!(query.calls, 1);
    assert!(query.error.is_none());
    let head = query.fields.into();
    let mut body = ();
    let request =
        <QueryReq as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body).expect("query");
    assert_eq!((request.count, request.limit, request.flag), (41, 7, true));
}

#[test]
fn rereads_fragmented_query() {
    let input = b"POST /p%2F?q=%0F&count=41&limit=7&flag=1 HTTP/1.1\r\n";
    for cut in 0..input.len() {
        assert!(
            matches!(
                line::Request::try_route(&input[..cut], Known::ALL, Some(&mut Query::default())),
                Ok(None)
            ),
            "{cut}"
        );
        let mut query = Query::default();
        let line = line::Request::try_route(input.as_slice(), Known::ALL, Some(&mut query))
            .expect("valid request line")
            .expect("complete request line");
        assert_eq!(line.path(), Some(b"/p%2F".as_slice()), "{cut}");
        assert_eq!(query.calls, 1, "{cut}");
        assert!(query.error.is_none(), "{cut}");
        let head = query.fields.into();
        let mut body = ();
        let request = <QueryReq as Project<&mut ()>>::try_view::<&[u8]>(&head, &mut body)
            .expect("complete query");
        assert_eq!(
            (request.count, request.limit, request.flag),
            (41, 7, true),
            "{cut}"
        );
    }
}

#[test]
fn value_offsets() {
    for (input, start) in [(b"flag".as_slice(), 4), (b"flag=", 5), (b"flag==", 5)] {
        assert_eq!(
            <QueryReq as Schema>::Query::try_range(
                &mut QueryReqHeadersRaw::default(),
                input,
                0..input.len()
            ),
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
