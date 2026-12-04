pub mod common;

use sark_core::{
    request::field,
    route::{self, Project, Schema, field::query::Fields as _},
};
use sark_http::{field::text::IntError, request::RangeError};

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
