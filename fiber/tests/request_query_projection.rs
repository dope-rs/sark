use crate::common::h1::fields;
pub mod common;

use sark_core::{
    body::{Discarded, Policy as _},
    request::field,
    route::{self, Project, Schema, field::query::Fields as _},
};
use sark_http::request::RangeError;

use crate::common::route::glue::{
    Ordered, OrderedHeadersRaw, QueryReq, QueryReqHeadersRaw, QueryReqIdentity,
};

#[test]
fn parses_unordered_query() {
    let input = fields::UNORDERED;
    let mut headers = QueryReqHeadersRaw::default();

    <QueryReq as Schema>::Query::try_range(&mut headers, input, 2..input.len())
        .expect("valid unordered query");
    let request = <QueryReq as Project>::try_view(&headers.into(), Discarded::empty_at(&[]))
        .expect("query request");
    assert_eq!((request.count, request.limit, request.flag), (41, 7, true));
}

#[test]
fn parses_ordered_query() {
    let input = fields::ORDERED;
    let mut headers = OrderedHeadersRaw::default();

    <Ordered as Schema>::Query::try_range(&mut headers, input, 2..input.len())
        .expect("valid ordered query");
    let request = <Ordered as Project>::try_view(&headers.into(), Discarded::empty_at(&[]))
        .expect("query request");
    assert_eq!((request.count, request.limit), (41, 7));
}

#[test]
fn matches_query_names() {
    let input = fields::QUERY_PREFIX;
    let mut headers = OrderedHeadersRaw::default();

    let result = <Ordered as Schema>::Query::try_range(&mut headers, input, 0..input.len());

    assert!(result.is_err(), "a field-name prefix must not be accepted");
}

#[test]
fn rejects_bad_query_range() {
    let input = fields::QUERY;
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
    let input = fields::BAD_QUERY;
    let mut headers = QueryReqHeadersRaw::default();

    assert_eq!(
        <QueryReq as Schema>::Query::try_range(&mut headers, input, 6..input.len()),
        Err(route::Error::Query {
            field: QueryReqIdentity::Query2,
            cause: field::Error::Boolean { start: 20, end: 23 },
        }),
    );
}
