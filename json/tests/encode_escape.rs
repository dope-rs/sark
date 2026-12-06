use crate::common::nested::Empty;
pub mod common;
use o3::buffer::{storage, write};
use sark_http::payload::response::encoded;
use sark_json::{
    parsing,
    writing::{Body, TrySize, Write as _},
};
use std::num::NonZero;

use crate::common::encode::*;

#[test]
fn escapes_adjacent() {
    let (value, expected) = ADJACENT;
    let mut out = Vec::new();
    assert!(out.put_str(value).is_ok());
    assert_eq!(out, expected);
    assert_eq!(value.try_size().expect("size"), out.len());
}

#[test]
fn rejects_overflow() {
    let error = encoded::write::<true, _, _>(Body::new(0u64), write::raw::Slice::new(&mut []))
        .expect_err("one digit requires one byte");
    assert_eq!(
        error,
        storage::BuildError::Build(write::consume::Error::new(NonZero::<usize>::MIN, 0))
    );
}

#[test]
fn empty_view_exact() {
    let value = <Empty as parsing::Request>::decode(b"{}").expect("decode empty JSON object");
    let body = Body::new(value);
    assert_eq!(encoded::Source::<true>::try_limit(&body).expect("size"), 2);
    let mut bytes = [0; 2];
    encoded::write::<true, _, _>(body, write::raw::Slice::new(&mut bytes))
        .expect("write exact empty JSON object");
    assert_eq!(&bytes, b"{}");
}
