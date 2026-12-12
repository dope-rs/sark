pub mod common;

use std::{cell::Cell, num::NonZero};

use common::encode::{Document, Value};
use o3::buffer::{storage, write::consume};
use sark_http::payload::response::{Encoded, encoded, exact};
use sark_json::writing::{Body, EncodeError, TryEncode};

#[test]
fn rejects_with_owner() {
    let sizes = Cell::new(0);
    let drops = Cell::new(0);
    let body = Body::new(Document {
        value: Value {
            len: usize::MAX,
            sizes: &sizes,
            drops: &drops,
        },
    });
    let Err(rejected) = encoded::Source::<true>::try_prepare(body) else {
        panic!("oversized document");
    };
    let (body, cause) = rejected.into_parts();
    assert_eq!(
        cause,
        exact::Overflow {
            current: 9,
            added: NonZero::<usize>::MAX
        }
    );
    assert_eq!(drops.get(), 0);
    drop(body);
    assert_eq!(drops.get(), 1);
}

#[test]
fn sizes_once() {
    let sizes = Cell::new(0);
    let drops = Cell::new(0);
    let body = Body::new(Document {
        value: Value {
            len: 4,
            sizes: &sizes,
            drops: &drops,
        },
    });
    use encoded::raw::Prepared as _;

    let (len, body) = encoded::Source::<true>::try_prepare(body)
        .unwrap_or_else(|_| panic!("size"))
        .into_parts();
    assert_eq!(len, 14);
    let encoded = Encoded::<true>.build(body, len).expect("encode");
    assert_eq!(encoded.as_ref(), br#"{"value":true}"#);
    assert_eq!(sizes.get(), 1);
}

#[test]
fn rejects_size_mismatch() {
    let sizes = Cell::new(0);
    let drops = Cell::new(0);
    let value = Value {
        len: 1,
        sizes: &sizes,
        drops: &drops,
    };
    let mut out = b"prefix".to_vec();
    assert!(matches!(
        value.try_append(&mut out),
        Err(EncodeError::Capacity(_))
    ));
    assert_eq!(out, b"prefix");
    let body = Body::new(value);
    use encoded::raw::Prepared as _;

    let (len, body) = encoded::Source::<true>::try_prepare(body)
        .unwrap_or_else(|_| panic!("size"))
        .into_parts();
    let required = NonZero::new(b"true".len()).expect("nonempty JSON token");
    assert_eq!(
        Encoded::<true>.build(body, len).err(),
        Some(storage::BuildError::Build(consume::Error::new(required, 1)))
    );
}
