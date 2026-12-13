use std::{cell::Cell, num::NonZero};

use crate::common::json::encode::{Document, Value};
use o3::buffer::{storage, write::consume};
use sark_core::http::payload::response::{
    Encoded,
    encoded::{Prepared as _, Source},
    exact,
};
use sark_core::json::writing::{Body, EncodeError, TryEncode};

#[test]
fn prepares_once() {
    for len in [4, usize::MAX] {
        let sizes = Cell::new(0);
        let drops = Cell::new(0);
        let value = Value {
            len,
            sizes: &sizes,
            drops: &drops,
        };
        match Source::<true>::try_prepare(Body::new(Document { value })) {
            Ok(prepared) => {
                assert_eq!(len, 4);
                let (len, body) = prepared.into_parts();
                assert_eq!(len, 14);
                let bytes = Encoded::<true>.build(body, len).expect("encode");
                assert_eq!(bytes.as_ref(), br#"{"value":true}"#);
            }
            Err(rejected) => {
                assert_eq!(len, usize::MAX);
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
            }
        }
        assert_eq!(sizes.get(), 1);
        assert_eq!(drops.get(), 1);
    }
}

#[test]
fn rejects_size_mismatch() {
    let sizes = Cell::new(0);
    let drops = Cell::new(0);
    let mut value = Value {
        len: 0,
        sizes: &sizes,
        drops: &drops,
    };
    let mut out = b"prefix".to_vec();
    value.try_append(&mut out).expect("zero suffix");
    assert_eq!(out, b"prefix");
    value.len = 5;
    let Err(EncodeError::Length(gap)) = value.try_append(&mut out) else {
        panic!("short suffix");
    };
    assert_eq!(gap.into_parts(), (NonZero::new(5).expect("size"), 4));
    assert_eq!(out, b"prefix");
    value.len = 1;
    let required = NonZero::new(b"true".len()).expect("nonempty JSON token");
    assert_eq!(
        value.try_append(&mut out),
        Err(EncodeError::Capacity(consume::Error::new(required, 1)))
    );
    assert_eq!(sizes.get(), 3);
    assert_eq!(out, b"prefix");
    let (len, body) = Source::<true>::try_prepare(Body::new(value))
        .unwrap_or_else(|_| panic!("size"))
        .into_parts();
    assert_eq!(
        Encoded::<true>.build(body, len).err(),
        Some(storage::BuildError::Build(consume::Error::new(required, 1)))
    );
}
