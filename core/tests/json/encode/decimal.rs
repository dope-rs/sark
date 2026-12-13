use crate::common::json::encode::{Signed, Widths};
use o3::buffer::{storage::BuildError, write};
use sark_core::http::payload::response::{Encoded, encoded};
use sark_core::json::writing::{TryEncode, TrySize, Write as _};
use std::mem::MaybeUninit;

#[test]
fn decimal_boundaries() {
    use encoded::Prepared as _;

    for value in Widths::cases() {
        let (len, decimal) = value.prepare().expect("decimal width").into_parts();
        let mut bytes = [MaybeUninit::uninit(); 20];
        let mut target = write::raw::Slice::uninit(&mut bytes[..len]);
        Encoded::<true>
            .write(decimal, target.reborrow())
            .expect("encode into admitted suffix");
        assert_eq!(target.into_mut(), value.to_string().as_bytes());
    }
}

#[test]
fn put_boundaries() {
    let values = Widths::cases()
        .chain([4_321, 87_654_321])
        .chain((2..64).flat_map(|bit| [(1u64 << bit) - 1, 1u64 << bit]));
    let mut output = Vec::new();
    for value in values {
        output.clear();
        assert!(output.put_u64(value).is_ok());
        assert_eq!(output, value.to_string().as_bytes());
        assert_eq!(value.try_size().expect("size"), output.len());
    }
}

#[test]
fn signed_boundaries() {
    let values = Signed::cases()
        .flat_map(|value| [value, -value])
        .skip(1)
        .chain([i64::MIN]);
    let mut output = Vec::new();
    for value in values {
        output.clear();
        assert!(output.put_i64(value).is_ok());
        assert_eq!(output, value.to_string().as_bytes());
        assert_eq!(value.try_size().expect("size"), output.len());
    }
}

#[test]
fn signed_short() {
    let mut output = [0; 1];
    let mut sink = write::raw::Slice::new(&mut output);
    let Err(error) = sink.put_i64(i64::MIN) else {
        panic!("the digits exceed the remaining destination");
    };
    let (required, room) = error.into_parts();
    assert_eq!((required.get(), room), (19, 0));
    assert_eq!(sink.as_ref(), b"-");
}

#[test]
fn usize_maximum() {
    let output = usize::MAX.try_encode().expect("encode");
    assert_eq!(output, usize::MAX.to_string().as_bytes());
}

#[test]
fn decimal_failure() {
    use encoded::Prepared as _;

    let mut output = [0; 11];
    let value = 9_876_543_210u64;
    let (_, decimal) = value.prepare().expect("decimal width").into_parts();
    let short = Encoded::<true>.write(decimal, write::raw::Slice::new(&mut output[..9]));
    assert!(matches!(short, Err(BuildError::Build(error))
        if { let (required, room) = error.into_parts(); (required.get(), room) == (10, 9) }));
    assert_eq!(output, [0; 11]);

    let (_, decimal) = value.prepare().expect("decimal width").into_parts();
    let long = Encoded::<true>.write(decimal, write::raw::Slice::new(&mut output));
    assert!(matches!(long, Err(BuildError::Length(error))
        if { let (required, room) = error.into_parts(); (required.get(), room) == (11, 10) }));
    assert_eq!(&output, b"9876543210\0");
}
