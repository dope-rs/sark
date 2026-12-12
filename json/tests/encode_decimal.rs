use o3::buffer::{storage::BuildError, write};
use sark_http::payload::response::{Encoded, encoded};
use sark_json::writing::{TryEncode, TrySize, Write as _};
use std::mem::MaybeUninit;

#[test]
fn decimal_boundaries() {
    use encoded::raw::Prepared as _;

    let values = (0..=19)
        .flat_map(|exponent| {
            let value = 10u64.pow(exponent);
            [value - 1, value, value + 1]
        })
        .chain([u64::MAX]);
    for value in values {
        let decimal = value.prepare().expect("decimal width");
        let mut bytes = [MaybeUninit::uninit(); 20];
        let target = &mut bytes[..decimal.limit()];
        // SAFETY: this exact output length belongs to this unchanged preparation.
        let written = unsafe { decimal.write_exact(target) }.expect("encode into admitted suffix");
        assert_eq!(
            unsafe { bytes[..written].assume_init_ref() },
            value.to_string().as_bytes(),
        );
    }
}

#[test]
fn put_boundaries() {
    let values = (0..=19)
        .flat_map(|exponent| {
            let value = 10u64.pow(exponent);
            [value - 1, value, value + 1]
        })
        .chain([4_321, 87_654_321, 99_999_999, 100_000_000, u64::MAX])
        .chain((0..64).flat_map(|bit| [(1u64 << bit) - 1, 1u64 << bit]));
    for value in values {
        let mut output = Vec::new();
        assert!(output.put_u64(value).is_ok());
        assert_eq!(output, value.to_string().as_bytes());
        assert_eq!(value.try_size().expect("size"), output.len());
    }
}

#[test]
fn signed_boundaries() {
    let values = (0..=18)
        .flat_map(|exponent| {
            let value = 10i64.pow(exponent);
            [value - 1, value, value + 1]
        })
        .flat_map(|value| [value, -value])
        .chain([i64::MAX, i64::MIN + 1, i64::MIN]);
    for value in values {
        let mut output = Vec::new();
        assert!(output.put_i64(value).is_ok());
        assert_eq!(output, value.to_string().as_bytes());
        assert_eq!(value.try_size().expect("size"), output.len());
    }
}

#[test]
fn signed_minimum() {
    let mut output = Vec::new();
    assert!(output.put_i64(i64::MIN).is_ok());
    assert_eq!(output, i64::MIN.to_string().as_bytes());
    assert_eq!(i64::MIN.try_size().expect("size"), output.len());
}

#[test]
fn usize_maximum() {
    let output = usize::MAX.try_encode().expect("encode");
    assert_eq!(output, usize::MAX.to_string().as_bytes());
}

#[test]
fn decimal_failure() {
    use encoded::raw::Prepared as _;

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
