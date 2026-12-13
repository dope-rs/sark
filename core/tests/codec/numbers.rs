use o3::{base::num::bounded, buffer::write};
use sark_core::http::payload::response::{Encode, Encoded};

#[test]
fn writes_decimal_suffix() {
    for value in [0usize, 9, 10, 99, 100, usize::MAX] {
        let expected = value.to_string();
        let mut padded = [b'0'; 20];
        assert_eq!(
            write::Digits::write_len(value, &mut padded),
            expected.as_bytes()
        );
        assert!(
            padded[..20 - expected.len()]
                .iter()
                .all(|byte| *byte == b'0')
        );
    }
    assert_eq!(
        write::Digits::write_u32(u32::MAX, &mut [0; 10]),
        b"4294967295"
    );
}

#[test]
fn writes_bounded_decimal() {
    fn check(value: u32, digits: impl Encode) {
        let expected = value.to_string();
        let mut bytes = [0; 6];
        Encoded::<true>
            .write(digits, write::raw::Slice::new(&mut bytes[..expected.len()]))
            .expect("exact decimal");
        assert_eq!(&bytes[..expected.len()], expected.as_bytes());
    }

    for value in 0..100 {
        let bound = bounded::raw::U32::<0, 99>::new(value).expect("decimal pair");
        check(value, write::Digits::short(bound));
    }
    for value in [
        19, 99, 100, 999, 1_000, 9_999, 10_000, 99_999, 100_000, 262_144,
    ] {
        let bound = bounded::raw::U32::<19, 262_144>::new(value).expect("gzip length");
        check(value, write::Digits::from_bounded(bound));
    }
}
