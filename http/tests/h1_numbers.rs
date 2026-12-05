use sark_http::h1::codec::numbers::Wire as _;

#[test]
fn writes_decimal_suffix() {
    for value in [0usize, 9, 10, 99, 100, usize::MAX] {
        let expected = value.to_string();
        let mut padded = [b'0'; 20];
        assert_eq!(value.decimal(&mut padded), expected.as_bytes());
        assert!(
            padded[..20 - expected.len()]
                .iter()
                .all(|byte| *byte == b'0')
        );
    }
    assert_eq!(u32::MAX.decimal(&mut [0; 10]), b"4294967295");
}
