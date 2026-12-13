use sark_core::http::{
    h1::head::{Limit, request},
    uri,
};

const ALPHABET: &[u8] = b"aZ09.-:_%[] \t~@/";

#[test]
fn matches_authority_rules() {
    let prefix = b"GET / HTTP/1.1\r\nHost:";
    let mut checked = 0_u32;
    for len in 1..=5_u32 {
        let mut wire = [prefix.as_slice(), &[0; 5][..len as usize], b"\r\n\r\n"].concat();
        let end = prefix.len() + len as usize;
        for code in 0..(ALPHABET.len() as u32).pow(len) {
            let mut rest = code;
            for byte in &mut wire[prefix.len()..end] {
                *byte = ALPHABET[rest as usize % ALPHABET.len()];
                rest /= ALPHABET.len() as u32;
            }
            let host = &wire[prefix.len()..end];
            let value = host.trim_ascii();
            if value.is_empty() {
                continue;
            }
            let expected = uri::Authority::parse(value).is_ok();
            let actual = request::Parts::scan(&wire, Limit::DEFAULT).is_ok();
            assert_eq!(actual, expected, "{:?}", String::from_utf8_lossy(host));
            checked += 1;
        }
    }
    assert!(checked > 1_000_000);
}
