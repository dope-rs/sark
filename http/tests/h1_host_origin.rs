use sark_http::{
    h1::head::{Limit, request},
    uri,
};

const ALPHABET: &[u8] = b"aZ09.-:_%[] \t~@/";

#[test]
fn matches_authority_rules() {
    let mut checked = 0_u32;
    for len in 1..=5_u32 {
        for code in 0..(ALPHABET.len() as u32).pow(len) {
            let mut host = Vec::new();
            let mut rest = code;
            for _ in 0..len {
                host.push(ALPHABET[rest as usize % ALPHABET.len()]);
                rest /= ALPHABET.len() as u32;
            }
            let value = host.trim_ascii();
            if value.is_empty() {
                continue;
            }
            let mut wire = b"GET / HTTP/1.1\r\nHost:".to_vec();
            wire.extend_from_slice(&host);
            wire.extend_from_slice(b"\r\n\r\n");
            let expected = uri::Authority::parse(value).is_ok();
            let actual = request::Parts::scan(&wire, Limit::DEFAULT).is_ok();
            assert_eq!(actual, expected, "{:?}", String::from_utf8_lossy(&host));
            checked += 1;
        }
    }
    assert!(checked > 1_000_000);
}
