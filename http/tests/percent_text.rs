pub mod common;

use common::field::percent::{REPAIRED, WINDOWS};
use percent::decoder::Decoder;
use sark_http::field::text::percent;

#[test]
fn rejects_reversed_source() {
    let mut bytes = [0; 8];
    assert!(matches!(
        Decoder::new(&mut bytes, std::ops::Range { start: 6, end: 4 }, 0),
        Err(percent::decoder::Error::Bounds {
            capacity: 8,
            source: std::ops::Range { start: 6, end: 4 },
            destination: 0,
        })
    ));
}

#[test]
fn repairs_invalid_utf8() {
    for &(wire, expected) in REPAIRED {
        for &(source, dst) in WINDOWS {
            let end = source + wire.len();
            let mut bytes = vec![b'!'; end + 3];
            bytes[source..end].copy_from_slice(wire);
            let written = Decoder::new(&mut bytes, source..end, dst)
                .expect("nonexpanding decode window")
                .decode()
                .range();
            assert_eq!(written, dst..dst + expected.len());
            assert_eq!(&bytes[written], expected.as_bytes());
            assert!(bytes[..dst].iter().all(|byte| *byte == b'!'));
            assert!(bytes[end..].iter().all(|byte| *byte == b'!'));
        }
    }
}
