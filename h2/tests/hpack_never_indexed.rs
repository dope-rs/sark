pub mod common;

use common::hpack::{GET, SHORTEST_LITERALS};
use sark_h2::hpack::encode::{Encoder, Mode};
use sark_http::field::{Indexing, metadata::map::record::Entry};

#[test]
fn never_existing_matches() {
    let seed = [
        GET[3],
        Entry::new(b"x-secret", b"www.example.com"),
        Entry::new(b"x-secret", b"other"),
    ];
    for (mode, value) in [
        (Mode::Plain, b"\x0fwww.example.com".as_slice()),
        (Mode::Shortest, &SHORTEST_LITERALS[2].1[1..]),
    ] {
        let mut encoder = Encoder::try_new(4096).expect("encoder");
        encoder.set_mode(mode);
        let mut wire = Vec::new();
        encoder.try_encode(seed, &mut wire).expect("HPACK table");
        for field in [
            GET[0],
            seed[0],
            seed[1],
            seed[2],
            Entry::new(b"x-new", b"www.example.com"),
        ] {
            wire.clear();
            encoder
                .try_encode([field.with_index(Indexing::Never)], &mut wire)
                .expect("never indexed");
            assert_eq!(wire[0] & 0xf0, 0x10);
            if field.value == b"www.example.com" {
                assert!(wire.ends_with(value));
            }
        }
        wire.clear();
        encoder.try_encode(seed, &mut wire).expect("existing table");
        assert_eq!(wire, [0xc0, 0xbf, 0xbe]);
    }
}
