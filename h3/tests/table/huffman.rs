use dope_test::alloc::Tracker;
use o3::depot::map::ledger::WriteError;
use sark_core::{http::field::metadata::strings::Encoding, literal};
use sark_h3::qpack::{
    decoder::{Decoder, ingress::error::Error},
    encoder::Encoder,
};

use crate::common::field::entry;

#[test]
fn fragmented_insert() {
    let mut decoder = Decoder::try_dynamic(256, 35).expect("table");
    assert_eq!(decoder.ingest(b"\x3f\x04\x41x\x82\x00"), Ok(6));
    assert_eq!(
        decoder.ingest(&[1]),
        Err(Error::LiteralWrite(WriteError::Capacity {
            required: 36,
            limit: 35,
        }))
    );
    assert_eq!(decoder.ingest(b"\x41x\x81\x00"), Err(Error::ValueEncoding));
    assert_eq!(decoder.ingest(b"\x61\x07\x81\x07"), Ok(4));
    assert_eq!(decoder.insert_count(), 1);
}

#[test]
fn huffman_wire_reuses() {
    let fields = [literal!(entry(b":authority", b"www.example.com"))];
    let mut encoder = Encoder::new();
    encoder.set_encoding(Encoding::Huffman);
    let mut wire = Vec::new();
    encoder
        .encode(0, fields, &mut wire)
        .expect("Huffman section");
    assert_eq!(
        wire,
        b"\x00\x00\x50\x8c\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff"
    );
    wire.clear();
    let (_, allocs) = Tracker::count(|| {
        encoder
            .encode(0, fields, &mut wire)
            .expect("reused section")
    });
    assert_eq!(allocs, 0);
}
