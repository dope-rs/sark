pub mod common;

use common::hpack::GET;
use sark_h2::hpack::encode::Encoder;
use sark_http::field::metadata::{integer::PrefixedInt, map::record::Entry};
use std::iter;

#[test]
fn encoder_emits_update() {
    let mut enc = Encoder::try_new(4096).expect("HPACK encoder capacity");
    enc.set_max_size(1024);
    let mut buf = Vec::new();
    enc.try_encode(iter::empty::<Entry<'_>>(), &mut buf)
        .expect("HPACK table");
    assert_eq!(buf[0] & 0xe0, 0x20);
}

#[test]
fn encoder_reconciles_size() {
    let mut encoder = Encoder::try_new(4096).expect("HPACK encoder capacity");
    encoder.set_max_size(1024);
    encoder.set_max_size(2048);
    let mut block = Vec::new();
    encoder
        .try_encode(iter::empty::<Entry<'_>>(), &mut block)
        .expect("HPACK table");

    let (reset, reset_n) = PrefixedInt::<5>::decode(&block)
        .expect("the first emitted update is a valid five-bit HPACK integer");
    let (size, size_n) = PrefixedInt::<5>::decode(&block[reset_n.get()..])
        .expect("the final emitted update is a valid five-bit HPACK integer");
    assert_eq!(reset.get(), 1024);
    assert_eq!(size.get(), 2048);
    assert_eq!(reset_n.get() + size_n.get(), block.len());
}

#[test]
fn resize_preserves_entries() {
    let mut encoder = Encoder::try_new(4096).expect("encoder");
    let mut block = Vec::new();
    encoder
        .try_encode([GET[3]], &mut block)
        .expect("HPACK table");
    block.clear();
    encoder.set_max_size(1024);
    encoder.set_max_size(2048);
    encoder
        .try_encode([GET[3]], &mut block)
        .expect("HPACK table");
    let (_, first) = PrefixedInt::<5>::decode(&block).expect("minimum");
    let (_, second) = PrefixedInt::<5>::decode(&block[first.get()..]).expect("final");
    assert_eq!(&block[first.get() + second.get()..], &[0xbe]);
}

#[test]
fn encoder_clamps_size() {
    let mut encoder = Encoder::try_new(128).expect("HPACK encoder capacity");
    assert_eq!(encoder.capacity(), 128);
    assert_eq!(encoder.max_size(), 128);

    encoder.set_max_size(16);
    encoder.set_max_size(usize::MAX);
    assert_eq!(encoder.capacity(), 128);
    assert_eq!(encoder.max_size(), 128);

    let mut block = Vec::new();
    encoder
        .try_encode(iter::empty::<Entry<'_>>(), &mut block)
        .expect("HPACK table");
    let (reset, reset_n) = PrefixedInt::<5>::decode(&block)
        .expect("the clamped reset is a valid five-bit HPACK integer");
    let (size, size_n) = PrefixedInt::<5>::decode(&block[reset_n.get()..])
        .expect("the clamped size is a valid five-bit HPACK integer");
    assert_eq!(reset.get(), 16);
    assert_eq!(size.get(), 128);
    assert_eq!(reset_n.get() + size_n.get(), block.len());
}
