use crate::common::json::segment::{DecoderExt as _, Number};
use o3::buffer::storage::Shared;
use sark_core::json::segment::Decoder;
use std::num::NonZero;

#[test]
fn poll_completes() {
    let input = Shared::try_copy(br#"{"value":123}"#).expect("input");
    let mut decoder = Decoder::<Number>::new([input]).expect("decoder");
    let number = decoder.finish(NonZero::<usize>::MAX).expect("decode");
    assert_eq!(number.value, 123);
}

#[test]
fn release_during_scan() {
    let input = Shared::try_copy(br#"{"value":123}"#).expect("input");
    let mut decoder = Decoder::<Number>::new([input]).expect("decoder");
    let mut budget = usize::MAX;
    let _ = decoder.release(&mut budget);
}
