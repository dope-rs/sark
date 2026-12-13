use std::num::NonZero;
use std::{ops::ControlFlow, task::Poll};
pub mod common;

use common::{
    Bytes as _,
    segment::{DecoderExt as _, Projected, RawField},
};
use dope_test::alloc::Tracker;
use o3::buffer::{View, hold::raw::Set, segments::raw::Data, storage::Shared};
use sark_json::{Error, parsing, segment::Decoder};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn scalar_has_no_raw_owner() {
    let mut decoder = br#"{"value":123}"#.try_split::<RawField>(9).expect("split");
    assert!(matches!(
        decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Err(parsing::Error::Parse(Error::Invalid)))
    ));
}

#[test]
fn segments_raw_owner() {
    let result = {
        let mut decoder = br#"{"value":[1,2,3]}"#.try_split::<RawField<true>>(11).expect("split");
        decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(()))
    };
    assert!(matches!(
        result,
        Poll::Ready(Ok(ControlFlow::Break(((), value)))) if value.0.as_slice() == b"[1,2,3]"
    ));
}

#[test]
fn split_budget() {
    let owners = br#"{"value":[1,2,3]}"#.segments().map(|s| s.expect("owner"));
    let mut decoder = Decoder::<Projected>::new(owners).expect("decoder");
    let (value, (allocs, _)) = Tracker::usage(|| decoder.finish(NonZero::<usize>::MIN));
    assert_eq!(value.expect("projection").pending, b"[1,2,3]".len() - 1);
    assert_eq!(allocs, 1);
}

#[test]
fn projection_capacity() {
    let owner = Shared::try_copy(br#"{_"value":[_1,"#).expect("range owner");
    let ranges =
        Set::try_new(View::new(&owner), &[(0u32, 1), (2, 11), (12, 14)], 12).expect("ranges");
    let mut decoder = Decoder::open(());
    for part in [
        ranges.try_retain().expect("retain"),
        Data::new(Shared::try_copy(b"2]}").expect("tail").into()),
    ] {
        assert!(decoder.try_push(part).is_ok());
    }
    let mut decoder = Decoder::<Projected>::from(decoder);
    let (result, (allocs, _)) =
        Tracker::usage(|| decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(())));
    assert!(matches!(
        result,
        Poll::Ready(Ok(ControlFlow::Break(((), _))))
    ));
    assert_eq!(allocs, 2);
}
