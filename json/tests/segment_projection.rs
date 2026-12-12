use std::{mem::MaybeUninit, num::NonZero};
use std::{ops::ControlFlow, task::Poll};
pub mod common;

use common::{
    Bytes as _,
    segment::{Projected, RawField},
};
use dope_test::alloc::Tracker;
use o3::{
    buffer::{hold::raw::Set, segments::raw::Data, storage::Shared},
    mem::slot::Vacant,
};
use sark_json::{Error, parsing, segment::Decoder};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn scalar_has_no_raw_owner() {
    let mut decoder = Decoder::<RawField>::new(br#"{"value":123}"#.try_split(9).expect("segments"))
        .expect("decoder");
    assert!(matches!(
        decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Err(parsing::Error::Parse(Error::Invalid)))
    ));
}

#[test]
fn segments_raw_owner() {
    let result = {
        let mut decoder = Decoder::<RawField<true>>::new(
            br#"{"value":[1,2,3]}"#.try_split(11).expect("segments"),
        )
        .expect("decoder");
        decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(()))
    };
    assert!(matches!(
        result,
        Poll::Ready(Ok(ControlFlow::Break(((), value)))) if value.0.as_slice() == b"[1,2,3]"
    ));
}

#[test]
fn split_budget() {
    let mut decoder =
        Decoder::<Projected>::new(br#"{"value":[1,2,3]}"#.try_segments().expect("segments"))
            .expect("decoder");
    let (value, (allocs, _)) = Tracker::usage(|| {
        loop {
            match decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())) {
                Poll::Pending => {}
                Poll::Ready(Ok(ControlFlow::Break(((), value)))) => break Some(value),
                _ => break None,
            }
        }
    });
    assert_eq!(value.expect("projection").pending, b"[1,2,3]".len() - 1);
    assert_eq!(allocs, 1);
}

#[test]
fn projection_capacity() {
    let owner = Shared::try_copy(br#"{_"value":[_1,"#).expect("range owner");
    let ranges = Set::try_new(&owner, &[(0u32, 1), (2, 11), (12, 14)], 12).expect("ranges");
    let mut output = MaybeUninit::uninit();
    let mut decoder = Decoder::<Projected>::feed((), Vacant::new(&mut output));
    for part in [
        ranges.try_retain().expect("retain"),
        Data::new(Shared::try_copy(b"2]}").expect("tail").into()),
    ] {
        assert!(decoder.get_mut().try_push(part).is_ok());
    }
    let mut decoder = Decoder::<Projected>::close(decoder);
    let (result, (allocs, _)) = Tracker::usage(|| {
        decoder
            .get_mut()
            .poll(NonZero::<usize>::MAX, ControlFlow::Break(()))
    });
    assert!(matches!(
        result,
        Poll::Ready(Ok(ControlFlow::Break(((), _))))
    ));
    assert_eq!(allocs, 2);
}
