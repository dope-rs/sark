use std::{ops::ControlFlow, task::Poll};
use std::mem::MaybeUninit;
use o3::mem::slot;
use sark_json::segment::Materialize;

pub mod common;

use std::{iter, num::NonZero};

use common::segment::{Number, Short};
use dope_test::alloc::Tracker;
use o3::{
    alloc,
    buffer::{resident, segments, storage},
};
use sark_json::{
    Error,
    segment::{Decoder, Nested, Outcome, PushError},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn understated_input() {
    let owners = Short(iter::once(b"[]".as_slice()));
    let result = Tracker::fail_after(0, || Nested::<Number>::new(owners));
    assert!(matches!(
        result,
        Err(Error::Allocation(alloc::Error::Exhausted)),
    ));

    let owners = Short(iter::once(b"[]".as_slice()));
    let mut nested_storage = MaybeUninit::uninit();
    let nested = slot::raw::Vacant::new(&mut nested_storage).insert(Nested::<Number>::new(owners).expect("understated input"));
    assert!(matches!(
        Materialize::step(nested, NonZero::<usize>::MAX),
        Outcome::Ready(values) if values.is_empty()
    ));
}

#[test]
fn push_retries() {
    let mut output = std::mem::MaybeUninit::uninit();
    let mut decoder = Decoder::<Number>::try_feed((), o3::mem::slot::raw::Vacant::new(&mut output))
        .expect("decoder");
    let owner = storage::Shared::try_copy(br#"{"value":123}"#).expect("input owner");
    let pointer = owner.as_ref().as_ptr();
    let owner = segments::raw::Data::<(), std::convert::Infallible>::new(storage::Shared::<resident::State<'_>>::from(owner));
    let owner = match Tracker::fail_after(0, || {
        let result = decoder.get_mut().try_push(owner);
        std::hint::black_box((result, &mut decoder)).0.map_err(o3::mem::Rejected::into_parts)
    }) {
        Err((owner, PushError::Allocation(alloc::Error::Exhausted))) => owner,
        _ => panic!("input reservation exhausted"),
    };
    assert_eq!(owner.as_ref().and_then(segments::raw::Data::contiguous).map(<[u8]>::as_ptr), Some(pointer));
    assert!(decoder.get_mut().try_push(owner).is_ok(), "retry admitted");
    let mut decoder = Decoder::<Number>::close(decoder);
    assert!(matches!(
        decoder.get_mut().poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Ok(ControlFlow::Break(((), Number { value: 123 }))))
    ));
}
