use o3::mem::slot::raw::Vacant;
use sark_json::segment::raw::Materialize;
use std::{convert::Infallible, hint::black_box, mem::MaybeUninit};
use std::{ops::ControlFlow, task::Poll};

pub mod common;

use std::{iter, num::NonZero};

use common::segment::{Number, Short};
use dope_test::alloc::Tracker;
use o3::{
    alloc,
    buffer::{resident, segments::raw::Data, storage::Shared},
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
    let mut place = MaybeUninit::uninit();
    let nested =
        Vacant::new(&mut place).insert(Nested::<Number>::new(owners).expect("understated input"));
    assert!(matches!(
        Materialize::step(nested, NonZero::<usize>::MAX),
        Outcome::Ready(values) if values.is_empty()
    ));
}

#[test]
fn push_retries() {
    let mut output = MaybeUninit::uninit();
    let mut decoder = Decoder::<Number>::try_feed((), Vacant::new(&mut output)).expect("decoder");
    let owner = Shared::try_copy(br#"{"value":123}"#).expect("input owner");
    let pointer = owner.as_ref().as_ptr();
    let owner = Data::<(), Infallible>::new(Shared::<resident::State<'_>>::from(owner));
    let Err(rejected) = Tracker::fail_after(0, || {
        let result = decoder.get_mut().try_push(owner);
        black_box((result, &mut decoder)).0
    }) else {
        panic!("allocation must reject the input");
    };
    let (owner, error) = rejected.into_parts();
    assert!(matches!(
        error,
        PushError::Allocation(alloc::Error::Exhausted)
    ));
    assert_eq!(
        owner
            .as_ref()
            .and_then(Data::contiguous)
            .map(<[u8]>::as_ptr),
        Some(pointer)
    );
    assert!(decoder.get_mut().try_push(owner).is_ok(), "retry admitted");
    let mut decoder = Decoder::<Number>::close(decoder);
    assert!(matches!(
        decoder
            .get_mut()
            .poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Ok(ControlFlow::Break(((), Number { value: 123 }))))
    ));
}
