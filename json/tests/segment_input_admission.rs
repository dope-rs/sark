pub mod common;

use std::{iter, num::NonZero};

use common::segment::{Number, Short};
use dope_test::alloc::Tracker;
use o3::{
    alloc,
    buffer::{resident, storage},
};
use sark_json::{
    Error,
    segment::{Decoder, Nested, Outcome, Progress, Push},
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
    let nested = Nested::<Number>::new(owners).expect("understated input");
    assert!(matches!(
        nested.step(NonZero::<usize>::MAX),
        Outcome::Ready(values) if values.is_empty()
    ));
}

#[test]
fn push_retries() {
    let mut decoder = Decoder::<Number>::try_stream().expect("decoder");
    let owner = storage::Shared::try_copy(br#"{"value":123}"#).expect("input owner");
    let pointer = owner.as_slice().as_ptr();
    let owner = resident::Shared::from(owner);
    let owner = match Tracker::fail_after(0, || {
        let result = decoder.try_push(owner);
        std::hint::black_box((result, &mut decoder)).0
    }) {
        Err(Push::Allocation {
            error: alloc::Error::Exhausted,
            owner,
        }) => owner,
        _ => panic!("input reservation exhausted"),
    };
    assert_eq!(owner.as_slice().as_ptr(), pointer);
    assert!(decoder.try_push(owner).is_ok(), "retry admitted");
    decoder.close();
    assert!(matches!(
        decoder.poll(NonZero::<usize>::MAX),
        Progress::Ready(Number { value: 123 })
    ));
}
