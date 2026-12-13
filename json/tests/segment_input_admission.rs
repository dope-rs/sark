use std::{convert::Infallible, hint::black_box};
use std::{ops::ControlFlow, task::Poll};

pub mod common;

use std::{iter, num::NonZero};

use common::segment::{DecoderExt as _, EMPTY_ROWS, Number, Rows, Short};
use dope_test::alloc::Tracker;
use o3::{
    alloc,
    buffer::{resident, segments::raw::Data, storage::Shared},
};
use sark_json::{
    Error, parsing,
    segment::{Decoder, PushError},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn preserves_copy_order() {
    use common::decode::Titles;

    for (wire, len) in [
        (br#"{"after":"wire\nfirst","before":"a\n"}"#.as_slice(), 2),
        (br#"{"after":"wire\nfirst"}"#, 10),
    ] {
        let input = Shared::try_copy(wire).expect("input");
        let mut decoder = Decoder::<Titles>::new([input]).expect("decoder");
        let (result, usage) =
            Tracker::usage(|| Tracker::fail_after(1, || decoder.finish(NonZero::<usize>::MIN)));
        assert!(matches!(
            result,
            Err(parsing::Error::Parse(Error::Exhausted(_)))
        ));
        assert_eq!(usage, (1, len));
    }
}

#[test]
fn understated_input() {
    let owners = Short(iter::once(EMPTY_ROWS));
    let result = Tracker::fail_after(0, || Decoder::<Rows>::new(owners));
    assert!(matches!(
        result,
        Err(Error::Allocation(alloc::Error::Exhausted)),
    ));

    let owners = Short(iter::once(EMPTY_ROWS));
    let mut decoder = Decoder::<Rows>::new(owners).expect("understated input");
    let value = decoder.finish(NonZero::<usize>::MAX).expect("empty array");
    assert!(value.rows.is_empty());
}

#[test]
fn push_retries() {
    let mut decoder = Decoder::open(());
    let owner = Shared::try_copy(br#"{"value":123}"#).expect("input owner");
    let pointer = owner.as_ref().as_ptr();
    let owner = Data::<(), Infallible>::new(Shared::<resident::State<'_>>::from(owner));
    let Err(rejected) = Tracker::fail_after(0, || {
        let result = decoder.try_push(owner);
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
    assert!(decoder.try_push(owner).is_ok(), "retry admitted");
    let mut decoder = Decoder::<Number>::from(decoder);
    assert!(matches!(
        decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Ok(ControlFlow::Break(((), Number { value: 123 }))))
    ));
}

#[test]
fn scalar_row_allocations() {
    const COUNT: usize = 32;
    let rows = [r#"{"value":7}"#; COUNT].join(",");
    let input = Shared::try_copy(format!("[{rows}]").as_bytes()).expect("JSON rows");
    let (values, (allocs, _)) = Tracker::usage(|| <Vec<Number> as parsing::Decode>::decode(input));
    let values = values.expect("scalar rows");
    assert_eq!(values.len(), COUNT);
    assert!(values.iter().all(|row| row.value == 7));
    assert!(allocs <= 6, "{allocs} allocations for {COUNT} rows");
}
