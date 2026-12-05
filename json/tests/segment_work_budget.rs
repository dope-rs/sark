use o3::mem::slot;
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero};
use std::{ops::ControlFlow, task::Poll};
pub mod common;

use common::{
    Bytes as _,
    segment::{Number, Wide},
};
use o3::buffer::{segments, storage};
use sark_json::segment::Decoder;

#[test]
fn lookup_yields() {
    let mut output = MaybeUninit::uninit();
    let mut decoder =
        Decoder::<Wide>::try_feed((), slot::raw::Vacant::new(&mut output)).expect("decoder");
    let owner = storage::Shared::try_copy(br#"{"value""#).expect("owner");
    assert!(
        decoder
            .get_mut()
            .try_push(segments::raw::Data::<(), Infallible>::new(owner.into()))
            .is_ok(),
        "push"
    );
    assert!(matches!(
        decoder
            .get_mut()
            .poll(NonZero::<usize>::MAX, ControlFlow::Continue(())),
        Poll::Ready(Ok(ControlFlow::Continue(())))
    ));
    let owner = storage::Shared::try_copy(b":").expect("owner");
    assert!(
        decoder
            .get_mut()
            .try_push(segments::raw::Data::<(), Infallible>::new(owner.into()))
            .is_ok(),
        "push"
    );
    for _ in 0..64 {
        assert!(matches!(
            decoder
                .get_mut()
                .poll(NonZero::<usize>::MIN, ControlFlow::Continue(())),
            Poll::Pending
        ));
    }
    assert!(matches!(
        decoder
            .get_mut()
            .poll(NonZero::<usize>::MAX, ControlFlow::Continue(())),
        Poll::Ready(Ok(ControlFlow::Continue(())))
    ));
    let owner = storage::Shared::try_copy(b"123}").expect("owner");
    assert!(
        decoder
            .get_mut()
            .try_push(segments::raw::Data::<(), Infallible>::new(owner.into()))
            .is_ok(),
        "push"
    );
    let mut decoder = Decoder::<Wide>::close(decoder);
    assert!(matches!(
        decoder
            .get_mut()
            .poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Ok(ControlFlow::Break(((), Wide { value: 123 }))))
    ));
}

#[test]
fn escaped_name_keeps_owner() {
    let bytes = br#"{"\u0076alue":123}"#;
    let mut decoder =
        Decoder::<Number>::new(bytes.try_segments().expect("segments")).expect("decoder");
    let mut released = 0;
    let value = loop {
        let progress = decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(()));
        let chunks = decoder.take_chunks().into_raw();
        assert!(chunks <= 1);
        released += chunks as usize;
        match progress {
            Poll::Pending => {}
            Poll::Ready(Ok(ControlFlow::Break(((), value)))) => break Some(value),
            _ => break None,
        }
    }
    .expect("decode");
    assert_eq!(value.value, 123);
    assert_eq!(released, bytes.len());
}
