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
fn name_releases_prefix() {
    let mut output = MaybeUninit::uninit();
    let mut decoder = Decoder::<Wide>::feed((), slot::Vacant::new(&mut output));
    let key = br#"{"\u0076alue""#;
    let owner = storage::Shared::try_copy(key).expect("owner");
    assert!(
        decoder
            .get_mut()
            .try_push(segments::raw::Data::<(), Infallible>::new(owner.into()))
            .is_ok(),
        "push"
    );
    assert!((0..key.len() + 3).any(|_| matches!(
        decoder.get_mut().poll(NonZero::<usize>::MIN, ControlFlow::Continue(())),
        Poll::Ready(Ok(ControlFlow::Continue(())))
    )));
    assert_eq!(decoder.get_mut().take_bytes(), key.len());
    let owner = storage::Shared::try_copy(b":").expect("owner");
    assert!(
        decoder
            .get_mut()
            .try_push(segments::raw::Data::<(), Infallible>::new(owner.into()))
            .is_ok(),
        "push"
    );
    assert!(
        decoder
            .get_mut()
            .poll(NonZero::<usize>::MIN, ControlFlow::Continue(()))
            .is_pending()
    );
    assert!(matches!(
        decoder
            .get_mut()
            .poll(NonZero::<usize>::MIN, ControlFlow::Continue(())),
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
