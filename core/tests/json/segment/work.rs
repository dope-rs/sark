use std::{convert::Infallible, num::NonZero, ops::ControlFlow, task::Poll};

use crate::common::json::{Bytes as _, segment::Number};
use o3::buffer::{segments::raw::Data, storage::Shared};
use sark_core::json::segment::Decoder;

#[test]
fn name_releases_prefix() {
    let mut decoder = Decoder::open(());
    let key = br#"{"\u0076alue""#;
    let unit = NonZero::<usize>::MIN;
    let wait = ControlFlow::Continue(());
    let part = |bytes| Data::<(), Infallible>::new(Shared::try_copy(bytes).expect("owner").into());
    assert!(decoder.try_push(part(key)).is_ok());
    assert!((0..key.len() + 3).any(|_| matches!(
        decoder.poll(unit, wait),
        Poll::Ready(Ok(ControlFlow::Continue(())))
    )));
    assert_eq!(decoder.take_bytes(), key.len());
    assert!(decoder.try_push(part(b":")).is_ok());
    assert!(decoder.poll(unit, wait).is_pending());
    assert!(matches!(
        decoder.poll(unit, wait),
        Poll::Ready(Ok(ControlFlow::Continue(())))
    ));
    assert!(decoder.try_push(part(b"123}")).is_ok());
    let mut decoder = Decoder::<Number<64>>::from(decoder);
    assert!(matches!(
        decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Ok(ControlFlow::Break(((), Number { value: 123 }))))
    ));
}

#[test]
fn escaped_name_keeps_owner() {
    let bytes = br#"{"\u0076alue":123}"#;
    let mut decoder =
        Decoder::<Number>::new(bytes.segments().map(|s| s.expect("owner"))).expect("decoder");
    let mut released = 0;
    let value = loop {
        let progress = decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(()));
        let chunks = decoder.take_chunks().into_raw();
        assert!(chunks <= 1);
        released += chunks as usize;
        if let Poll::Ready(result) = progress {
            let ControlFlow::Break(((), value)) = result.expect("decode");
            break value;
        }
    };
    assert_eq!(value.value, 123);
    assert_eq!(released, bytes.len());
}
