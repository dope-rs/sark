use o3::mem::slot;
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero};
use std::{ops::ControlFlow, task::Poll};
pub mod common;
use o3::buffer::{segments, storage::Shared};
use sark_json::{
    parsing::{self, Decode, Request},
    segment,
};

use crate::common::decode::*;

fn finish<'d, T: segment::Decode>(
    decoder: &mut segment::Decoder<'d, T>,
    budget: NonZero<usize>,
) -> Result<(T, usize), parsing::Error<'d>> {
    let mut turns = 0;
    loop {
        turns += 1;
        if let Poll::Ready(result) = decoder.poll(budget, ControlFlow::Break(())) {
            let ControlFlow::Break(((), value)) = result?;
            return Ok((value, turns));
        }
    }
}

#[test]
fn generic_decode_paths() {
    let raw = br#"{"text":"a\"b","number":42}"#;
    let owned = Shared::try_copy(raw).expect("allocate bounded JSON fixture");
    let owned = <General as Decode>::decode(owned).expect("owned decode");
    assert_eq!(owned.text.as_slice(), b"a\"b");
    assert_eq!(owned.number.as_slice(), b"42");

    let source = br#"{"text":"alpha"}"#;
    let plain = <Plain as Request>::decode(source).expect("plain borrowed decode");
    assert_eq!(plain.text, b"alpha");

    for source in [b"[{},]".as_slice(), b"[{}]x"] {
        assert!(matches!(
            <Vec<Selective> as Decode>::decode_ref(source),
            Err(parsing::Error::Parse(sark_json::Error::Invalid))
        ));
    }
    assert!(matches!(
        <Vec<Selective> as Decode>::decode_ref(b"[{}]"),
        Err(parsing::Error::Missing("text"))
    ));
}

#[test]
fn field_span_ownership() {
    let one =
        Shared::try_copy(br#"[{"text":"alpha"}]"#).expect("the literal segment must allocate");
    let expected = one.as_ref()[10..].as_ptr();
    let decoded =
        <Vec<Plain> as Decode>::decode(one).expect("the complete array must yield values");
    let decoded = decoded.into_iter().next().expect("one root value");
    assert_eq!(decoded.text.as_slice(), b"alpha");
    assert_eq!(decoded.text.as_slice().as_ptr(), expected);

    let mut decoder = segment::Decoder::<Plain>::new(vec![
        Shared::try_copy(br#"{"text":"al"#).expect("the first literal fragment must allocate"),
        Shared::try_copy(br#"pha"}"#).expect("the second literal fragment must allocate"),
    ])
    .expect("decoder input");
    let (decoded, turns) = finish(&mut decoder, NonZero::<usize>::MIN.saturating_add(1))
        .expect("complete plain input");
    assert!(turns > 1);
    assert_eq!(decoded.text.as_slice(), b"alpha");
}

#[test]
fn escaped_owner_join() {
    let first = Shared::try_copy(b"{\"text\":\"a\\").expect("allocate first JSON fragment");
    let second = Shared::try_copy(b"\"b\",\"number\":42}").expect("allocate second JSON fragment");
    let mut decoder =
        segment::Decoder::<General>::new(vec![first, second]).expect("admit segmented JSON input");
    let (decoded, _) = finish(&mut decoder, NonZero::<usize>::MIN).expect("complete escaped input");

    assert_eq!(decoded.text.as_slice(), b"a\"b");
    assert_eq!(decoded.number.as_slice(), b"42");
}

#[test]
fn skips_discarded_values() {
    for prefix in IGNORED_VALUES {
        let selected = Shared::try_copy(SELECTED_PREFIX).expect("selected owner");
        let ptr = selected.as_ref()[9..].as_ptr();
        let mut ignored = Vec::with_capacity(32 * 1024);
        ignored.extend_from_slice(prefix);
        ignored.resize(32 * 1024, b'x');
        let ignored = Shared::try_from(&mut ignored).expect("ignored owner");
        let skipped = ignored.len();
        let mut output = MaybeUninit::uninit();
        let mut decoder =
            segment::Decoder::<Selective>::try_feed((), slot::raw::Vacant::new(&mut output))
                .expect("decoder");
        for owner in [selected, ignored] {
            assert!(
                decoder
                    .get_mut()
                    .try_push(segments::raw::Data::<(), Infallible>::new(owner.into()))
                    .is_ok(),
                "input owner rejected"
            );
        }
        let mut turns = 0;
        let mut released = 0;
        let mut chunks = 0;
        loop {
            turns += 1;
            let progress = decoder.get_mut().poll(
                NonZero::<usize>::MIN.saturating_add(1023),
                ControlFlow::Continue(()),
            );
            released += decoder.get_mut().take_bytes();
            chunks += decoder.get_mut().take_chunks().into_raw();
            if let Poll::Ready(result) = progress {
                assert!(matches!(result, Ok(ControlFlow::Continue(()))));
                break;
            }
        }
        assert_eq!(released, skipped);
        assert_eq!(chunks, 1);
        assert_eq!(decoder.get_mut().take_bytes(), 0);
        assert_eq!(decoder.get_mut().take_chunks().into_raw(), 0);
        assert!(turns >= 32);
        let end = Shared::try_copy(VALUE_END).expect("closing owner");
        assert!(
            decoder
                .get_mut()
                .try_push(segments::raw::Data::<(), Infallible>::new(end.into()))
                .is_ok(),
            "closing owner rejected"
        );
        let mut decoder = segment::Decoder::<Selective>::close(decoder);
        let (decoded, _) = finish(
            decoder.get_mut(),
            NonZero::<usize>::MIN.saturating_add(1023),
        )
        .expect("complete selective input");
        assert_eq!(decoded.text.as_slice(), b"alpha");
        assert_eq!(decoded.text.as_slice().as_ptr(), ptr);
    }
}
