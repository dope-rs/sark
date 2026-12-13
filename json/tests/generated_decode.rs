use std::{convert::Infallible, num::NonZero, ops::ControlFlow, task::Poll};
pub mod common;
use o3::buffer::{segments, storage::Shared};
use sark_json::{
    parsing::{self, Decode, Request},
    segment,
};

use crate::common::{Bytes as _, decode::*, segment::DecoderExt as _};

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

    let mut decoder =
        br#"{"text":"alpha"}"#.try_split::<Plain>(br#"{"text":"al"#.len()).expect("split");
    let budget = NonZero::new(2).expect("budget");
    assert!(decoder.poll(budget, ControlFlow::Break(())).is_pending());
    let decoded = decoder.finish(budget).expect("complete plain input");
    assert_eq!(decoded.text.as_slice(), b"alpha");
}

#[test]
fn escaped_owner_join() {
    let decoded = br#"{"text":"a\"b","number":42}"#
        .try_split::<General>(br#"{"text":"a\"#.len())
        .expect("split")
        .finish(NonZero::<usize>::MIN)
        .expect("complete escaped input");

    assert_eq!(decoded.text.as_slice(), b"a\"b");
    assert_eq!(decoded.number.as_slice(), b"42");
}

#[test]
fn match_unordered_names() {
    let owners = [
        br#"{"extra":"last","afterward":false,"\u00"#.as_slice(),
        br#"61fter":"first","after":"duplicate","be":"prefix","before":"middle"}"#,
    ]
    .map(|bytes| Shared::try_copy(bytes).expect("allocate JSON fragment"));
    let mut decoder = segment::Decoder::<Titles>::new(owners).expect("admit segmented JSON input");
    let decoded = decoder
        .finish(NonZero::<usize>::MIN)
        .expect("complete escaped input");

    assert_eq!(decoded.after.expect("after").as_slice(), b"first");
    assert_eq!(decoded.before.expect("before").as_slice(), b"middle");
    assert_eq!(decoded.extra.expect("extra").as_slice(), b"last");
}

#[test]
fn skips_discarded_values() {
    let budget = NonZero::new(1024).expect("budget");
    for prefix in IGNORED_VALUES {
        let selected = Shared::try_copy(SELECTED_PREFIX).expect("selected owner");
        let ptr = selected.as_ref()[9..].as_ptr();
        let mut ignored = Vec::with_capacity(32 * 1024);
        ignored.extend_from_slice(prefix);
        ignored.resize(32 * 1024, b'x');
        let ignored = Shared::try_from(&mut ignored).expect("ignored owner");
        let skipped = ignored.len();
        let mut decoder = segment::Decoder::open(());
        for owner in [selected, ignored] {
            assert!(
                decoder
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
            let progress = decoder.poll(budget, ControlFlow::Continue(()));
            released += decoder.take_bytes();
            chunks += decoder.take_chunks().into_raw();
            if let Poll::Ready(result) = progress {
                assert!(matches!(result, Ok(ControlFlow::Continue(()))));
                break;
            }
        }
        assert_eq!(released, skipped);
        assert_eq!(chunks, 1);
        assert_eq!(decoder.take_bytes(), 0);
        assert_eq!(decoder.take_chunks().into_raw(), 0);
        assert!(turns >= 32);
        let end = Shared::try_copy(VALUE_END).expect("closing owner");
        assert!(
            decoder
                .try_push(segments::raw::Data::<(), Infallible>::new(end.into()))
                .is_ok(),
            "closing owner rejected"
        );
        let decoded = segment::Decoder::<Selective>::from(decoder)
            .finish(budget)
            .expect("complete selective input");
        assert_eq!(decoded.text.as_slice(), b"alpha");
        assert_eq!(decoded.text.as_slice().as_ptr(), ptr);
    }
}
