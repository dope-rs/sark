use std::{num::NonZero, ops::ControlFlow, task::Poll};

use o3::base::cell::region::Seed;
pub mod common;

use dope_test::alloc::Tracker;
use o3::buffer::{resident, storage};
use sark_json::{input::Input as _, parsing, segment::Decoder};

use crate::common::{Bytes as _, nested::Node, segment::*};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

const LIMIT: usize = 16_384;

#[test]
fn flat_delimiters() {
    let bad = br#"{"value":[}}"#;
    let mut index = 0;
    assert!(bad.as_slice().skip_value(&mut index).is_err());

    let valid = br#"{"value":"[}]\\\"","nested":[{}]}tail"#;
    let mut index = 0;
    valid
        .as_slice()
        .skip_value(&mut index)
        .expect("skip valid nested JSON value");
    assert_eq!(&valid[index..], b"tail");
}

#[test]
fn flat_depth_limit() {
    let accepted = Node::json(NonZero::new(64).expect("nesting depth"), "");
    let mut index = 0;
    let (result, (alloc, bytes)) = Tracker::usage(|| accepted.as_bytes().skip_value(&mut index));
    result.expect("accept JSON nesting at the depth limit");
    assert_eq!(index, accepted.len());
    assert_eq!((alloc, bytes), (0, 0));

    let rejected = Compound::arrays(NonZero::new(129).expect("nesting depth"));
    let mut index = 0;
    let (result, (alloc, bytes)) = Tracker::usage(|| rejected.as_slice().skip_value(&mut index));
    assert!(result.is_err());
    assert_eq!((alloc, bytes), (0, 0));
}

#[test]
fn scoped_admission() {
    const PAYLOAD: usize = 64 * 1024;
    let mut domain = resident::Domain::new();
    Seed::scope(&mut domain, |seed, domain| {
        let budget = domain
            .try_budget(PAYLOAD, seed)
            .expect("resident test domain must admit its budget")
            .any();
        let mut input = vec![b' '; PAYLOAD];
        input[..11].copy_from_slice(br#"{"value":1}"#);
        let owner = (resident::Exact::try_slices(budget, [&input]))
            .expect("the scoped JSON fixture must fit its resident budget");
        let owner = owner.into_shared();
        let segments = vec![owner];

        let (mut decoder, (_, bytes)) =
            Tracker::usage(|| Decoder::<Number>::new(segments).expect("decoder input"));
        assert!(
            bytes < 4096,
            "decoder admission copied a {PAYLOAD}-byte driver owner ({bytes} bytes allocated)",
        );
        let (_, number) = decoder
            .drive(NonZero::new(4096).expect("budget"), LIMIT)
            .expect("decode scoped JSON fixture");
        assert_eq!(number.value, 1);
    });
}

#[test]
fn segmented_delimiters() {
    for (wire, valid) in [
        (br#"{"value":{[}}}"#.as_slice(), false),
        (br#"{"value":{"text":"[}]\\\"","nested":[{}]}}"#, true),
    ] {
        for split in 0..=wire.len() {
            let result = wire
                .try_split::<Compound>(split)
                .expect("fragments")
                .drive(NonZero::<usize>::MIN, LIMIT);
            assert_eq!(result.is_ok(), valid, "split {split}");
        }
    }
}

#[test]
fn segmented_depth_limit() {
    let accepted = Compound::object(NonZero::new(128).expect("nesting depth"));
    Decoder::<Compound>::new(accepted.segments().map(|s| s.expect("owner")))
        .expect("decoder")
        .drive(NonZero::<usize>::MIN, LIMIT)
        .expect("decode one-byte fragments at depth limit");

    let mut rejected = Compound::object(NonZero::new(129).expect("nesting depth"));
    let rejected =
        storage::Shared::try_from(&mut rejected).expect("store over-depth JSON test input");
    let mut decoder = Decoder::<Compound>::new([rejected]).expect("decoder input");
    assert!(decoder.drive(NonZero::<usize>::MAX, LIMIT).is_err());
}

#[test]
fn rejects_delimiters() {
    let bad = storage::Shared::try_copy(br#"{"rows":[{"value":[}}]}"#).expect("row input");
    let mut decoder = Decoder::<Rows>::new([bad]).expect("rows");
    assert!(
        decoder
            .poll(NonZero::<usize>::MAX, ControlFlow::Break(()))
            .is_pending()
    );
    assert!(matches!(
        decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
        Poll::Ready(Err(parsing::Error::Parse(sark_json::Error::Invalid)))
    ));
}

#[test]
fn row_error_order() {
    let mut input = br#"{"rows":[{"wrong":"#.to_vec();
    input.extend(Compound::arrays(NonZero::new(128).expect("nesting depth")));
    input.extend_from_slice(b"}]}");
    assert!(matches!(
        Decoder::<Rows>::new(input.segments().map(|s| s.expect("owner")))
            .expect("rows")
            .drive(NonZero::<usize>::MIN, LIMIT),
        Err(parsing::Error::Parse(sark_json::Error::Depth))
    ));
}
