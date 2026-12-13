use std::{convert::Infallible, iter, num::NonZero, ops::ControlFlow, str, task::Poll};

use dope_core::driver::{Binding, schedule::ready::node::owner::Capacity, settings};
use dope_test::{alloc::Tracker, harness::Executor, reclaim::Events};
use sark_http::request::Seq;
pub mod common;

use o3::buffer::{View, hold::raw::Set, segments::raw::Data, storage::Shared};
use sark_json::{
    parsing::{Decode, Error, Request},
    segment,
    writing::{TryEncode, TrySize},
};

use crate::common::{Bytes as _, nested::*, segment::DecoderExt as _};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn recursive_depth() {
    for depth in [16, 5_000] {
        let json = Node::json(NonZero::new(depth).expect("depth"), "");
        let result = Node::decode_ref(json.as_bytes());
        if depth == 5_000 {
            assert!(matches!(result, Err(Error::Parse(sark_json::Error::Depth))));
        } else {
            let root = result.expect("shallow tree");
            let nodes = iter::successors(Some(&root), |node| node.children.first());
            assert_eq!(nodes.count(), depth);
        }
    }
}

#[test]
fn object_round_trips() {
    fn check<T: Decode + TryEncode + TrySize>(value: T, expected: &[u8]) -> T {
        let wire = value.try_encode().expect("encode");
        assert_eq!(wire, expected);
        T::decode_ref(&wire).expect("decode")
    }

    check(Empty {}, b"{}");
    let world = World {
        id: 4242,
        random_number: 88,
    };
    let decoded = check(world, br#"{"id":4242,"randomNumber":88}"#);
    assert_eq!((decoded.id, decoded.random_number), (4242, 88));
}

#[test]
fn array_elements() {
    for (tags, expected) in [
        ([].as_slice(), r#""tags":[],"#),
        (&["a\"b", "c\nd"], r#""tags":["a\"b","c\nd"],"#),
    ] {
        let item = Item::try_new(tags).expect("nested item");
        let bytes = item.try_encode().expect("encode");
        assert!(str::from_utf8(&bytes).expect("UTF-8").contains(expected));
    }
    let response = Catalog::try_new(0).expect("empty catalog");
    assert_eq!(
        response.try_encode().expect("encode"),
        br#"{"items":[],"count":0}"#
    );
}

#[test]
fn nested_array_round_trips() {
    let response = Catalog::try_new(2).expect("nested catalog fixture");
    let mut encoded = response.try_encode().expect("encode");
    let item = br#"{"id":1,"name":"Alpha","category":"electronics","stock":{"price":328,"quantity":15,"active":true},"tags":["fast","new"],"rating":{"score":48,"count":127},"total":14760}"#;
    let prefix = br#"{"items":["#;
    let suffix = br#"],"count":2}"#;
    let mut rest = encoded.as_slice();
    for part in [prefix.as_slice(), item, b",", item, suffix] {
        rest = rest.strip_prefix(part).expect("catalog wire");
    }
    assert!(rest.is_empty());

    {
        let view = <Catalog as Request>::decode(&encoded).expect("nested request view");
        assert_eq!(view.items.len(), 2);
        let name = view.items[0].name.as_slice();
        let tag = view.items[1].tags[1].as_slice();
        assert_eq!(name, b"Alpha");
        assert_eq!(tag, b"new");
        assert!(name.is_within(&encoded));
        assert!(tag.is_within(&encoded));
    }

    let encoded = Shared::try_from(&mut encoded).expect("encoded JSON storage remains shareable");
    let decoded = <Catalog as Decode>::decode(encoded).expect("owned catalog decodes");
    assert_eq!(decoded.count, 2);
    assert_eq!(decoded.items.len(), 2);
    let item = &decoded.items[0];
    assert_eq!(item.id, 1);
    assert_eq!(item.name.as_slice(), b"Alpha");
    assert_eq!(item.category.as_slice(), b"electronics");
    assert_eq!(item.stock.price, 328);
    assert!(item.stock.active);
    assert_eq!(item.tags.len(), 2);
    assert_eq!(item.tags[0].as_slice(), b"fast");
    assert_eq!(item.tags[1].as_slice(), b"new");
    assert_eq!(item.rating.score, 48);
    assert_eq!(item.rating.count, 127);
    assert_eq!(item.total, 14760);
}

#[test]
fn segmented_nested_decodes() {
    let mut response = Catalog::try_new(2).expect("nested catalog fixture");
    response.items[1].name = sark_json::Text::try_copy("A\nB").expect("escaped name");
    let mut encoded = response.try_encode().expect("encode");
    let len = encoded.len();
    let first = (len / 3) as u32;
    let split = encoded
        .windows(4)
        .position(|s| s == br"A\nB")
        .expect("name") as u32;
    let rows = [(0, first), (first, split), (split, len as u32)];
    let owner = Shared::try_from(&mut encoded).expect("owner");
    let ranges = Set::try_new(View::new(&owner), &rows, len).expect("ranges");
    let mut decoder =
        segment::Decoder::<Catalog>::try_load(ranges.try_retain().expect("retain"), ())
            .expect("decoder input");
    let (turns, decoded) = decoder
        .drive(NonZero::new(11).expect("budget"), usize::MAX)
        .expect("segmented nested decode");
    assert!(turns > 1);
    assert_eq!(decoded.count, 2);
    assert_eq!(decoded.items.len(), 2);
    assert_eq!(decoded.items[0].name.as_slice(), b"Alpha");
    assert_eq!(decoded.items[1].name.as_slice(), b"A\nB");
    assert_eq!(decoded.items[1].tags[1].as_slice(), b"new");
}

#[test]
fn request_fields_share_id() {
    let mut encoded = Catalog::try_new(2)
        .expect("nested catalog fixture")
        .try_encode()
        .expect("encoded catalog");
    let mut released = Events::default();
    Executor((), settings::Config::default())
        .try_run(&mut released, |core, _: &mut (), _| {
            let binding = Binding::new(
                core.driver_ref().timer(),
                Capacity::new(NonZero::<u32>::MIN),
            );
            let ids = Seq::new(binding.sequence());
            let id = ids.try_next().expect("request id");
            let owner = Shared::try_from(&mut encoded).expect("input owner");
            let mut decoder = segment::Decoder::open(id);
            assert!(
                decoder
                    .try_push(Data::<(), Infallible>::new(owner.into()))
                    .is_ok()
            );
            let mut decoder = segment::Decoder::<CatalogScoped<'_>, _>::from(decoder);
            let request = loop {
                let (progress, activity) = Tracker::activity(|| {
                    decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(()))
                });
                if let Poll::Ready(result) = progress {
                    let ControlFlow::Break(((), request)) = result.expect("scoped decode");
                    assert_eq!(activity.allocations, 0);
                    break request;
                }
            };
            let mut items = request.items.into_iter();
            let first = items.next().expect("first item");
            assert!(first.name.into_inner().id() == id);
            assert!(first.category.into_inner().id() == id);
            let tag = first.tags.into_iter().next().expect("first tag");
            assert!(tag.into_inner().id() == id);
            let second = items.next().expect("second item");
            let tag = second.tags.into_iter().nth(1).expect("second tag");
            assert!(tag.into_inner().id() == id);
        })
        .expect("native lifecycle");
    released.assert_empty();
}

#[test]
fn nested_budget_borrows() {
    let response = Catalog::try_new(32).expect("nested catalog fixture");
    let encoded = response.try_encode().expect("encode");
    let needle = b"Alpha";
    let start = encoded
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("encoded item name");
    let before = Shared::try_copy(&encoded[..start - 1]).expect("before segment");
    let selected =
        Shared::try_copy(&encoded[start - 1..start + needle.len() + 1]).expect("selected segment");
    let after = Shared::try_copy(&encoded[start + needle.len() + 1..]).expect("after segment");
    let expected = selected.as_ref()[1..].as_ptr();
    let wire_len = encoded.len();

    let mut decoder =
        segment::Decoder::<Catalog>::new([before, selected, after]).expect("decoder input");
    let (turns, mut decoded) = decoder
        .drive(NonZero::<usize>::MIN, usize::MAX)
        .expect("segmented nested decode");

    assert!(
        turns > wire_len * 2,
        "nested scans must remain cooperative after the outer scan"
    );
    assert_eq!(decoded.items.len(), 32);
    assert_eq!(decoded.items[0].name.as_slice().as_ptr(), expected);

    assert!(<Catalog as segment::Decode>::release(&mut decoded, &mut 0).is_pending());
    assert_eq!(decoded.items[31].tags.len(), 2);
    for left in [1, 0] {
        assert!(<Catalog as segment::Decode>::release(&mut decoded, &mut 1).is_pending());
        assert_eq!(decoded.items.len(), 32);
        assert_eq!(decoded.items[31].tags.len(), left);
    }
    assert!(<Catalog as segment::Decode>::release(&mut decoded, &mut 1).is_pending());
    assert_eq!(decoded.items.len(), 31);
}
