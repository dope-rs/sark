use dope_test::harness::Executor;
use dope_test::reclaim::Events;
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero};
use std::{ops::ControlFlow, task::Poll};

use dope_core::driver::{Binding, schedule::ready::task::owner::Capacity, settings};
use dope_test::alloc::Tracker;
use sark_http::request::Seq;
pub mod common;
use std::str;

use o3::{
    buffer::{hold::raw::Set, resident, segments, storage::Shared},
    mem::slot,
};
use sark_json::{
    parsing::{Decode, Request},
    segment,
    writing::TryEncode,
};

use crate::common::{Bytes as _, nested::*};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn recursive_depth_decodes() {
    let json = Node::json(NonZero::new(16).expect("recursive depth"), "");
    let decoded = <Node as Decode>::decode_ref(json.as_bytes()).expect("shallow recursive decodes");
    let mut node = &decoded;
    let mut levels = 1;
    while let Some(child) = node.children.first() {
        node = child;
        levels += 1;
    }
    assert_eq!(levels, 16);
}

#[test]
fn recursive_limit_errors() {
    let json = Node::json(NonZero::new(5_000).expect("recursive depth"), "");
    let result = <Node as Decode>::decode_ref(json.as_bytes());
    assert!(
        result.is_err(),
        "deeply nested typed JSON must yield a decode error, not a stack overflow"
    );
}

#[test]
fn empty_object_round_trips() {
    assert_eq!(Empty {}.try_encode().expect("encode"), b"{}");
    <Empty as Decode>::decode_ref(b"{}").expect("empty object decodes");
}

#[test]
fn empty_arrays_encode() {
    let mut item = Item::try_new().expect("nested item fixture");
    item.tags = Vec::new();
    let bytes = item.try_encode().expect("encode");
    assert!(
        str::from_utf8(&bytes)
            .expect("JSON encoding is valid UTF-8")
            .contains(r#""tags":[],"#),
        "empty string array must encode as []"
    );

    let response = Catalog {
        items: Vec::new(),
        count: 0,
    };
    assert_eq!(
        response.try_encode().expect("encode"),
        br#"{"items":[],"count":0}"#
    );
}

#[test]
fn array_elements_escape() {
    let mut item = Item::try_new().expect("nested item fixture");
    item.tags = vec![
        sark_json::Text::try_copy("a\"b").expect("quote tag fixture"),
        sark_json::Text::try_copy("c\nd").expect("newline tag fixture"),
    ];
    let bytes = item.try_encode().expect("encode");
    assert!(
        str::from_utf8(&bytes)
            .expect("JSON encoding is valid UTF-8")
            .contains(r#""tags":["a\"b","c\nd"],"#)
    );
}

#[test]
fn world_shape() {
    let value = World {
        id: 4242,
        random_number: 88,
    };
    assert_eq!(
        value.try_encode().expect("encode"),
        br#"{"id":4242,"randomNumber":88}"#
    );

    let decoded =
        <World as Decode>::decode_ref(br#"{"id":4242,"randomNumber":88}"#).expect("world decodes");
    assert_eq!(decoded.id, 4242);
    assert_eq!(decoded.random_number, 88);
}

#[test]
fn nested_array_round_trips() {
    let response = Catalog::try_new(2).expect("nested catalog fixture");
    let mut encoded = response.try_encode().expect("encode");
    let item = br#"{"id":1,"name":"Alpha","category":"electronics","stock":{"price":328,"quantity":15,"active":true},"tags":["fast","new"],"rating":{"score":48,"count":127},"total":14760}"#;
    let prefix = br#"{"items":["#;
    let suffix = br#"],"count":2}"#;
    let expected = [prefix.as_slice(), item, b",", item, suffix].concat();
    assert_eq!(encoded, expected);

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
    let encoded = response.try_encode().expect("encode");
    let first = (encoded.len() / 3) as u32;
    let split = encoded
        .windows(4)
        .position(|s| s == br"A\nB")
        .expect("name") as u32;
    let rows = [(0, first), (first, split), (split, encoded.len() as u32)];
    let owner = Shared::try_copy(&encoded).expect("owner");
    let ranges = Set::try_new(&owner, &rows, encoded.len()).expect("ranges");
    let mut place = MaybeUninit::uninit();
    let mut decoder = segment::Decoder::<Catalog>::try_scoped(
        ranges.try_retain().expect("retain"),
        (),
        slot::Vacant::new(&mut place),
    )
    .expect("decoder input");
    let mut turns = 0;
    let decoded = loop {
        turns += 1;
        let progress = decoder.get_mut().poll(
            NonZero::<usize>::MIN.saturating_add(10),
            ControlFlow::Break(()),
        );

        match progress {
            Poll::Ready(Ok(ControlFlow::Break(((), decoded)))) => break Ok(decoded),
            Poll::Pending => {}
            Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
            Poll::Ready(Err(error)) => break Err(error),
        }
    }
    .expect("segmented nested decode must succeed");
    assert!(turns > 1);
    assert_eq!(decoded.count, 2);
    assert_eq!(decoded.items.len(), 2);
    assert_eq!(decoded.items[0].name.as_slice(), b"Alpha");
    assert_eq!(decoded.items[1].name.as_slice(), b"A\nB");
    assert_eq!(decoded.items[1].tags[1].as_slice(), b"new");
}

#[test]
fn request_fields_share_id() {
    let encoded = Catalog::try_new(2)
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
            let owner = Shared::try_copy(&encoded).expect("input owner");
            let mut output = MaybeUninit::uninit();
            let mut decoder =
                segment::Decoder::<CatalogScoped<'_>, _>::feed(id, slot::Vacant::new(&mut output));
            assert!(
                decoder
                    .get_mut()
                    .try_push(segments::raw::Data::<(), Infallible>::new(Shared::<
                        resident::State<'_>,
                    >::from(
                        owner
                    ),))
                    .is_ok(),
                "input owner"
            );
            let mut decoder = segment::Decoder::<CatalogScoped<'_>, _>::close(decoder);
            let request = loop {
                let (progress, activity) = Tracker::activity(|| {
                    decoder
                        .get_mut()
                        .poll(NonZero::<usize>::MIN, ControlFlow::Break(()))
                });
                match progress {
                    Poll::Ready(Ok(ControlFlow::Break(((), request)))) => {
                        assert_eq!(activity.allocations, 0);
                        break Some(request);
                    }
                    Poll::Pending => {}
                    _ => break None,
                }
            }
            .expect("scoped decode");
            let mut items = request.items.into_iter();
            let first = items.next().expect("first item");
            assert!(first.name.into_inner().id() == id);
            assert!(first.category.into_inner().id() == id);
            assert!(
                first
                    .tags
                    .into_iter()
                    .next()
                    .expect("first tag")
                    .into_inner()
                    .id()
                    == id
            );
            let second = items.next().expect("second item");
            assert!(
                second
                    .tags
                    .into_iter()
                    .nth(1)
                    .expect("second tag")
                    .into_inner()
                    .id()
                    == id
            );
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
        segment::Decoder::<Catalog>::new(vec![before, selected, after]).expect("decoder input");
    let mut turns = 0usize;
    let mut decoded = loop {
        turns += 1;
        let progress = decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(()));

        match progress {
            Poll::Ready(Ok(ControlFlow::Break(((), decoded)))) => break Ok(decoded),
            Poll::Pending => {}
            Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
            Poll::Ready(Err(error)) => break Err(error),
        }
    }
    .expect("segmented nested decode must succeed");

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
