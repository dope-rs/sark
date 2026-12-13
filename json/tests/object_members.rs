pub mod common;

use common::members::{
    Envelope, Generic, ITEM_VIEW, Item, ItemView, Joined, OWNED_ITEM, Offer, OwnedItem, Price,
};
use common::nested::Rating;
use dope_test::alloc::Tracker;
use sark_json::parsing::Decode as _;
use sark_json::writing::{Members, TryEncode, TrySize};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn joined<T: Members + TryEncode + TrySize>(fields: T, expected: &[u8]) {
    let (wire, usage) = Tracker::usage(|| fields.try_encode().expect("encode"));
    assert_eq!(wire, expected);
    assert_eq!(fields.try_size().expect("size"), expected.len());
    assert_eq!(usage, (1, expected.len()));
    let value = Joined { id: 7, fields };
    assert_eq!(value.try_size().expect("size"), 7 + expected.len());
    let wire = value.try_encode().expect("joined");
    assert_eq!(&wire[..8], b"{\"id\":7,");
    assert_eq!(&wire[8..], &expected[1..]);
}

#[test]
fn encodes_and_appends_flat() {
    let name = String::from("A\"B");
    let category = String::from("goods");
    let item = Item::new(&name, &category);
    let expected = br#"{"id":7,"name":"A\"B","category":"goods","price":3,"quantity":4,"active":true,"tags":["x","y"],"rating":{"score":5,"count":6},"total":12}"#;
    let (wire, (allocs, bytes)) = Tracker::usage(|| item.try_encode().expect("encode"));
    assert_eq!(wire, expected);
    assert_eq!((allocs, bytes), (1, wire.len()));
    assert!(std::ptr::eq(item.name.as_ptr(), name.as_ptr()));
    assert!(std::ptr::eq(item.category.as_ptr(), category.as_ptr()));

    let mut wire = Vec::with_capacity(3 + expected.len());
    wire.extend_from_slice(b"pre");
    let (_, (allocs, bytes)) = Tracker::usage(|| item.try_append(&mut wire).expect("encode"));
    assert_eq!((allocs, bytes), (0, 0));
    assert_eq!(&wire[..3], b"pre");
    assert_eq!(&wire[3..], expected.as_slice());
}

#[test]
fn flattens_borrowed_item() {
    let item = OwnedItem::decode_ref(OWNED_ITEM).expect("item");
    let value = ItemView {
        item: &item,
        total: 12,
    };
    assert_eq!(value.try_size().expect("size"), ITEM_VIEW.len());
    let mut wire = Vec::with_capacity(ITEM_VIEW.len());
    let (_, usage) = Tracker::usage(|| value.try_append(&mut wire).expect("encode"));
    assert_eq!(wire, ITEM_VIEW);
    assert_eq!(usage, (0, 0));
}

#[test]
fn composes_first_and_last() {
    let price = Price {
        price: 3,
        quantity: 4,
    };
    let value = Generic::<8> {
        price,
        token: sark_json::Text::try_new(sark_json::Token::default()).expect("text"),
    };
    joined(value, br#"{"price":3,"quantity":4,"token":""}"#);
    let name = String::from("offer");
    let envelope = Envelope {
        offer: Offer {
            price,
            name: sark_json::Text::from(name.as_str()),
            rating: Rating { score: 5, count: 6 },
        },
    };
    joined(
        envelope,
        br#"{"price":3,"quantity":4,"name":"offer","score":5,"count":6}"#,
    );
}
